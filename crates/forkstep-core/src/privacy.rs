//! WASM-portable payload privacy layer: XChaCha20-Poly1305 AEAD encryption
//! with key rotation (`FSE1` envelope) and recursive CBOR/JSON field redaction.

use std::collections::BTreeMap;

use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{KeyInit, XChaCha20Poly1305, XNonce};
use ciborium::Value as CborValue;
use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::error::{ForkstepError, Result};

pub const ENC_MAGIC: &[u8; 4] = b"FSE1";
pub const ENC_NONCE_LEN: usize = 24;

/// Symmetric key ring supporting active-key encryption and multi-key rotation on decrypt.
#[derive(Debug, Clone)]
pub struct KeyRing {
    active_key_id: String,
    keys: BTreeMap<String, [u8; 32]>,
}

impl KeyRing {
    pub fn from_bytes(key_id: impl Into<String>, key: [u8; 32]) -> Result<Self> {
        let id = key_id.into();
        if id.is_empty() || id.len() > 255 {
            return Err(ForkstepError::InvalidArgument(
                "encryption key_id must be 1..=255 bytes".into(),
            ));
        }
        let mut keys = BTreeMap::new();
        keys.insert(id.clone(), key);
        Ok(Self {
            active_key_id: id,
            keys,
        })
    }

    pub fn from_hex(key_id: impl Into<String>, hex_key: &str) -> Result<Self> {
        let key = decode_hex_32(hex_key)?;
        Self::from_bytes(key_id, key)
    }

    pub fn with_key_hex(mut self, key_id: impl Into<String>, hex_key: &str) -> Result<Self> {
        let id = key_id.into();
        if id.is_empty() || id.len() > 255 {
            return Err(ForkstepError::InvalidArgument(
                "encryption key_id must be 1..=255 bytes".into(),
            ));
        }
        self.keys.insert(id, decode_hex_32(hex_key)?);
        Ok(self)
    }

    pub fn with_active_key_hex(mut self, key_id: impl Into<String>, hex_key: &str) -> Result<Self> {
        let id = key_id.into();
        if id.is_empty() || id.len() > 255 {
            return Err(ForkstepError::InvalidArgument(
                "encryption key_id must be 1..=255 bytes".into(),
            ));
        }
        self.keys.insert(id.clone(), decode_hex_32(hex_key)?);
        self.active_key_id = id;
        Ok(self)
    }

    pub fn active_key_id(&self) -> &str {
        &self.active_key_id
    }

    fn active_key(&self) -> &[u8; 32] {
        self.keys
            .get(&self.active_key_id)
            .expect("active key must exist in KeyRing")
    }
}

fn decode_hex_32(hex_str: &str) -> Result<[u8; 32]> {
    let trimmed = hex_str.trim();
    if trimmed.len() != 64 {
        return Err(ForkstepError::InvalidArgument(
            "encryption key hex must be exactly 64 hex characters (32 bytes)".into(),
        ));
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&trimmed[i * 2..i * 2 + 2], 16).map_err(|e| {
            ForkstepError::InvalidArgument(format!("invalid hex in encryption key: {e}"))
        })?;
    }
    Ok(out)
}

/// Encrypt a step/signal payload into an `FSE1` envelope bound via AAD to `(run_id, step_key)`.
/// Format: `b"FSE1" (4B) + key_id_len (1B) + key_id + nonce (24B) + ciphertext+tag`.
pub fn encrypt_payload(
    keyring: &KeyRing,
    run_id: &str,
    step_key: &str,
    plaintext: &[u8],
    nonce_seed: u64,
) -> Result<Vec<u8>> {
    let key = keyring.active_key();
    let cipher = XChaCha20Poly1305::new(key.into());

    // Deterministic, WASM-portable 24-byte nonce derived via keyed BLAKE3 (no OS RNG dependency).
    let mut hasher = blake3::Hasher::new_keyed(key);
    hasher.update(b"forkstep-fse1-nonce");
    hasher.update(&nonce_seed.to_le_bytes());
    hasher.update(run_id.as_bytes());
    hasher.update(&[0u8]);
    hasher.update(step_key.as_bytes());
    hasher.update(&[0u8]);
    hasher.update(plaintext);
    let mut nonce_bytes = [0u8; ENC_NONCE_LEN];
    hasher.finalize_xof().fill(&mut nonce_bytes);

    let aad = format!("{run_id}:{step_key}");
    let ciphertext = cipher
        .encrypt(
            XNonce::from_slice(&nonce_bytes),
            Payload {
                msg: plaintext,
                aad: aad.as_bytes(),
            },
        )
        .map_err(|e| ForkstepError::Storage(format!("payload encryption failed: {e}")))?;

    let kid = keyring.active_key_id.as_bytes();
    let mut out = Vec::with_capacity(4 + 1 + kid.len() + ENC_NONCE_LEN + ciphertext.len());
    out.extend_from_slice(ENC_MAGIC);
    out.push(kid.len() as u8);
    out.extend_from_slice(kid);
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Decrypt an `FSE1` envelope. Unencrypted legacy payloads (not starting with `FSE1`)
/// are returned unchanged for backward compatibility.
pub fn decrypt_payload(
    keyring: &KeyRing,
    run_id: &str,
    step_key: &str,
    bytes: &[u8],
) -> Result<Vec<u8>> {
    if !bytes.starts_with(ENC_MAGIC) {
        return Ok(bytes.to_vec());
    }
    if bytes.len() < 5 {
        return Err(ForkstepError::CorruptTape(
            "truncated FSE1 encrypted payload header".into(),
        ));
    }
    let kid_len = bytes[4] as usize;
    let header_end = 5 + kid_len + ENC_NONCE_LEN;
    if kid_len == 0 || bytes.len() < header_end + 16 {
        return Err(ForkstepError::CorruptTape(
            "truncated FSE1 encrypted payload body".into(),
        ));
    }
    let key_id = std::str::from_utf8(&bytes[5..5 + kid_len])
        .map_err(|_| ForkstepError::CorruptTape("invalid UTF-8 key_id in FSE1 header".into()))?;
    let key = keyring.keys.get(key_id).ok_or_else(|| {
        ForkstepError::CorruptTape(format!("unknown encryption key_id `{key_id}`"))
    })?;
    let nonce_bytes = &bytes[5 + kid_len..header_end];
    let ciphertext = &bytes[header_end..];
    let aad = format!("{run_id}:{step_key}");
    let cipher = XChaCha20Poly1305::new(key.into());
    cipher
        .decrypt(
            XNonce::from_slice(nonce_bytes),
            Payload {
                msg: ciphertext,
                aad: aad.as_bytes(),
            },
        )
        .map_err(|_| {
            ForkstepError::CorruptTape(format!(
                "FSE1 authentication failed for run `{run_id}` step `{step_key}`"
            ))
        })
}

/// Recursive case-insensitive field redaction policy applied before persistence/encryption.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RedactionPolicy {
    pub fields: Vec<String>,
    pub replacement: String,
}

impl Default for RedactionPolicy {
    fn default() -> Self {
        Self {
            fields: vec![
                "api_key".into(),
                "password".into(),
                "authorization".into(),
                "secret".into(),
                "access_token".into(),
            ],
            replacement: "[REDACTED]".into(),
        }
    }
}

impl RedactionPolicy {
    pub fn from_fields<I, S>(fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self {
            fields: fields.into_iter().map(Into::into).collect(),
            replacement: "[REDACTED]".into(),
        }
    }

    pub fn should_redact(&self, key: &str) -> bool {
        self.fields.iter().any(|f| f.eq_ignore_ascii_case(key))
    }
}

/// Redact sensitive keys in raw payload bytes. Handles both canonical CBOR and UTF-8 JSON;
/// leaves non-structured binary payloads untouched.
pub fn redact_payload_bytes(raw: &[u8], policy: &RedactionPolicy) -> Vec<u8> {
    if policy.fields.is_empty() || raw.is_empty() {
        return raw.to_vec();
    }
    if let Ok(json_val) = serde_json::from_slice::<JsonValue>(raw) {
        let redacted = redact_json_value(json_val, policy);
        if let Ok(out) = serde_json::to_vec(&redacted) {
            return out;
        }
    }
    if let Ok(cbor_val) = ciborium::from_reader::<CborValue, _>(raw) {
        let redacted = redact_cbor_value(cbor_val, policy);
        let mut out = Vec::new();
        if ciborium::into_writer(&redacted, &mut out).is_ok() {
            return out;
        }
    }
    raw.to_vec()
}

fn redact_json_value(val: JsonValue, policy: &RedactionPolicy) -> JsonValue {
    match val {
        JsonValue::Object(map) => {
            let next = map
                .into_iter()
                .map(|(k, v)| {
                    if policy.should_redact(&k) {
                        (k, JsonValue::String(policy.replacement.clone()))
                    } else {
                        (k, redact_json_value(v, policy))
                    }
                })
                .collect();
            JsonValue::Object(next)
        }
        JsonValue::Array(items) => {
            JsonValue::Array(items.into_iter().map(|i| redact_json_value(i, policy)).collect())
        }
        other => other,
    }
}

fn redact_cbor_value(val: CborValue, policy: &RedactionPolicy) -> CborValue {
    match val {
        CborValue::Map(entries) => CborValue::Map(
            entries
                .into_iter()
                .map(|(k, v)| {
                    let is_sensitive = matches!(&k, CborValue::Text(s) if policy.should_redact(s));
                    if is_sensitive {
                        (k, CborValue::Text(policy.replacement.clone()))
                    } else {
                        (k, redact_cbor_value(v, policy))
                    }
                })
                .collect(),
        ),
        CborValue::Array(items) => {
            CborValue::Array(items.into_iter().map(|i| redact_cbor_value(i, policy)).collect())
        }
        CborValue::Tag(t, inner) => CborValue::Tag(t, Box::new(redact_cbor_value(*inner, policy))),
        other => other,
    }
}
