use std::cmp::Ordering;

use ciborium::Value;
use serde::{de::DeserializeOwned, Serialize};

use crate::error::{ForkstepError, Result};

/// Encode a `Serialize` value into canonical, deterministic CBOR bytes.
/// Map keys are recursively sorted by their canonical CBOR representation so
/// hashes and replay comparisons are byte-identical across languages.
pub fn to_canonical_cbor<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    let val = Value::serialized(value)
        .map_err(|e| ForkstepError::InvalidArgument(format!("cbor convert error: {e}")))?;
    let sorted = sort_cbor_value(val);
    let mut buf = Vec::new();
    ciborium::into_writer(&sorted, &mut buf)
        .map_err(|e| ForkstepError::InvalidArgument(format!("cbor encode error: {e}")))?;
    Ok(buf)
}

/// Canonicalize an already-encoded CBOR byte slice by decoding, sorting maps, and re-encoding.
pub fn canonicalize_cbor_bytes(raw: &[u8]) -> Result<Vec<u8>> {
    let val: Value = ciborium::from_reader(raw)
        .map_err(|e| ForkstepError::CorruptTape(format!("invalid cbor bytes: {e}")))?;
    let sorted = sort_cbor_value(val);
    let mut buf = Vec::new();
    ciborium::into_writer(&sorted, &mut buf)
        .map_err(|e| ForkstepError::CorruptTape(format!("cbor re-encode error: {e}")))?;
    Ok(buf)
}

/// Decode a `DeserializeOwned` value from CBOR bytes.
pub fn from_cbor<T: DeserializeOwned>(bytes: &[u8]) -> Result<T> {
    ciborium::from_reader(bytes)
        .map_err(|e| ForkstepError::CorruptTape(format!("cbor decode error: {e}")))
}

/// Compute lowercase hex BLAKE3 digest of arbitrary bytes.
pub fn canonical_hash_hex(bytes: &[u8]) -> String {
    blake3::hash(bytes).to_hex().to_string()
}

fn encode_value_raw(val: &Value) -> Vec<u8> {
    let mut out = Vec::new();
    let _ = ciborium::into_writer(val, &mut out);
    out
}

fn sort_cbor_value(val: Value) -> Value {
    match val {
        Value::Array(items) => Value::Array(items.into_iter().map(sort_cbor_value).collect()),
        Value::Map(entries) => {
            let mut canonical_entries: Vec<(Vec<u8>, Value, Value)> = entries
                .into_iter()
                .map(|(k, v)| {
                    let sk = sort_cbor_value(k);
                    let sv = sort_cbor_value(v);
                    let key_bytes = encode_value_raw(&sk);
                    (key_bytes, sk, sv)
                })
                .collect();

            // RFC 8949 deterministic ordering: shorter encoded key first, then lexicographical.
            canonical_entries.sort_by(|a, b| match a.0.len().cmp(&b.0.len()) {
                Ordering::Equal => a.0.cmp(&b.0),
                other => other,
            });

            Value::Map(
                canonical_entries
                    .into_iter()
                    .map(|(_, k, v)| (k, v))
                    .collect(),
            )
        }
        Value::Tag(tag, inner) => Value::Tag(tag, Box::new(sort_cbor_value(*inner))),
        other => other,
    }
}
