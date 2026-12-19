use crate::cbor::{canonical_hash_hex, from_cbor, to_canonical_cbor};
use crate::error::{ForkstepError, Result};
use crate::types::StepEvent;

pub const EVT_MAGIC: &[u8; 4] = b"FSK1";
pub const EVT_HEADER_LEN: usize = 4 + 1 + 4 + 4; // magic + flags + raw_len + crc32c
pub const FLAG_ZSTD: u8 = 0x01;

/// Object-store key for a content-addressed blob: `blobs/<h[0..2]>/<blake3_64>.blob`.
pub fn blob_key(hash: &str) -> String {
    let shard = if hash.len() >= 2 { &hash[..2] } else { hash };
    format!("blobs/{shard}/{hash}.blob")
}

/// Object-store key for a run head: `runs/<run_id>/head.json`.
pub fn head_key(run_id: &str) -> String {
    format!("runs/{run_id}/head.json")
}

/// Object-store key for an event record: `runs/<run_id>/tape/<seq_8hex>.evt`.
pub fn event_key(run_id: &str, seq: u64) -> String {
    format!("runs/{run_id}/tape/{seq:08x}.evt")
}

/// Compress bytes using native libzstd on non-wasm targets, or a valid RFC 8878
/// raw-block zstd frame encoder on wasm32 targets (zero C dependency).
pub fn compress_zstd(raw: &[u8]) -> Result<Vec<u8>> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        zstd::stream::encode_all(raw, 3)
            .map_err(|e| ForkstepError::Storage(format!("zstd compress failed: {e}")))
    }

    #[cfg(target_arch = "wasm32")]
    {
        Ok(encode_zstd_raw_frame(raw))
    }
}

/// Decompress zstd bytes using native libzstd on non-wasm targets, or pure-Rust
/// `ruzstd` on wasm32 targets.
pub fn decompress_zstd(data: &[u8]) -> Result<Vec<u8>> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        zstd::stream::decode_all(data)
            .map_err(|e| ForkstepError::CorruptTape(format!("zstd decompress failed: {e}")))
    }

    #[cfg(target_arch = "wasm32")]
    {
        use std::io::Read;
        let mut decoder = ruzstd::StreamingDecoder::new(data)
            .map_err(|e| ForkstepError::CorruptTape(format!("ruzstd init failed: {e}")))?;
        let mut out = Vec::new();
        decoder
            .read_to_end(&mut out)
            .map_err(|e| ForkstepError::CorruptTape(format!("ruzstd decompress failed: {e}")))?;
        Ok(out)
    }
}

/// Minimal RFC 8878 zstd raw-block frame encoder.
/// Produces valid zstd frames readable by both native libzstd and ruzstd without C bindings.
pub fn encode_zstd_raw_frame(raw: &[u8]) -> Vec<u8> {
    const MAX_BLOCK: usize = 128 * 1024;
    let mut out = Vec::with_capacity(9 + raw.len() + 3 * (raw.len() / MAX_BLOCK + 1));

    // Magic number (RFC 8878 §3.1.1)
    out.extend_from_slice(&[0x28, 0xB5, 0x2F, 0xFD]);
    // Frame Header Descriptor: Single_Segment_Flag=1 (0x20), FCS_Field_Size=2 (4 bytes: 0x80)
    // Content_Checksum_Flag=0, Dict_ID=0
    out.push(0xA0);
    // Frame Content Size (4 bytes LE)
    out.extend_from_slice(&(raw.len() as u32).to_le_bytes());

    if raw.is_empty() {
        // Single empty last raw block
        let header: u32 = 1; // last=1, type=0 (raw), size=0
        let b = header.to_le_bytes();
        out.extend_from_slice(&b[..3]);
        return out;
    }

    let chunks = raw.chunks(MAX_BLOCK);
    let total = chunks.len();
    for (idx, chunk) in chunks.enumerate() {
        let last: u32 = if idx + 1 == total { 1 } else { 0 };
        let block_type: u32 = 0; // Raw_Block
        let block_size: u32 = chunk.len() as u32;
        let header: u32 = last | (block_type << 1) | (block_size << 3);
        let b = header.to_le_bytes();
        out.extend_from_slice(&b[..3]);
        out.extend_from_slice(chunk);
    }

    out
}

/// Encode a `StepEvent` into the `.evt` binary envelope:
/// `Magic "FSK1" (4B) + Flags (1B) + RawLen (4B LE) + CRC-32C (4B LE) + CBOR payload`.
pub fn encode_event(event: &StepEvent, compress: bool) -> Result<Vec<u8>> {
    let raw_cbor = to_canonical_cbor(event)?;
    let raw_len = u32::try_from(raw_cbor.len())
        .map_err(|_| ForkstepError::InvalidArgument("event payload exceeds 4 GiB".into()))?;
    let crc = crc32c::crc32c(&raw_cbor);

    let (flags, body) = if compress {
        (FLAG_ZSTD, compress_zstd(&raw_cbor)?)
    } else {
        (0u8, raw_cbor)
    };

    let mut out = Vec::with_capacity(EVT_HEADER_LEN + body.len());
    out.extend_from_slice(EVT_MAGIC);
    out.push(flags);
    out.extend_from_slice(&raw_len.to_le_bytes());
    out.extend_from_slice(&crc.to_le_bytes());
    out.extend_from_slice(&body);
    Ok(out)
}

/// Decode and integrity-check a `.evt` binary envelope.
pub fn decode_event(bytes: &[u8]) -> Result<StepEvent> {
    if bytes.len() < EVT_HEADER_LEN {
        return Err(ForkstepError::CorruptTape(format!(
            "truncated event envelope: {} bytes (expected >= {EVT_HEADER_LEN})",
            bytes.len()
        )));
    }
    if &bytes[..4] != EVT_MAGIC {
        return Err(ForkstepError::CorruptTape(format!(
            "invalid event magic: {:?}",
            &bytes[..4]
        )));
    }
    let flags = bytes[4];
    if (flags & !FLAG_ZSTD) != 0 {
        return Err(ForkstepError::CorruptTape(format!(
            "unknown event flag bits: 0x{flags:02x}"
        )));
    }
    let raw_len = u32::from_le_bytes([bytes[5], bytes[6], bytes[7], bytes[8]]) as usize;
    let expected_crc = u32::from_le_bytes([bytes[9], bytes[10], bytes[11], bytes[12]]);
    let body = &bytes[EVT_HEADER_LEN..];

    let raw_cbor = if (flags & FLAG_ZSTD) != 0 {
        decompress_zstd(body)?
    } else {
        body.to_vec()
    };

    if raw_cbor.len() != raw_len {
        return Err(ForkstepError::CorruptTape(format!(
            "event raw length mismatch: header={raw_len}, actual={}",
            raw_cbor.len()
        )));
    }

    let actual_crc = crc32c::crc32c(&raw_cbor);
    if actual_crc != expected_crc {
        return Err(ForkstepError::CorruptTape(format!(
            "event CRC-32C mismatch: header=0x{expected_crc:08x}, actual=0x{actual_crc:08x}"
        )));
    }

    from_cbor(&raw_cbor)
}

/// Content-address and zstd-compress a large step payload blob.
pub fn encode_blob(raw: &[u8]) -> Result<(String, Vec<u8>)> {
    let hash = canonical_hash_hex(raw);
    let compressed = compress_zstd(raw)?;
    Ok((hash, compressed))
}

/// Decompress and BLAKE3-verify a content-addressed payload blob.
pub fn decode_blob(expected_hash: &str, data_zstd: &[u8]) -> Result<Vec<u8>> {
    let raw = decompress_zstd(data_zstd)?;
    let actual_hash = canonical_hash_hex(&raw);
    if actual_hash != expected_hash {
        return Err(ForkstepError::CorruptTape(format!(
            "blob BLAKE3 mismatch: expected={expected_hash}, actual={actual_hash}"
        )));
    }
    Ok(raw)
}
