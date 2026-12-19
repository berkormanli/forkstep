pub mod cbor;
pub mod codec;
pub mod error;
pub mod privacy;
pub mod types;

pub use cbor::{canonical_hash_hex, canonicalize_cbor_bytes, from_cbor, to_canonical_cbor};
pub use codec::{
    blob_key, compress_zstd, decode_blob, decode_event, decompress_zstd, encode_blob,
    encode_event, encode_zstd_raw_frame, event_key, head_key, EVT_HEADER_LEN, EVT_MAGIC, FLAG_ZSTD,
};
pub use error::{ForkstepError, Result};
pub use privacy::{
    decrypt_payload, encrypt_payload, redact_payload_bytes, KeyRing, RedactionPolicy, ENC_MAGIC,
    ENC_NONCE_LEN,
};
pub use types::{
    EventKind, EventMetrics, EventPayload, ForkParent, FormatMetadata, RunHead, RunLease,
    RunStatus, StepErrorRecord, StepEvent, DEFAULT_INLINE_THRESHOLD_BYTES, SPEC_VERSION,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn sample_event(seq: u64) -> StepEvent {
        let mut custom = BTreeMap::new();
        custom.insert("tokens_in".to_string(), 1420.0);
        custom.insert("tokens_out".to_string(), 310.0);
        StepEvent {
            seq,
            step_key: "summarize#0".to_string(),
            kind: EventKind::StepCompleted,
            attempt: 1,
            started_at_ms: 1_766_130_005_100,
            finished_at_ms: 1_766_130_008_900,
            input_hash: Some("a94fc812".to_string()),
            payload: Some(EventPayload::InlineCbor {
                bytes: to_canonical_cbor(&serde_json::json!({ "summary": "hello forkstep" }))
                    .unwrap(),
            }),
            error: None,
            wake_at_ms: None,
            signal_name: None,
            metrics: EventMetrics {
                duration_ms: 3800,
                custom,
            },
        }
    }

    #[test]
    fn evt_roundtrip_compressed_and_uncompressed() {
        let ev = sample_event(3);
        for compress in [false, true] {
            let encoded = encode_event(&ev, compress).unwrap();
            assert_eq!(&encoded[..4], EVT_MAGIC);
            let decoded = decode_event(&encoded).unwrap();
            assert_eq!(decoded, ev);
        }
    }

    #[test]
    fn evt_corrupt_tape_detection() {
        let ev = sample_event(1);
        let encoded = encode_event(&ev, false).unwrap();

        // Bad magic
        let mut bad_magic = encoded.clone();
        bad_magic[0] = b'X';
        assert_eq!(decode_event(&bad_magic).unwrap_err().code(), "ERR_CORRUPT_TAPE");

        // Truncated
        assert_eq!(decode_event(&encoded[..8]).unwrap_err().code(), "ERR_CORRUPT_TAPE");

        // Bitflip in payload triggers CRC-32C mismatch
        let mut flipped = encoded.clone();
        let last = flipped.len() - 1;
        flipped[last] ^= 0x55;
        let err = decode_event(&flipped).unwrap_err();
        assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
        assert!(err.to_string().contains("CRC-32C"));

        // Raw length mismatch
        let mut bad_len = encoded.clone();
        bad_len[5] = bad_len[5].wrapping_add(1);
        assert_eq!(decode_event(&bad_len).unwrap_err().code(), "ERR_CORRUPT_TAPE");
    }

    #[test]
    fn blob_roundtrip_and_hash_mismatch() {
        let payload = vec![42u8; 32 * 1024]; // 32 KiB
        let (hash, compressed) = encode_blob(&payload).unwrap();
        assert_eq!(hash.len(), 64);
        assert!(compressed.len() < payload.len());
        assert_eq!(decode_blob(&hash, &compressed).unwrap(), payload);

        let wrong_hash = "0".repeat(64);
        let err = decode_blob(&wrong_hash, &compressed).unwrap_err();
        assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
        assert!(err.to_string().contains("BLAKE3"));
    }

    #[test]
    fn rfc8878_raw_block_zstd_interop_with_native_zstd() {
        let samples: Vec<Vec<u8>> = vec![
            vec![],
            b"hello forkstep wasm zstd interop!".to_vec(),
            (0..200_000).map(|i| (i % 251) as u8).collect(), // > 128 KiB multi-block
        ];
        for sample in samples {
            let raw_frame = encode_zstd_raw_frame(&sample);
            let decoded = decompress_zstd(&raw_frame).unwrap();
            assert_eq!(decoded, sample);
        }
    }

    #[test]
    fn canonical_cbor_sorts_map_keys() {
        let a = ciborium::Value::Map(vec![
            (
                ciborium::Value::Text("zebra".into()),
                ciborium::Value::Integer(1.into()),
            ),
            (
                ciborium::Value::Text("a".into()),
                ciborium::Value::Integer(2.into()),
            ),
        ]);
        let b = ciborium::Value::Map(vec![
            (
                ciborium::Value::Text("a".into()),
                ciborium::Value::Integer(2.into()),
            ),
            (
                ciborium::Value::Text("zebra".into()),
                ciborium::Value::Integer(1.into()),
            ),
        ]);
        let ba = to_canonical_cbor(&a).unwrap();
        let bb = to_canonical_cbor(&b).unwrap();
        assert_eq!(ba, bb);
        assert_eq!(canonical_hash_hex(&ba), canonical_hash_hex(&bb));
    }

    #[test]
    fn key_path_helpers_match_wire_spec() {
        let h = "ab1234567890";
        assert_eq!(blob_key(h), "blobs/ab/ab1234567890.blob");
        assert_eq!(head_key("research-agent-42"), "runs/research-agent-42/head.json");
        assert_eq!(
            event_key("research-agent-42", 15),
            "runs/research-agent-42/tape/0000000f.evt"
        );
    }

    #[test]
    fn all_error_codes_match_api_spec() {
        assert_eq!(
            ForkstepError::NonDeterminism {
                expected: "a#0".into(),
                actual: "b#0".into(),
                cursor: 0
            }
            .code(),
            "ERR_NONDETERMINISM"
        );
        assert_eq!(
            ForkstepError::LeaseHeld {
                run_id: "r1".into(),
                owner: "w1".into()
            }
            .code(),
            "ERR_LEASE_HELD"
        );
        assert_eq!(
            ForkstepError::StepExhausted {
                step_key: "s#0".into(),
                attempts: 3,
                message: "boom".into()
            }
            .code(),
            "ERR_STEP_EXHAUSTED"
        );
        assert_eq!(
            ForkstepError::RunSuspended {
                run_id: "r1".into(),
                step_key: "wait#0".into(),
                reason: "sleeping".into(),
                wake_at_ms: Some(100),
                signal_name: None,
            }
            .code(),
            "ERR_RUN_SUSPENDED"
        );
        assert_eq!(ForkstepError::CorruptTape("bad".into()).code(), "ERR_CORRUPT_TAPE");
        assert_eq!(ForkstepError::NotFound("missing".into()).code(), "ERR_NOT_FOUND");
        assert_eq!(ForkstepError::Storage("io".into()).code(), "ERR_STORAGE");
        assert_eq!(
            ForkstepError::InvalidArgument("arg".into()).code(),
            "ERR_INVALID_ARGUMENT"
        );
    }

    #[test]
    fn all_event_kinds_roundtrip_cbor_and_json() {
        let kinds = [
            (EventKind::StepStarted, "step_started"),
            (EventKind::StepCompleted, "step_completed"),
            (EventKind::StepFailed, "step_failed"),
            (EventKind::SleepScheduled, "sleep_scheduled"),
            (EventKind::SignalWaiting, "signal_waiting"),
            (EventKind::SignalReceived, "signal_received"),
            (EventKind::RngSeed, "rng_seed"),
            (EventKind::ClockRead, "clock_read"),
            (EventKind::RunCompleted, "run_completed"),
            (EventKind::RunFailed, "run_failed"),
            (EventKind::RunCancelled, "run_cancelled"),
            (EventKind::VersionMarker, "version_marker"),
        ];
        for (kind, expected_str) in kinds {
            assert_eq!(kind.as_str(), expected_str);
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(json, format!("\"{expected_str}\""));
            let back_json: EventKind = serde_json::from_str(&json).unwrap();
            assert_eq!(back_json, kind);

            let cbor = to_canonical_cbor(&kind).unwrap();
            let back_cbor: EventKind = from_cbor(&cbor).unwrap();
            assert_eq!(back_cbor, kind);
        }
    }

    #[test]
    fn blob_ref_error_record_and_format_metadata_roundtrip() {
        let ev = StepEvent {
            seq: 9,
            step_key: "big#0".into(),
            kind: EventKind::StepFailed,
            attempt: 3,
            started_at_ms: 1000,
            finished_at_ms: 2500,
            input_hash: Some("deadbeef".into()),
            payload: Some(EventPayload::BlobRef {
                hash: "a".repeat(64),
                raw_len: 65_536,
            }),
            error: Some(StepErrorRecord {
                error_code: "ERR_STEP_EXHAUSTED".into(),
                message: "timeout".into(),
                retryable: false,
            }),
            wake_at_ms: Some(9000),
            signal_name: Some("approve".into()),
            metrics: EventMetrics::default(),
        };
        let encoded = encode_event(&ev, true).unwrap();
        assert_eq!(decode_event(&encoded).unwrap(), ev);

        let meta = FormatMetadata::default();
        assert_eq!(meta.spec_version, SPEC_VERSION);
        assert_eq!(meta.compression, "zstd");
        assert_eq!(meta.inline_threshold_bytes, DEFAULT_INLINE_THRESHOLD_BYTES);
        let meta_json = serde_json::to_string(&meta).unwrap();
        assert_eq!(serde_json::from_str::<FormatMetadata>(&meta_json).unwrap(), meta);
    }

    #[test]
    fn canonicalize_nested_cbor_and_reject_invalid_bytes() {
        let nested_a = ciborium::Value::Map(vec![
            (
                ciborium::Value::Text("outer_z".into()),
                ciborium::Value::Array(vec![ciborium::Value::Map(vec![
                    (ciborium::Value::Text("b".into()), ciborium::Value::Integer(1.into())),
                    (ciborium::Value::Text("a".into()), ciborium::Value::Integer(2.into())),
                ])]),
            ),
            (ciborium::Value::Text("outer_a".into()), ciborium::Value::Bool(true)),
        ]);
        let nested_b = ciborium::Value::Map(vec![
            (ciborium::Value::Text("outer_a".into()), ciborium::Value::Bool(true)),
            (
                ciborium::Value::Text("outer_z".into()),
                ciborium::Value::Array(vec![ciborium::Value::Map(vec![
                    (ciborium::Value::Text("a".into()), ciborium::Value::Integer(2.into())),
                    (ciborium::Value::Text("b".into()), ciborium::Value::Integer(1.into())),
                ])]),
            ),
        ]);
        let mut raw_a = Vec::new();
        ciborium::into_writer(&nested_a, &mut raw_a).unwrap();
        let mut raw_b = Vec::new();
        ciborium::into_writer(&nested_b, &mut raw_b).unwrap();
        assert_ne!(raw_a, raw_b);
        assert_eq!(
            canonicalize_cbor_bytes(&raw_a).unwrap(),
            canonicalize_cbor_bytes(&raw_b).unwrap()
        );

        let err = canonicalize_cbor_bytes(&[0xFF, 0xFF, 0xFF]).unwrap_err();
        assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
    }

    #[test]
    fn corrupt_zstd_and_boundary_payload_sizes() {
        // Corrupt zstd inside .evt
        let ev = sample_event(4);
        let mut compressed_evt = encode_event(&ev, true).unwrap();
        compressed_evt.truncate(EVT_HEADER_LEN);
        compressed_evt.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);
        assert_eq!(decode_event(&compressed_evt).unwrap_err().code(), "ERR_CORRUPT_TAPE");

        // Corrupt zstd inside .blob
        assert_eq!(
            decode_blob(&"a".repeat(64), &[0x01, 0x02, 0x03])
                .unwrap_err()
                .code(),
            "ERR_CORRUPT_TAPE"
        );

        // Empty (0B) and exact inline threshold boundary (16384B / 16385B)
        for sz in [0usize, DEFAULT_INLINE_THRESHOLD_BYTES, DEFAULT_INLINE_THRESHOLD_BYTES + 1] {
            let raw = vec![0x5Au8; sz];
            let (hash, comp) = encode_blob(&raw).unwrap();
            assert_eq!(decode_blob(&hash, &comp).unwrap(), raw);
        }
    }
}
