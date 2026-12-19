use forkstep_core::{
    canonicalize_cbor_bytes, decode_blob, decode_event, decrypt_payload, encode_event,
    encrypt_payload, redact_payload_bytes, to_canonical_cbor, EventKind, EventMetrics, EventPayload,
    KeyRing, RedactionPolicy, StepEvent,
};
use proptest::prelude::*;

fn sample_event(seq: u64, payload: Vec<u8>) -> StepEvent {
    StepEvent {
        seq,
        step_key: format!("fuzz-{seq}#0"),
        kind: EventKind::StepCompleted,
        attempt: 1,
        started_at_ms: 1_000,
        finished_at_ms: 2_000,
        input_hash: None,
        payload: Some(EventPayload::InlineCbor { bytes: payload }),
        error: None,
        wake_at_ms: None,
        signal_name: None,
        metrics: EventMetrics::default(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(512))]

    #[test]
    fn fuzz_decode_event_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        if let Err(err) = decode_event(&bytes) {
            prop_assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
        }
    }

    #[test]
    fn fuzz_decode_blob_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        let hash = "0".repeat(64);
        if let Err(err) = decode_blob(&hash, &bytes) {
            prop_assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
        }
    }

    #[test]
    fn fuzz_canonicalize_cbor_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..256)) {
        if let Err(err) = canonicalize_cbor_bytes(&bytes) {
            prop_assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
        }
    }

    #[test]
    fn fuzz_decrypt_payload_never_panics(bytes in prop::collection::vec(any::<u8>(), 0..512)) {
        let kr = KeyRing::from_hex("k1", &"ab".repeat(32)).unwrap();
        if let Err(err) = decrypt_payload(&kr, "run-1", "step#0", &bytes) {
            prop_assert_eq!(err.code(), "ERR_CORRUPT_TAPE");
        }
    }

    #[test]
    fn mutated_valid_event_always_rejected(
        seq in 0u64..10_000,
        payload in prop::collection::vec(any::<u8>(), 0..128),
        compress in any::<bool>(),
        flip_idx in 0usize..256,
        flip_mask in 1u8..=255u8,
    ) {
        let ev = sample_event(seq, payload);
        let mut encoded = encode_event(&ev, compress).unwrap();
        let idx = flip_idx % encoded.len();
        encoded[idx] ^= flip_mask;
        let res = decode_event(&encoded);
        if idx < forkstep_core::EVT_HEADER_LEN || !compress {
            prop_assert!(res.is_err());
            prop_assert_eq!(res.unwrap_err().code(), "ERR_CORRUPT_TAPE");
        } else {
            // A bit flip in zstd framing metadata (e.g. Window_Descriptor) may still
            // decompress cleanly; CRC-32C must guarantee zero silent data corruption.
            match res {
                Ok(decoded) => prop_assert_eq!(decoded, ev),
                Err(err) => prop_assert_eq!(err.code(), "ERR_CORRUPT_TAPE"),
            }
        }
    }

    #[test]
    fn encrypt_decrypt_roundtrip_and_aad_binding(
        run_id in "[a-z0-9-]{1,24}",
        step_key in "[a-z0-9#-]{1,24}",
        plaintext in prop::collection::vec(any::<u8>(), 0..256),
        seed in any::<u64>(),
    ) {
        let k1 = KeyRing::from_hex("k1", &"11".repeat(32)).unwrap();
        let k2 = KeyRing::from_hex("k2", &"22".repeat(32)).unwrap()
            .with_key_hex("k1", &"11".repeat(32)).unwrap();
        let wrong_only = KeyRing::from_hex("k2", &"22".repeat(32)).unwrap();

        let ct = encrypt_payload(&k1, &run_id, &step_key, &plaintext, seed).unwrap();
        prop_assert_eq!(decrypt_payload(&k1, &run_id, &step_key, &ct).unwrap(), plaintext.clone());
        // Key rotation: k2 ring can still decrypt k1 ciphertext
        prop_assert_eq!(decrypt_payload(&k2, &run_id, &step_key, &ct).unwrap(), plaintext);
        // Wrong key rejected
        prop_assert_eq!(decrypt_payload(&wrong_only, &run_id, &step_key, &ct).unwrap_err().code(), "ERR_CORRUPT_TAPE");
        // Wrong AAD (different step_key) rejected
        prop_assert_eq!(decrypt_payload(&k1, &run_id, "other#9", &ct).unwrap_err().code(), "ERR_CORRUPT_TAPE");
    }
}

#[test]
fn redaction_works_on_json_and_cbor() {
    let policy = RedactionPolicy::from_fields(["api_key", "password"]);
    let json = br#"{"prompt":"hi","api_key":"sk-secret","nested":[{"PASSWORD":"pw"}]}"#;
    let out_j = redact_payload_bytes(json, &policy);
    let parsed: serde_json::Value = serde_json::from_slice(&out_j).unwrap();
    assert_eq!(parsed["prompt"], "hi");
    assert_eq!(parsed["api_key"], "[REDACTED]");
    assert_eq!(parsed["nested"][0]["PASSWORD"], "[REDACTED]");

    let cbor = to_canonical_cbor(&serde_json::json!({
        "prompt": "hi",
        "api_key": "sk-secret",
    }))
    .unwrap();
    let out_c = redact_payload_bytes(&cbor, &policy);
    let back: serde_json::Value = forkstep_core::from_cbor(&out_c).unwrap();
    assert_eq!(back["prompt"], "hi");
    assert_eq!(back["api_key"], "[REDACTED]");
}
