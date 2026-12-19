#![no_main]
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let _ = forkstep_core::decode_blob(&"0".repeat(64), data);
});
