use std::ffi::{CStr, CString};
use std::os::raw::c_char;

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine;
use forkstep_ffi::*;
use serde_json::Value;

fn take_json(ptr: *mut c_char) -> Value {
    assert!(!ptr.is_null(), "FFI returned null JSON pointer");
    let s = unsafe { CStr::from_ptr(ptr) }.to_str().unwrap().to_string();
    fs_string_free(ptr);
    serde_json::from_str(&s).unwrap()
}

#[test]
fn ffi_full_lifecycle_fork_signal_sleep_and_errors() {
    // Null pointer guards
    assert!(fs_runner_new(std::ptr::null(), std::ptr::null()).is_null());
    assert!(!take_json(fs_runner_inspect(std::ptr::null_mut(), std::ptr::null()))["ok"]
        .as_bool()
        .unwrap());

    let store = CString::new("memory://").unwrap();
    let cfg = CString::new(r#"{"default_retry":{"max_attempts":2,"initial_ms":1,"backoff":1.0,"jitter":false}}"#).unwrap();
    let runner = fs_runner_new(store.as_ptr(), cfg.as_ptr());
    assert!(!runner.is_null());

    // Start run-1
    let run_id = CString::new("ffi-1").unwrap();
    let mut err_ptr: *mut c_char = std::ptr::null_mut();
    let sess = fs_session_start(runner, run_id.as_ptr(), &mut err_ptr);
    assert!(!sess.is_null() && err_ptr.is_null());

    // now() + uuid() + metric
    let now_res = take_json(fs_session_now(sess));
    assert!(now_res["ok"].as_bool().unwrap());
    let uuid_res = take_json(fs_session_uuid(sess));
    assert_eq!(uuid_res["value"].as_str().unwrap().len(), 36);
    let mk = CString::new("tokens").unwrap();
    assert!(take_json(fs_session_record_metric(sess, mk.as_ptr(), 256.0))["ok"]
        .as_bool()
        .unwrap());

    // Execute step "fetch"
    let sname = CString::new("fetch").unwrap();
    let b1 = take_json(fs_session_begin_step(sess, sname.as_ptr()));
    assert_eq!(b1["action"], "execute");
    let sk = CString::new(b1["step_key"].as_str().unwrap()).unwrap();
    let seq = b1["seq"].as_u64().unwrap();
    let started = b1["started_at_ms"].as_i64().unwrap();

    // Record one retryable failure then succeed on attempt 2
    let ec = CString::new("ERR_TEMP").unwrap();
    let em = CString::new("flaky").unwrap();
    let fail1 = take_json(fs_session_fail_step(
        sess,
        sk.as_ptr(),
        ec.as_ptr(),
        em.as_ptr(),
        1,
        1,
        started,
    ));
    assert_eq!(fail1["exhausted"], false);

    let payload = CString::new(B64.encode(br#"{"ok":true}"#)).unwrap();
    assert!(take_json(fs_session_complete_step(
        sess,
        sk.as_ptr(),
        seq,
        payload.as_ptr(),
        started,
        2,
    ))["ok"]
        .as_bool()
        .unwrap());

    // Finish OK
    let st_ok = CString::new("ok").unwrap();
    let empty = CString::new("").unwrap();
    assert!(take_json(fs_session_finish(sess, st_ok.as_ptr(), empty.as_ptr(), empty.as_ptr()))["ok"]
        .as_bool()
        .unwrap());
    fs_session_free(sess);

    // Fork run-1 -> run-2 with override on fetch#0
    let fork_opts = CString::new(
        serde_json::json!({
            "from_step": "fetch",
            "new_run_id": "ffi-2",
            "overrides_b64": { "fetch#0": B64.encode(br#"{"override":true}"#) }
        })
        .to_string(),
    )
    .unwrap();
    let fork_res = take_json(fs_runner_fork(runner, run_id.as_ptr(), fork_opts.as_ptr()));
    assert!(fork_res["ok"].as_bool().unwrap());

    // List runs contains both
    let runs = take_json(fs_runner_list_runs(runner));
    let list: Vec<&str> = runs["runs"]
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap())
        .collect();
    assert_eq!(list, vec!["ffi-1", "ffi-2"]);

    // Verify sleep suspension & signal delivery
    let sig_run = CString::new("ffi-sig").unwrap();
    let sess_sig = fs_session_start(runner, sig_run.as_ptr(), &mut err_ptr);
    assert!(!sess_sig.is_null());
    let wait_name = CString::new("approve").unwrap();
    let wait_res = take_json(fs_session_wait_for_signal(sess_sig, wait_name.as_ptr(), 0));
    assert_eq!(wait_res["error_code"], "ERR_RUN_SUSPENDED");
    fs_session_free(sess_sig);

    let sig_payload = CString::new(B64.encode(br#""yes""#)).unwrap();
    assert!(take_json(fs_runner_signal(
        runner,
        sig_run.as_ptr(),
        wait_name.as_ptr(),
        sig_payload.as_ptr()
    ))["ok"]
        .as_bool()
        .unwrap());

    let sess_sig2 = fs_session_start(runner, sig_run.as_ptr(), &mut err_ptr);
    let wait_res2 = take_json(fs_session_wait_for_signal(sess_sig2, wait_name.as_ptr(), 0));
    assert!(wait_res2["ok"].as_bool().unwrap());
    let decoded = B64.decode(wait_res2["payload_b64"].as_str().unwrap()).unwrap();
    assert_eq!(decoded, br#""yes""#);
    fs_session_finish(sess_sig2, st_ok.as_ptr(), empty.as_ptr(), empty.as_ptr());
    fs_session_free(sess_sig2);

    // Verify sleep suspends cleanly
    let sleep_run = CString::new("ffi-sleep").unwrap();
    let sess_slp = fs_session_start(runner, sleep_run.as_ptr(), &mut err_ptr);
    let slp_name = CString::new("pause").unwrap();
    let slp_res = take_json(fs_session_sleep(sess_slp, slp_name.as_ptr(), 60_000));
    assert_eq!(slp_res["error_code"], "ERR_RUN_SUSPENDED");
    fs_session_free(sess_slp);

    // Inspect ffi-2
    let run2_id = CString::new("ffi-2").unwrap();
    let insp = take_json(fs_runner_inspect(runner, run2_id.as_ptr()));
    assert!(insp["ok"].as_bool().unwrap());
    assert_eq!(insp["trace"]["ancestry"].as_array().unwrap().len(), 2);

    fs_runner_free(runner);
}
