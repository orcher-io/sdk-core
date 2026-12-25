//! Core's log records, taken as a language takes them. Its own test binary:
//! the subscriber and the level are process-wide.

use std::time::{Duration, Instant};

use orcher_core::*;
use orcher_proto::host::v1::{LogLevel, LogRecord};
use orcher_proto::prost::Message;

/// Waits up to `timeout` for request `id`.
fn finished(runtime: *mut OrcherRuntime, id: u64, timeout: Duration) -> Option<(i64, Vec<u8>)> {
    let until = Instant::now() + timeout;
    while Instant::now() < until {
        let mut out: Vec<OrcherDone> = Vec::with_capacity(1);
        let n = unsafe { orcher_wait(runtime, out.as_mut_ptr(), 1, 20) };
        unsafe { out.set_len(n) };
        if let Some(done) = out.pop() {
            assert_eq!(done.id, id);
            let bytes = if done.ptr.is_null() {
                Vec::new()
            } else {
                let bytes = unsafe { std::slice::from_raw_parts(done.ptr, done.len) }.to_vec();
                unsafe { orcher_bytes_free(done.ptr, done.len) };
                bytes
            };
            return Some((done.status, bytes));
        }
    }
    None
}

fn next(runtime: *mut OrcherRuntime, id: u64) -> LogRecord {
    assert_eq!(unsafe { orcher_log_next(runtime, id) }, 0);
    let (status, bytes) = finished(runtime, id, Duration::from_secs(5)).expect("a record");
    assert_eq!(status, ORCHER_OK);
    LogRecord::decode(bytes.as_slice()).unwrap()
}

#[test]
fn core_warnings_reach_the_language_and_nothing_else_does() {
    let runtime = orcher_runtime_new(1);
    assert!(!runtime.is_null());

    // Not core's: never kept. Below warn: not kept by default.
    tracing::warn!(target: "some_other_crate", "not ours");
    tracing::info!(target: "orcher_sdk_core::worker", "too quiet");
    tracing::warn!(
        target: "orcher_sdk_core::worker::poll",
        run_id = "run-1",
        attempt = 3,
        "a workflow activation carries a payload this worker cannot open"
    );
    let record = next(runtime, 1);
    assert_eq!(record.level, LogLevel::Warn as i32);
    assert_eq!(record.target, "orcher_sdk_core::worker::poll");
    assert_eq!(
        record.message,
        "a workflow activation carries a payload this worker cannot open"
    );
    assert_eq!(record.fields["run_id"], "run-1");
    assert_eq!(record.fields["attempt"], "3");
    assert!(record.time.is_some());
    assert_eq!(record.dropped_before, 0);

    // Nothing else was kept: the next pull waits, and is cancelled.
    assert_eq!(unsafe { orcher_log_next(runtime, 2) }, 0);
    assert!(finished(runtime, 2, Duration::from_millis(200)).is_none());
    unsafe { orcher_cancel(runtime, 2) };
    assert_eq!(
        finished(runtime, 2, Duration::from_secs(5)).unwrap().0,
        ORCHER_CANCELLED
    );

    // The level is the language's to set.
    assert_eq!(
        orcher_log_level(LogLevel::Debug as i32),
        LogLevel::Warn as i32
    );
    tracing::info!(target: "orcher_core", "now kept");
    assert_eq!(next(runtime, 3).message, "now kept");
    assert_eq!(orcher_log_level(0), LogLevel::Debug as i32);
    tracing::error!(target: "orcher_sdk_core", "off");
    assert_eq!(orcher_log_level(9), -1);
    assert_eq!(orcher_log_level(LogLevel::Warn as i32), 0);

    // A full queue drops the oldest and says how many.
    for i in 0..1030 {
        tracing::warn!(target: "orcher_sdk_core", "{i}");
    }
    let record = next(runtime, 4);
    assert_eq!(record.message, "6");
    assert_eq!(record.dropped_before, 6);
    assert_eq!(next(runtime, 5).dropped_before, 0);

    assert_eq!(unsafe { orcher_log_next(std::ptr::null(), 6) }, -1);
    unsafe { orcher_runtime_free(runtime) };
}
