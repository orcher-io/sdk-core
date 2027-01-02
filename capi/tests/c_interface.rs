//! The C interface driven as a language drives it: through its extern
//! functions alone, with encoded messages, against a fake engine.

#![allow(clippy::result_large_err)]

#[path = "../../tests/host/common/mod.rs"]
mod common;

use std::collections::HashMap;
use std::time::{Duration, Instant};

use common::{task, Engine};
use orcher_core::*;
use orcher_proto::client::v1 as client;
use orcher_proto::host::v1 as host;
use orcher_proto::kernel::v1::Payload;
use orcher_proto::prost::Message;

/// A runtime, with what finished on it, as a language keeps it.
struct Lib {
    runtime: *mut OrcherRuntime,
    finished: HashMap<u64, (i64, Vec<u8>, *mut OrcherHost)>,
    next_id: u64,
}

impl Lib {
    fn new() -> Self {
        assert_eq!(orcher_abi_version(), ABI_VERSION);
        let runtime = orcher_runtime_new(2);
        assert!(!runtime.is_null());
        Lib {
            runtime,
            finished: HashMap::new(),
            next_id: 0,
        }
    }

    fn id(&mut self) -> u64 {
        self.next_id += 1;
        self.next_id
    }

    /// Takes what finished, as the language's one waiting thread does.
    fn drain(&mut self, timeout_ms: u64) {
        let mut out: Vec<OrcherDone> = Vec::with_capacity(8);
        let n = unsafe { orcher_wait(self.runtime, out.as_mut_ptr(), 8, timeout_ms) };
        unsafe { out.set_len(n) };
        for done in out {
            let bytes = if done.ptr.is_null() {
                assert_eq!(done.len, 0);
                Vec::new()
            } else {
                assert!(done.len > 0, "non-empty bytes have a length");
                let bytes = unsafe { std::slice::from_raw_parts(done.ptr, done.len) }.to_vec();
                unsafe { orcher_bytes_free(done.ptr, done.len) };
                bytes
            };
            assert!(
                self.finished
                    .insert(done.id, (done.status, bytes, done.handle))
                    .is_none(),
                "request {} completed twice",
                done.id
            );
        }
    }

    /// Waits for request `id` to finish.
    fn result(&mut self, id: u64) -> (i64, Vec<u8>, *mut OrcherHost) {
        let until = Instant::now() + Duration::from_secs(10);
        while Instant::now() < until {
            if let Some(done) = self.finished.remove(&id) {
                return done;
            }
            self.drain(50);
        }
        panic!("request {id} did not finish");
    }

    fn start(&mut self, options: host::HostOptions) -> *mut OrcherHost {
        let id = self.id();
        let options = options.encode_to_vec();
        assert_eq!(
            unsafe { orcher_host_start(self.runtime, id, options.as_ptr(), options.len()) },
            0
        );
        let (status, error, handle) = self.result(id);
        assert_eq!(
            status,
            ORCHER_OK,
            "{:?}",
            client::ClientError::decode(error.as_slice())
        );
        assert!(!handle.is_null());
        handle
    }
}

impl Drop for Lib {
    fn drop(&mut self) {
        unsafe { orcher_runtime_free(self.runtime) };
    }
}

fn options(url: String) -> host::HostOptions {
    host::HostOptions {
        connection: Some(host::ConnectOptions {
            url,
            namespace: "payments".into(),
            ..Default::default()
        }),
        task_queue: "orders".into(),
        task_types: vec!["charge".into()],
        shutdown_grace: Some(orcher_proto::prost_types::Duration {
            seconds: 0,
            nanos: 300_000_000,
        }),
        sdk_name: "go".into(),
        ..Default::default()
    }
}

/// A task reaches the language through the C interface and its outcome
/// reaches the engine; once the worker stops, the pull ends.
#[tokio::test(flavor = "multi_thread")]
async fn a_task_round_trips_through_the_c_interface() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let addr = engine.serve().await;
    tokio::task::spawn_blocking(move || {
        let mut lib = Lib::new();
        let host = lib.start(options(format!("http://{addr}")));

        let id = lib.id();
        assert_eq!(unsafe { orcher_host_next_task(host, id) }, 0);
        let (status, bytes, _) = lib.result(id);
        assert_eq!(status, ORCHER_OK);
        let assignment = host::TaskAssignment::decode(bytes.as_slice()).unwrap();
        assert_eq!(assignment.token, b"token-1");
        assert_eq!(assignment.run.as_ref().unwrap().namespace, "payments");

        // A heartbeat answers at once.
        let heartbeat = host::TaskHeartbeat {
            token: assignment.token.clone(),
            ..Default::default()
        }
        .encode_to_vec();
        let mut out = OrcherBytes {
            ptr: std::ptr::null_mut(),
            len: 0,
        };
        let status =
            unsafe { orcher_host_heartbeat(host, heartbeat.as_ptr(), heartbeat.len(), &mut out) };
        assert_eq!(status, ORCHER_OK);
        unsafe { orcher_bytes_free(out.ptr, out.len) };

        let outcome = host::TaskOutcome {
            token: assignment.token,
            result: Some(host::task_outcome::Result::Value(Payload {
                data: b"\"charged\"".to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        }
        .encode_to_vec();
        let id = lib.id();
        assert_eq!(
            unsafe { orcher_host_complete_task(host, id, outcome.as_ptr(), outcome.len()) },
            0
        );
        let (status, bytes, _) = lib.result(id);
        assert_eq!(status, ORCHER_OK);
        assert!(bytes.is_empty());
        // Reported to the engine in the background.
        let until = Instant::now() + Duration::from_secs(5);
        while engine.script().completed.is_empty() && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(engine.script().completed[0].task_token, b"token-1");

        // The calls so far are measured: the task was polled for and its
        // outcome reported.
        // The report is counted once its answer is back, which can be a
        // moment after the engine has it.
        let until = Instant::now() + Duration::from_secs(5);
        while wire_metrics(host).work.unwrap().task_reports == 0 && Instant::now() < until {
            std::thread::sleep(Duration::from_millis(10));
        }
        let metrics = wire_metrics(host);
        assert_eq!(
            metrics.latency_bucket_bounds_ms,
            [1, 5, 10, 25, 50, 100, 250, 500, 1_000, 2_500, 5_000, 10_000]
        );
        let polls = &metrics.methods["/orcher.v1.ExecutionService/PollTaskExecution"];
        assert!(polls.calls >= 1);
        assert_eq!(
            polls.latency_buckets.len(),
            metrics.latency_bucket_bounds_ms.len() + 1
        );
        let work = metrics.work.unwrap();
        assert_eq!((work.tasks, work.task_reports), (1, 1));

        // A pull waiting when the worker stops ends.
        let pull = lib.id();
        assert_eq!(unsafe { orcher_host_next_task(host, pull) }, 0);
        let stop = lib.id();
        assert_eq!(unsafe { orcher_host_shutdown(host, stop) }, 0);
        assert_eq!(lib.result(stop).0, ORCHER_OK);
        assert_eq!(lib.result(pull).0, ORCHER_ENDED);
        // The measurements stay readable after shutdown, until the free.
        assert_eq!(wire_metrics(host).work.unwrap().task_reports, 1);
        unsafe { orcher_host_free(host) };
    })
    .await
    .unwrap();
}

/// The host's wire metrics, through the C interface.
fn wire_metrics(host: *mut OrcherHost) -> host::WireMetrics {
    let mut out = OrcherBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    assert_eq!(
        unsafe { orcher_host_wire_metrics(host, &mut out) },
        ORCHER_OK
    );
    host::WireMetrics::decode(taken(&mut out).as_slice()).unwrap()
}

/// A cancelled pull completes once, as cancelled.
#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_pull_completes_once() {
    let engine = Engine::default();
    let addr = engine.serve().await;
    tokio::task::spawn_blocking(move || {
        let mut lib = Lib::new();
        let host = lib.start(options(format!("http://{addr}")));
        let id = lib.id();
        assert_eq!(unsafe { orcher_host_next_task(host, id) }, 0);
        unsafe { orcher_cancel(lib.runtime, id) };
        assert_eq!(lib.result(id).0, ORCHER_CANCELLED);
        // Nothing more for it.
        lib.drain(100);
        assert!(!lib.finished.contains_key(&id));
        let stop = lib.id();
        unsafe { orcher_host_shutdown(host, stop) };
        lib.result(stop);
        unsafe { orcher_host_free(host) };
    })
    .await
    .unwrap();
}

/// Options that cannot start a host come back as an encoded error, with
/// its code.
#[test]
fn bad_options_fail_with_an_encoded_error() {
    let mut lib = Lib::new();
    let id = lib.id();
    let options = host::HostOptions::default().encode_to_vec();
    assert_eq!(
        unsafe { orcher_host_start(lib.runtime, id, options.as_ptr(), options.len()) },
        0
    );
    let (status, bytes, handle) = lib.result(id);
    assert_eq!(status, ORCHER_ERROR);
    assert!(handle.is_null());
    let error = client::ClientError::decode(bytes.as_slice()).unwrap();
    assert!(error.message.contains("connection"), "{}", error.message);
    assert_ne!(error.code, client::ErrorCode::Unspecified as i32);

    // Empty bytes in are fine too: an empty HostOptions.
    let id = lib.id();
    assert_eq!(
        unsafe { orcher_host_start(lib.runtime, id, std::ptr::null(), 0) },
        0
    );
    assert_eq!(lib.result(id).0, ORCHER_ERROR);
}

/// NULL handles are refused, not followed.
#[test]
fn null_handles_are_refused() {
    assert_eq!(unsafe { orcher_host_next_task(std::ptr::null(), 1) }, -1);
    assert_eq!(
        unsafe { orcher_host_start(std::ptr::null(), 1, std::ptr::null(), 0) },
        -1
    );
    assert_eq!(
        unsafe { orcher_client_call(std::ptr::null(), 1, std::ptr::null(), 0) },
        -1
    );
    let mut out = OrcherBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    let status = unsafe { orcher_host_heartbeat(std::ptr::null(), std::ptr::null(), 0, &mut out) };
    assert_eq!(status, ORCHER_ERROR);
    assert!(
        client::ClientError::decode(unsafe { std::slice::from_raw_parts(out.ptr, out.len) })
            .is_ok()
    );
    unsafe { orcher_bytes_free(out.ptr, out.len) };
    let status = unsafe { orcher_host_wire_metrics(std::ptr::null(), &mut out) };
    assert_eq!(status, ORCHER_ERROR);
    assert!(client::ClientError::decode(taken(&mut out).as_slice()).is_ok());
    unsafe { orcher_bytes_free(std::ptr::null_mut(), 0) };
}

/// A client call through the C interface is answered with a ClientAnswer,
/// which carries the call's own error.
#[test]
fn a_client_call_is_answered_with_a_client_answer() {
    let mut lib = Lib::new();
    let options = host::ConnectOptions {
        // Nothing listens here: the call itself fails.
        url: "http://127.0.0.1:1".into(),
        connect_timeout: Some(orcher_proto::prost_types::Duration {
            seconds: 1,
            nanos: 0,
        }),
        ..Default::default()
    }
    .encode_to_vec();
    let mut client_handle = std::ptr::null_mut();
    let mut error = OrcherBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    let status = unsafe {
        orcher_client_connect(
            lib.runtime,
            options.as_ptr(),
            options.len(),
            &mut client_handle,
            &mut error,
        )
    };
    assert_eq!(status, ORCHER_OK);
    assert!(error.ptr.is_null());

    let call = client::ClientCall {
        call: Some(client::client_call::Call::GetStatus(client::GetStatus {
            workflow: Some(client::WorkflowRef {
                workflow_id: "order-7".into(),
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
    .encode_to_vec();
    let id = lib.id();
    assert_eq!(
        unsafe { orcher_client_call(client_handle, id, call.as_ptr(), call.len()) },
        0
    );
    let (status, bytes, _) = lib.result(id);
    assert_eq!(status, ORCHER_OK);
    let answer = client::ClientAnswer::decode(bytes.as_slice()).unwrap();
    assert!(matches!(
        answer.answer,
        Some(client::client_answer::Answer::Error(_))
    ));
    unsafe { orcher_client_free(client_handle) };

    // Bad options are refused at once, with an encoded error.
    let status = unsafe {
        orcher_client_connect(
            lib.runtime,
            std::ptr::null(),
            0,
            &mut client_handle,
            &mut error,
        )
    };
    assert_eq!(status, ORCHER_ERROR);
    assert!(client_handle.is_null());
    assert!(!error.ptr.is_null());
    unsafe { orcher_bytes_free(error.ptr, error.len) };
}

/// Freeing the runtime wakes a thread waiting on it.
#[test]
fn freeing_the_runtime_wakes_the_waiter() {
    let runtime = orcher_runtime_new(1) as usize;
    let waiter = std::thread::spawn(move || {
        let mut out: Vec<OrcherDone> = Vec::with_capacity(1);
        unsafe { orcher_wait(runtime as *const OrcherRuntime, out.as_mut_ptr(), 1, 60_000) }
    });
    std::thread::sleep(Duration::from_millis(100));
    let freed = Instant::now();
    unsafe { orcher_runtime_free(runtime as *mut OrcherRuntime) };
    assert_eq!(waiter.join().unwrap(), 0);
    assert!(freed.elapsed() < Duration::from_secs(5));
}

/// Takes the bytes a call wrote to `out`, freeing them.
fn taken(out: &mut OrcherBytes) -> Vec<u8> {
    let (ptr, len) = (out.ptr, out.len);
    out.ptr = std::ptr::null_mut();
    out.len = 0;
    if ptr.is_null() {
        assert_eq!(len, 0);
        return Vec::new();
    }
    let bytes = unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec();
    unsafe { orcher_bytes_free(ptr, len) };
    bytes
}

/// A recorded activation: a run whose journal records the task "charge" as
/// step "charge_0", done.
fn charged(history_after_entry_id: i64) -> Vec<u8> {
    use orcher_proto::orcher::v1::{
        journal_entry::Attributes, EntryType, JournalEntry, PollWorkflowExecutionResponse,
        StepCompletedEventAttributes, TaskScheduledEventAttributes,
    };
    let entry = |entry_id, entry_type: EntryType, attributes| JournalEntry {
        entry_id,
        entry_type: entry_type as i32,
        attributes: Some(attributes),
        timestamp: Some(orcher_proto::prost_types::Timestamp {
            seconds: entry_id,
            nanos: 0,
        }),
        ..Default::default()
    };
    PollWorkflowExecutionResponse {
        workflow_id: "order-7".into(),
        execution_id: "run-1".into(),
        workflow_type: "checkout".into(),
        task_queue: "orders".into(),
        stream_entry_id: "act-1".into(),
        history_after_entry_id,
        journal: vec![
            entry(
                1,
                EntryType::WorkflowExecutionStarted,
                Attributes::WorkflowExecutionStarted(Default::default()),
            ),
            entry(
                2,
                EntryType::TaskScheduled,
                Attributes::TaskScheduled(TaskScheduledEventAttributes {
                    task_id: "charge_0".into(),
                    task_type: "charge".into(),
                    ..Default::default()
                }),
            ),
            entry(
                3,
                EntryType::StepCompleted,
                Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: "charge_0".into(),
                    result: br#""ok""#.to_vec(),
                    execution_attempt: 1,
                    ..Default::default()
                }),
            ),
        ],
        ..Default::default()
    }
    .encode_to_vec()
}

/// An answer to `charged` that runs `task_type` at step "charge_0".
fn charging(task_type: &str, satisfied: bool) -> Vec<u8> {
    use orcher_proto::kernel::v1::{
        command, run_activation_result, Command, Commands, RunActivationResult, RunTask,
    };
    RunActivationResult {
        activation_id: b"act-1".to_vec(),
        outcome: Some(run_activation_result::Outcome::Commands(Commands {
            commands: vec![Command {
                seq: 0,
                satisfied,
                step_id: "charge_0".into(),
                what: Some(command::What::RunTask(RunTask {
                    task_type: task_type.into(),
                    ..Default::default()
                })),
                ..Default::default()
            }],
            ..Default::default()
        })),
        ..Default::default()
    }
    .encode_to_vec()
}

/// The replay calls answer at once, with no runtime: whether a recorded
/// activation is a history to replay, what the language is given for it,
/// and whether an answer replays it.
#[test]
fn recorded_activations_are_replayed_without_a_runtime() {
    use orcher_proto::kernel::v1::RunActivation;

    let mut out = OrcherBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };
    for (history_after, whole) in [(0, 1u8), (2, 0u8)] {
        let recorded = charged(history_after);
        let status = unsafe {
            orcher_replay_carries_whole_journal(recorded.as_ptr(), recorded.len(), &mut out)
        };
        assert_eq!(status, ORCHER_OK);
        assert_eq!(taken(&mut out), vec![whole]);
    }

    let recorded = charged(0);
    let ns = b"default";
    let status = unsafe {
        orcher_replay_resolve(
            recorded.as_ptr(),
            recorded.len(),
            ns.as_ptr(),
            ns.len(),
            &mut out,
        )
    };
    assert_eq!(status, ORCHER_OK);
    let activation = RunActivation::decode(taken(&mut out).as_slice()).unwrap();
    assert_eq!(activation.activation_id, b"act-1".to_vec());

    for (task_type, satisfied, violations) in [("charge", true, 0), ("refund", false, 1)] {
        let answer = charging(task_type, satisfied);
        let status = unsafe {
            orcher_replay_check(
                recorded.as_ptr(),
                recorded.len(),
                answer.as_ptr(),
                answer.len(),
                &mut out,
            )
        };
        assert_eq!(status, ORCHER_OK);
        let check = host::ReplayCheck::decode(taken(&mut out).as_slice()).unwrap();
        assert_eq!(check.violations.len(), violations, "{check:?}");
        if violations > 0 {
            assert_eq!(check.violations[0].kind, "task_type");
            assert_eq!(check.violations[0].step_id, "charge_0");
        }
    }

    // Bytes that are not the messages, or a namespace that is not UTF-8, are
    // refused with an encoded error.
    let garbage = [0xffu8, 0xff, 0xff];
    let refused = |status: i64, out: &mut OrcherBytes| {
        assert_eq!(status, ORCHER_ERROR);
        let error = client::ClientError::decode(taken(out).as_slice()).unwrap();
        assert!(!error.message.is_empty());
    };
    unsafe {
        refused(
            orcher_replay_carries_whole_journal(garbage.as_ptr(), garbage.len(), &mut out),
            &mut out,
        );
        refused(
            orcher_replay_resolve(
                garbage.as_ptr(),
                garbage.len(),
                ns.as_ptr(),
                ns.len(),
                &mut out,
            ),
            &mut out,
        );
        refused(
            orcher_replay_resolve(
                recorded.as_ptr(),
                recorded.len(),
                garbage.as_ptr(),
                garbage.len(),
                &mut out,
            ),
            &mut out,
        );
        refused(
            orcher_replay_check(
                recorded.as_ptr(),
                recorded.len(),
                garbage.as_ptr(),
                garbage.len(),
                &mut out,
            ),
            &mut out,
        );
    }

    // With nowhere to write, the call still answers its status.
    let status = unsafe {
        orcher_replay_carries_whole_journal(recorded.as_ptr(), recorded.len(), std::ptr::null_mut())
    };
    assert_eq!(status, ORCHER_OK);
}

/// A worker whose tokens come from a function of the language asks for one
/// through `orcher_api_key_next`, is answered with `orcher_api_key_answer`,
/// and works with it.
#[tokio::test(flavor = "multi_thread")]
async fn a_token_is_asked_of_the_language_and_the_worker_runs_with_it() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let addr = engine.serve().await;
    tokio::task::spawn_blocking(move || {
        let mut lib = Lib::new();
        let pull = lib.id();
        assert_eq!(unsafe { orcher_api_key_next(lib.runtime, pull) }, 0);

        let mut options = options(format!("http://{addr}"));
        options.connection.as_mut().unwrap().api_key_provider = "vault".into();
        let start = lib.id();
        let encoded = options.encode_to_vec();
        assert_eq!(
            unsafe { orcher_host_start(lib.runtime, start, encoded.as_ptr(), encoded.len()) },
            0
        );

        // The language's function is asked by name, and answers.
        let (status, bytes, _) = lib.result(pull);
        assert_eq!(status, ORCHER_OK);
        let request = host::ApiKeyRequest::decode(bytes.as_slice()).unwrap();
        assert_eq!(request.provider, "vault");
        let answer = host::ApiKeyAnswer {
            request_id: request.request_id,
            token: "from-vault".into(),
            ..Default::default()
        }
        .encode_to_vec();
        assert_eq!(
            unsafe { orcher_api_key_answer(answer.as_ptr(), answer.len()) },
            0
        );
        assert_eq!(
            unsafe { orcher_api_key_answer([0xff, 0xff].as_ptr(), 2) },
            -1
        );

        let (status, _, handle) = lib.result(start);
        assert_eq!(status, ORCHER_OK);
        let id = lib.id();
        assert_eq!(unsafe { orcher_host_next_task(handle, id) }, 0);
        let (status, bytes, _) = lib.result(id);
        assert_eq!(status, ORCHER_OK);
        let assignment = host::TaskAssignment::decode(bytes.as_slice()).unwrap();
        assert_eq!(assignment.token, b"token-1");
        let outcome = host::TaskOutcome {
            token: assignment.token,
            result: Some(host::task_outcome::Result::Value(Payload::default())),
            ..Default::default()
        }
        .encode_to_vec();
        let id = lib.id();
        assert_eq!(
            unsafe { orcher_host_complete_task(handle, id, outcome.as_ptr(), outcome.len()) },
            0
        );
        assert_eq!(lib.result(id).0, ORCHER_OK);

        let stop = lib.id();
        assert_eq!(unsafe { orcher_host_shutdown(handle, stop) }, 0);
        assert_eq!(lib.result(stop).0, ORCHER_OK);
        unsafe { orcher_host_free(handle) };
    })
    .await
    .unwrap();
}
