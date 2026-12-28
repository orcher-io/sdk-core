//! Tasks handed to the language by pull, against a fake engine.

use crate::common::typed::TypedWork;
use std::time::Duration;

use crate::common::{task, Engine};
use orcher_proto::host::v1::{task_outcome, TaskOutcome};
use orcher_proto::kernel::v1::{Failure, Payload};
use orcher_sdk_core::{Host, HostConfig, Registrations};

async fn task_worker(engine: &Engine) -> Host {
    let addr = engine.serve().await;
    Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(std::time::Duration::from_millis(300))
            .with_namespace("payments"),
        Registrations::new([] as [&str; 0], ["charge"], [] as [&str; 0]),
    )
    .await
    .unwrap()
}

/// Waits a bounded time for `condition`.
async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    for _ in 0..200 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what} did not happen in time");
}

fn value(data: &[u8]) -> Option<task_outcome::Result> {
    Some(task_outcome::Result::Value(Payload {
        data: data.to_vec(),
        metadata: Default::default(),
        ..Default::default()
    }))
}

/// A task the engine hands out reaches the language whole.
#[tokio::test]
async fn a_task_reaches_the_language_whole() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let host = task_worker(&engine).await;

    let assignment = host.typed().next_task().await.expect("a task");
    assert_eq!(assignment.token, b"token-1");
    assert_eq!(assignment.task_id, "charge_0");
    assert_eq!(assignment.task_type, "charge");
    assert_eq!(assignment.attempt, 2);
    let run = assignment.run.as_ref().unwrap();
    assert_eq!(
        (run.workflow_id.as_str(), run.run_id.as_str()),
        ("order-7", "run-1")
    );
    assert_eq!(run.namespace, "payments");
    assert_eq!(assignment.input[0].data, br#"{"amount":7}"#);
    assert_eq!(assignment.attempt_timeout.as_ref().unwrap().seconds, 30);

    host.typed()
        .complete_task(TaskOutcome {
            token: assignment.token.clone(),
            result: value(b"\"charged\""),
            ..Default::default()
        })
        .await
        .unwrap();
    eventually("the completion", || !engine.script().completed.is_empty()).await;
    assert_eq!(engine.script().completed[0].task_token, b"token-1");
    host.shutdown().await;
}

/// The headers a workflow scheduled a task with reach the task, each as
/// the JSON payload it was encoded as.
#[tokio::test]
async fn a_tasks_headers_reach_the_language() {
    let engine = Engine::default();
    let mut scheduled = task("charge_0", "token-1");
    scheduled
        .headers
        .insert("tenant".into(), br#""acme""#.to_vec());
    engine.script().tasks.push_back(scheduled);
    let host = task_worker(&engine).await;

    let assignment = host.typed().next_task().await.expect("a task");
    let tenant = &assignment.headers["tenant"];
    assert_eq!(tenant.data, br#""acme""#);
    assert_eq!(tenant.metadata["encoding"], b"json");
    host.shutdown().await;
}

/// A task's own failure reaches the engine as the task's failure: with the
/// type and retryability the language gave, and its message as written,
/// never relabelled as an error of the SDK.
#[tokio::test]
async fn a_task_failure_is_reported_as_the_tasks_own() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let host = task_worker(&engine).await;

    let assignment = host.typed().next_task().await.unwrap();
    host.typed()
        .complete_task(TaskOutcome {
            token: assignment.token,
            result: Some(task_outcome::Result::Failure(Failure {
                message: "card declined".into(),
                error_type: "Declined".into(),
                non_retryable: true,
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("the failure", || !engine.script().failed.is_empty()).await;
    let failure = engine.script().failed[0].failure.clone().unwrap();
    assert_eq!(failure.message, "card declined");
    assert_eq!(failure.failure_type, "Declined");
    assert!(failure.non_retryable);
    host.shutdown().await;
}

/// A heartbeat carries its details to the engine, and a cancellation request
/// comes back through it and through the cancellation wait.
#[tokio::test]
async fn a_cancellation_request_reaches_a_heartbeating_task() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    engine.script().cancel_requested = true;
    let host = task_worker(&engine).await;
    let assignment = host.typed().next_task().await.unwrap();

    let waiting = {
        let host = host.clone();
        let token = assignment.token.clone();
        tokio::spawn(async move { host.task_cancelled(&token).await })
    };
    let details = Payload {
        data: b"half way".to_vec(),
        metadata: Default::default(),
        ..Default::default()
    };
    let mut answered = false;
    for _ in 0..200 {
        if host
            .typed()
            .heartbeat(&assignment.token, Some(details.clone()))
            .cancel_requested
        {
            answered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(answered, "the heartbeat never saw the cancellation request");
    assert!(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .unwrap(),
        "the cancellation wait did not report the request"
    );
    eventually("a heartbeat with details", || {
        engine
            .script()
            .heartbeats
            .iter()
            .any(|beat| beat.details == b"half way")
    })
    .await;
    host.shutdown().await;
}

/// The details a task's code recorded last reach the engine before its
/// result, even when it returns before the next heartbeat was due: the
/// engine keeps them as the task's last progress.
#[tokio::test]
async fn the_last_heartbeat_details_reach_the_engine_before_the_result() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let host = task_worker(&engine).await;
    let assignment = host.typed().next_task().await.unwrap();

    let details = |data: &[u8]| Payload {
        data: data.to_vec(),
        metadata: Default::default(),
        ..Default::default()
    };
    // The first goes out at once; the second, recorded straight after, is
    // held for the heartbeat interval, which the task does not wait out.
    host.typed()
        .heartbeat(&assignment.token, Some(details(b"first")));
    host.typed()
        .heartbeat(&assignment.token, Some(details(b"last")));
    host.typed()
        .complete_task(TaskOutcome {
            token: assignment.token.clone(),
            result: value(b"1"),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("the completion", || !engine.script().completed.is_empty()).await;
    let recorded: Vec<String> = engine
        .script()
        .heartbeats
        .iter()
        .map(|beat| String::from_utf8_lossy(&beat.details).into_owned())
        .collect();
    assert_eq!(
        recorded.last().map(String::as_str),
        Some("last"),
        "the engine had {recorded:?} when the result came"
    );
    host.shutdown().await;
}

/// Once a task's outcome is reported, its cancellation wait ends with `false`
/// and its heartbeats are no longer the host's to answer.
#[tokio::test]
async fn a_reported_task_is_no_longer_held() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let host = task_worker(&engine).await;
    let assignment = host.typed().next_task().await.unwrap();

    let waiting = {
        let host = host.clone();
        let token = assignment.token.clone();
        tokio::spawn(async move { host.task_cancelled(&token).await })
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    host.typed()
        .complete_task(TaskOutcome {
            token: assignment.token.clone(),
            result: value(b"1"),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!tokio::time::timeout(Duration::from_secs(2), waiting)
        .await
        .unwrap()
        .unwrap());
    assert!(!host.task_cancelled(&assignment.token).await);
    assert!(
        !host
            .typed()
            .heartbeat(&assignment.token, None)
            .cancel_requested
    );
    host.shutdown().await;
}

/// An outcome with neither a value nor a failure is refused, and nothing is
/// reported for it.
#[tokio::test]
async fn an_empty_outcome_is_refused() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let host = task_worker(&engine).await;
    let assignment = host.typed().next_task().await.unwrap();
    let error = host
        .typed()
        .complete_task(TaskOutcome {
            token: assignment.token,
            result: None,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("value or a failure"), "{error}");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(engine.script().completed.is_empty() && engine.script().failed.is_empty());
    host.shutdown().await;
}

/// A worker that runs no tasks hands out none, at once.
#[tokio::test]
async fn a_worker_without_tasks_hands_out_none() {
    let engine = Engine::default();
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(std::time::Duration::from_millis(300)),
        Registrations::new(["checkout"], [] as [&str; 0], [] as [&str; 0]),
    )
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(100), host.typed().next_task())
            .await
            .unwrap()
            .is_none()
    );
    host.shutdown().await;
}

/// After shutdown, pulls end instead of waiting forever.
#[tokio::test]
async fn pulls_end_after_shutdown() {
    let engine = Engine::default();
    let host = task_worker(&engine).await;
    host.shutdown().await;
    assert!(
        tokio::time::timeout(Duration::from_secs(5), host.typed().next_task())
            .await
            .expect("a pull after shutdown waited forever")
            .is_none()
    );
}

/// The worker's calls to the engine are measured on the wire, by method: a
/// completion the engine refused once is two calls, one refusal by its
/// status code, and one retry (sdk-core#43).
#[tokio::test]
async fn calls_to_the_engine_are_measured_by_method() {
    const POLL: &str = "/orcher.v1.ExecutionService/PollTaskExecution";
    const COMPLETE: &str = "/orcher.v1.ExecutionService/CompleteTaskExecution";
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.tasks.push_back(task("charge_0", "token-1"));
        script
            .refuse_completions
            .push_back(tonic::Code::Unavailable);
    }
    let host = task_worker(&engine).await;

    let assignment = host.typed().next_task().await.expect("a task");
    host.typed()
        .complete_task(TaskOutcome {
            token: assignment.token.clone(),
            result: value(b"\"charged\""),
            ..Default::default()
        })
        .await
        .unwrap();
    eventually("the completion", || !engine.script().completed.is_empty()).await;
    // The engine holds the completion before the call that carried it has
    // returned and been measured.
    eventually("both completion calls measured", || {
        host.wire_metrics()
            .methods
            .get(COMPLETE)
            .is_some_and(|completes| completes.calls == 2)
    })
    .await;

    let wire = host.wire_metrics();
    let polls = &wire.methods[POLL];
    assert!(polls.calls >= 1, "{polls:?}");
    let completes = &wire.methods[COMPLETE];
    assert_eq!(completes.calls, 2, "{completes:?}");
    assert_eq!(
        completes.status_errors,
        std::collections::BTreeMap::from([(tonic::Code::Unavailable as i32, 1)])
    );
    assert_eq!(completes.retries, 1);
    assert_eq!(completes.latency_buckets.iter().sum::<u64>(), 2);

    // The task itself, counted as it was handed over and reported.
    eventually("the report counted", || {
        host.wire_metrics().work.task_reports == 1
    })
    .await;
    let work = host.wire_metrics().work;
    assert_eq!(work.tasks, 1);
    assert_eq!(work.task_input_bytes, br#"{"amount":7}"#.len() as u64);
    assert_eq!(work.task_result_bytes, br#""charged""#.len() as u64);
    assert_eq!(work.task_failures, 0);
    host.shutdown().await;
}

/// The worker's heartbeat tells the engine what it has run: a task reported
/// complete is counted in the next one.
#[tokio::test]
async fn a_completed_task_is_counted_in_the_worker_heartbeat() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_heartbeat_interval(Duration::from_millis(100)),
        Registrations::new([] as [&str; 0], ["charge"], [] as [&str; 0]),
    )
    .await
    .unwrap();

    let assignment = host.typed().next_task().await.expect("a task");
    host.typed()
        .complete_task(TaskOutcome {
            token: assignment.token.clone(),
            result: value(b"{}"),
            ..Default::default()
        })
        .await
        .unwrap();
    eventually("a heartbeat counting the completed task", || {
        engine.script().worker_heartbeats.iter().any(|heartbeat| {
            heartbeat
                .metrics
                .as_ref()
                .is_some_and(|load| load.tasks_completed == 1 && load.tasks_in_progress == 0)
        })
    })
    .await;
    host.shutdown().await;
}
