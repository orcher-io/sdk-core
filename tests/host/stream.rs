//! A worker on the stream transport, against a fake engine: work comes on
//! the worker session, and the worker polls instead where none is served.

use std::time::Duration;

use crate::common::typed::TypedWork;
use crate::common::{task, Engine};
use orcher_proto::host::v1::{task_outcome, TaskOutcome};
use orcher_proto::kernel::v1::Payload;
use orcher_proto::kernel::v1::{run_activation_result, Commands, RunActivationResult};
use orcher_proto::orcher::v1::WorkKind;
use orcher_sdk_core::{Host, HostConfig, Registrations, Transport};

async fn stream_worker(engine: &Engine) -> Host {
    let addr = engine.serve().await;
    Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_namespace("payments")
            .with_transport(Transport::Stream),
        Registrations::new([] as [&str; 0], ["charge"], [] as [&str; 0]),
    )
    .await
    .unwrap()
}

async fn eventually(what: &str, mut condition: impl FnMut() -> bool) {
    for _ in 0..300 {
        if condition() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("{what} did not happen in time");
}

/// A task pushed on the session reaches the language, against the credit
/// the worker granted, and its completion reaches the engine.
#[tokio::test]
async fn a_task_pushed_on_the_session_reaches_the_language() {
    let engine = Engine::default();
    engine.script().serves_sessions = true;
    engine
        .script()
        .pushed_tasks
        .push_back(task("charge_0", "token-1"));
    let host = stream_worker(&engine).await;

    let assignment = host.typed().next_task().await.expect("a task");
    assert_eq!(assignment.token, b"token-1");
    assert_eq!(assignment.task_type, "charge");

    {
        let script = engine.script();
        let hello = &script.hellos[0];
        assert_eq!(hello.namespace, "payments");
        assert!(hello
            .capabilities
            .as_ref()
            .unwrap()
            .task_types
            .contains(&"charge".to_string()));
        assert!(script
            .session_credits
            .iter()
            .any(|credit| credit.kind == WorkKind::Task as i32
                && credit.task_queue == "orders"
                && credit.grant > 0));
        // The session registers the worker: no unary registration, and no
        // polling.
        assert!(script.registrations.is_empty());
        assert!(script.polled_queues.is_empty());
    }

    host.typed()
        .complete_task(TaskOutcome {
            token: assignment.token.clone(),
            result: Some(task_outcome::Result::Value(Payload {
                data: b"\"charged\"".to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();
    eventually("the completion", || !engine.script().completed.is_empty()).await;
    host.shutdown().await;
    assert_eq!(engine.script().session_drains, ["shutdown"]);
}

/// Never more work is pushed than the worker granted credit for.
#[tokio::test]
async fn grants_no_more_credit_than_the_budget() {
    let engine = Engine::default();
    engine.script().serves_sessions = true;
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_concurrency(1, 2, 1)
            .with_transport(Transport::Stream),
        Registrations::new([] as [&str; 0], ["charge"], [] as [&str; 0]),
    )
    .await
    .unwrap();
    eventually("a grant", || !engine.script().session_credits.is_empty()).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    let outstanding: i64 = engine
        .script()
        .session_credits
        .iter()
        .filter(|credit| credit.kind == WorkKind::Task as i32)
        .map(|credit| i64::from(credit.grant) - i64::from(credit.withdraw))
        .sum();
    assert!((1..=2).contains(&outstanding), "{outstanding} granted");
    host.shutdown().await;
}

/// An engine that does not serve sessions: the worker registers and polls,
/// as on the polling transport.
#[tokio::test]
async fn polls_where_the_engine_serves_no_sessions() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let host = stream_worker(&engine).await;

    let assignment = host.typed().next_task().await.expect("a task");
    assert_eq!(assignment.token, b"token-1");
    eventually("the registration", || {
        !engine.script().registrations.is_empty()
    })
    .await;
    assert!(engine.script().hellos.is_empty());
    host.shutdown().await;
    eventually("the deregistration", || {
        !engine.script().deregistrations.is_empty()
    })
    .await;
}

/// A workflow activation pushed on the session reaches the language, and
/// the session's hello says what the workflow driver does with its work.
#[tokio::test]
async fn an_activation_pushed_on_the_session_reaches_the_language() {
    let engine = Engine::default();
    engine.script().serves_sessions = true;
    engine
        .script()
        .pushed_activations
        .push_back(crate::common::activation("act-1"));
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_transport(Transport::Stream),
        Registrations::new(["checkout"], [] as [&str; 0], [] as [&str; 0]),
    )
    .await
    .unwrap();

    let run = host.typed().next_activation().await.expect("an activation");
    assert_eq!(run.activation_id, b"act-1");
    {
        let script = engine.script();
        assert!(script.hellos[0]
            .capabilities
            .as_ref()
            .unwrap()
            .workflow_types
            .contains(&"checkout".to_string()));
        assert!(script
            .session_credits
            .iter()
            .any(|credit| credit.kind == WorkKind::WorkflowActivation as i32 && credit.grant > 0));
        assert!(script.polled_step_ids.is_empty());
    }

    // Its completion goes on the session too.
    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands::default())),
            ..Default::default()
        })
        .await
        .unwrap();
    eventually("the completion", || {
        !engine.script().workflow_completions.is_empty()
    })
    .await;
    assert_eq!(engine.script().session_reports, ["CompleteWorkflow"]);
    host.shutdown().await;
}

fn charged(token: &[u8]) -> TaskOutcome {
    TaskOutcome {
        token: token.to_vec(),
        result: Some(task_outcome::Result::Value(Payload {
            data: b"\"charged\"".to_vec(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// While the session is open, a task's completion goes on it, not as its
/// own call, and is applied the same way.
#[tokio::test]
async fn a_completion_goes_on_the_session() {
    let engine = Engine::default();
    engine.script().serves_sessions = true;
    engine
        .script()
        .pushed_tasks
        .push_back(task("charge_0", "token-1"));
    let host = stream_worker(&engine).await;

    let assignment = host.typed().next_task().await.expect("a task");
    host.typed()
        .complete_task(charged(&assignment.token))
        .await
        .unwrap();
    eventually("the completion", || !engine.script().completed.is_empty()).await;
    assert_eq!(engine.script().session_reports, ["CompleteTask"]);
    assert_eq!(engine.script().completed[0].task_token, b"token-1");
    host.shutdown().await;
}

/// A report the engine does not take on the session goes as its own call,
/// and keeps going that way while the session lasts.
#[tokio::test]
async fn a_report_the_session_does_not_take_goes_as_its_own_call() {
    let engine = Engine::default();
    engine.script().serves_sessions = true;
    engine.script().session_unserved = vec!["CompleteTask"];
    engine
        .script()
        .pushed_tasks
        .extend([task("charge_0", "token-1"), task("charge_1", "token-2")]);
    let host = stream_worker(&engine).await;

    for expected in 1..=2 {
        let assignment = host.typed().next_task().await.expect("a task");
        host.typed()
            .complete_task(charged(&assignment.token))
            .await
            .unwrap();
        eventually("the completion", || {
            engine.script().completed.len() == expected
        })
        .await;
    }
    // Refused once on the session; the second went straight to the call.
    assert_eq!(engine.script().session_reports, ["CompleteTask"]);
    host.shutdown().await;
}

/// A task's heartbeats go on the session, and a cancellation the engine
/// asks for on it stops the task at once, with no heartbeat needed.
#[tokio::test]
async fn heartbeats_and_cancellations_go_on_the_session() {
    let engine = Engine::default();
    engine.script().serves_sessions = true;
    engine
        .script()
        .pushed_tasks
        .push_back(task("charge_0", "token-1"));
    let host = stream_worker(&engine).await;
    let assignment = host.typed().next_task().await.expect("a task");

    host.typed().heartbeat(&assignment.token, None);
    eventually("the heartbeat", || !engine.script().heartbeats.is_empty()).await;
    assert!(engine.script().session_reports.contains(&"TaskHeartbeats"));

    let waiting = {
        let host = host.clone();
        let token = assignment.token.clone();
        tokio::spawn(async move { host.task_cancelled(&token).await })
    };
    engine
        .script()
        .session_cancels
        .push_back(assignment.token.clone());
    assert!(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .expect("the cancellation in time")
            .unwrap(),
        "the cancellation wait did not report the request"
    );
    // Only the one heartbeat: the cancellation came without another.
    assert_eq!(engine.script().heartbeats.len(), 1);
    host.shutdown().await;
}

/// A stream the engine moves is opened again naming the session it had, so
/// the engine can hand that session's claims to the new one.
#[tokio::test]
async fn a_moved_session_is_resumed() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_sessions = true;
        script.resumes_sessions = true;
        script.session_moves = 1;
    }
    let host = stream_worker(&engine).await;
    eventually("the second hello", || engine.script().hellos.len() >= 2).await;
    {
        let script = engine.script();
        assert_eq!(script.hellos[0].resume_session_id, "");
        assert_eq!(script.hellos[1].resume_session_id, "session-1");
    }
    // Work pushed on the resumed stream still reaches the language.
    engine
        .script()
        .pushed_tasks
        .push_back(task("charge_0", "token-1"));
    let assignment = host.typed().next_task().await.expect("a task");
    assert_eq!(assignment.token, b"token-1");
    host.shutdown().await;
}
