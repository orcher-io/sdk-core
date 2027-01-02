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

/// The engine is granted every free credit, not one poll's worth: it serves
/// them with several claims of its own, so a worker on the stream keeps as
/// much work coming as one with several pollers.
#[tokio::test]
async fn grants_every_free_credit() {
    let engine = Engine::default();
    engine.script().serves_sessions = true;
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_concurrency(1, 40, 1)
            .with_transport(Transport::Stream),
        Registrations::new([] as [&str; 0], ["charge"], [] as [&str; 0]),
    )
    .await
    .unwrap();
    let outstanding = || -> i64 {
        engine
            .script()
            .session_credits
            .iter()
            .filter(|credit| credit.kind == WorkKind::Task as i32)
            .map(|credit| i64::from(credit.grant) - i64::from(credit.withdraw))
            .sum()
    };
    eventually("every free credit granted", || outstanding() == 40).await;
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

/// A resumed stream first tells the engine every task the worker holds,
/// so one the engine started for it and lost on the way is offered again at
/// once. The first stream says nothing: nothing was held before it.
#[tokio::test]
async fn a_resumed_session_lists_the_tasks_it_holds() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_sessions = true;
        script.resumes_sessions = true;
        script.pushed_tasks.push_back(task("charge_0", "token-1"));
    }
    let host = stream_worker(&engine).await;
    // The language holds the task and sends no result.
    let assignment = host.typed().next_task().await.expect("a task");
    assert_eq!(assignment.token, b"token-1");
    assert!(engine.script().held_tasks.is_empty());

    engine.script().session_moves = 1;
    eventually("the second hello", || engine.script().hellos.len() >= 2).await;
    eventually("the held tasks", || !engine.script().held_tasks.is_empty()).await;
    assert_eq!(engine.script().held_tasks, [vec![b"token-1".to_vec()]]);
    host.shutdown().await;
}

/// A resumed stream also names the runs whose activation the worker holds,
/// so one the engine claimed for it and lost on the way is offered again at
/// once.
#[tokio::test]
async fn a_resumed_session_lists_the_activations_it_holds() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_sessions = true;
        script.resumes_sessions = true;
        script
            .pushed_activations
            .push_back(crate::common::activation("act-1"));
    }
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_transport(Transport::Stream),
        Registrations::new(["checkout"], [] as [&str; 0], [] as [&str; 0]),
    )
    .await
    .unwrap();
    // The language holds the activation and sends no answer.
    let run = host.typed().next_activation().await.expect("an activation");
    assert_eq!(run.activation_id, b"act-1");

    engine.script().session_moves = 1;
    eventually("the held activations", || {
        !engine.script().held_activations.is_empty()
    })
    .await;
    let execution_id = crate::common::activation("act-1").execution_id;
    assert_eq!(engine.script().held_activations, [vec![execution_id]]);
    // No task driver here: nothing is said about tasks.
    assert!(engine.script().held_tasks.is_empty());
    host.shutdown().await;
}

/// On the session, the hello registers the actor handlers, operations are
/// pushed against the actor credit, and their completions and state calls
/// go on the session, leaving the service id to it.
#[tokio::test]
async fn actor_operations_go_on_the_session() {
    use orcher_proto::host::v1::{actor_result, ActorResult};
    use orcher_proto::orcher::v1::ActorOperation;
    use orcher_sdk_core::{ActorHandler, StateScope};

    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_sessions = true;
        script.pushed_operations.push_back(ActorOperation {
            operation_id: "op-1".into(),
            execution_id: "op-1-exec".into(),
            actor_name: "Cart".into(),
            key: "user-7".into(),
            operation: "add_item".into(),
            payload: br#"{"sku":"A1"}"#.to_vec(),
            ..Default::default()
        });
    }
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_namespace("shop")
            .with_transport(Transport::Stream),
        Registrations::default().with_actor_handlers([ActorHandler::exclusive("Cart", "add_item")]),
    )
    .await
    .unwrap();

    let operation = host
        .typed()
        .next_actor_operation()
        .await
        .expect("an operation");
    assert_eq!(operation.operation_id, "op-1");
    {
        let script = engine.script();
        let handlers = &script.hellos[0].actor_handlers;
        assert_eq!(handlers.len(), 1);
        assert_eq!(handlers[0].actor_name, "Cart");
        assert!(script.handler_registrations.is_empty());
        assert!(script
            .session_credits
            .iter()
            .any(|credit| credit.kind == WorkKind::ActorOperation as i32 && credit.grant > 0));
    }

    let scope = StateScope::new("Cart", "user-7", "op-1-exec").with_operation_id("op-1");
    host.set_actor_state(&scope, "items", b"[1]".to_vec(), None)
        .await
        .unwrap();
    let stored = host
        .get_actor_state(&scope, "items")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.value, b"[1]");

    host.typed()
        .complete_actor_operation(ActorResult {
            operation_id: "op-1".into(),
            execution_id: "op-1-exec".into(),
            result: Some(actor_result::Result::Value(Payload {
                data: b"42".to_vec(),
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();
    eventually("the completion", || {
        !engine.script().actor_completions.is_empty()
    })
    .await;
    assert_eq!(
        engine.script().session_reports,
        ["SetState", "GetState", "CompleteActorOperation"]
    );
    host.shutdown().await;
    assert!(engine.script().deregistrations.is_empty());
}

/// Of an engine that serves no sessions, the actor handlers are registered
/// as a polling worker registers them, and operations are polled.
#[tokio::test]
async fn actor_handlers_are_registered_where_no_session_is_served() {
    use orcher_proto::orcher::v1::ActorOperation;
    use orcher_sdk_core::ActorHandler;

    let engine = Engine::default();
    engine.script().actor_operations = vec![ActorOperation {
        operation_id: "op-1".into(),
        execution_id: "op-1-exec".into(),
        actor_name: "Cart".into(),
        key: "user-7".into(),
        operation: "add_item".into(),
        ..Default::default()
    }];
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_transport(Transport::Stream),
        Registrations::default().with_actor_handlers([ActorHandler::exclusive("Cart", "add_item")]),
    )
    .await
    .unwrap();
    let operation = host
        .typed()
        .next_actor_operation()
        .await
        .expect("an operation");
    assert_eq!(operation.operation_id, "op-1");
    assert_eq!(engine.script().handler_registrations.len(), 1);
    host.shutdown().await;
}

/// A worker whose stream kept failing while the engine was down polls for
/// its work, and once the engine is back it takes its work from the stream
/// again: it ends the registration it polled under and stops polling.
#[tokio::test]
async fn a_worker_returns_to_the_stream_after_an_outage() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_sessions = true;
        script.sessions_down = true;
    }
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_transport(Transport::Stream)
            .with_stream_retry(Duration::from_secs(1)),
        Registrations::new([] as [&str; 0], ["charge"], [] as [&str; 0]),
    )
    .await
    .unwrap();

    // Three failed opens, about 3.5 s, then the worker polls.
    let polling = async {
        loop {
            {
                let script = engine.script();
                if !script.polled_queues.is_empty() && !script.registrations.is_empty() {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(10), polling)
        .await
        .expect("the worker polls once the stream keeps failing");
    assert!(engine.script().hellos.is_empty());

    // The engine is back: the next try opens the stream.
    engine.script().sessions_down = false;
    let reopened = async {
        while engine.script().hellos.is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), reopened)
        .await
        .expect("the worker opens the stream again");
    eventually("the polling registration to end", || {
        !engine.script().deregistrations.is_empty()
    })
    .await;

    // Each poller's open poll ends; then no poller polls again.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let polled = engine.script().polled_queues.len();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(engine.script().polled_queues.len(), polled, "still polling");

    // Work comes on the stream again.
    engine
        .script()
        .pushed_tasks
        .push_back(task("charge_0", "token-1"));
    let assignment = tokio::time::timeout(Duration::from_secs(5), host.typed().next_task())
        .await
        .expect("a pushed task in time")
        .expect("a task");
    assert_eq!(assignment.token, b"token-1");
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
}

/// A token renewed while the session is open does not close it; when the
/// engine ends the session because the old token is no longer good, it is
/// opened again, and resumed, with the renewed one.
#[tokio::test]
async fn a_token_renewed_while_the_session_is_open_is_used_when_it_reopens() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_sessions = true;
        script.resumes_sessions = true;
    }
    let addr = engine.serve().await;
    let issued = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = issued.clone();
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_transport(Transport::Stream)
            .with_api_key_provider(move || {
                let n = counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                async move {
                    Ok(orcher_sdk_core::ApiKeyToken::new(format!("token-{n}"))
                        .expiring_at(std::time::SystemTime::now() + Duration::from_secs(6)))
                }
            }),
        Registrations::new([] as [&str; 0], ["charge"], [] as [&str; 0]),
    )
    .await
    .unwrap();
    eventually("the first hello", || engine.script().hellos.len() == 1).await;

    // Renewed in the background after about 5 s (80% of its life, and
    // never sooner than 5 s after the last); the session stays open.
    for _ in 0..1_000 {
        if issued.load(std::sync::atomic::Ordering::SeqCst) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        issued.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "no renewal"
    );
    assert_eq!(engine.script().hellos.len(), 1, "the open session was kept");

    engine.script().session_credential_ends = 1;
    for _ in 0..1_000 {
        if engine.script().hellos.len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    {
        let script = engine.script();
        assert!(script.hellos.len() >= 2, "the session was not opened again");
        assert_eq!(script.hellos[1].resume_session_id, "session-1");
        assert_eq!(script.session_authorizations[0], "Bearer token-1");
        assert_ne!(
            script.session_authorizations[1], "Bearer token-1",
            "reopened with the old token"
        );
    }
    host.shutdown().await;
}
