//! The host's work as encoded protocol messages: what a language binding
//! exchanges with it.

use std::time::Duration;

use crate::common::{activation, task, Engine};
use orcher_proto::host::v1::{
    task_outcome, HeartbeatAnswer, TaskAssignment, TaskHeartbeat, TaskOutcome,
};
use orcher_proto::kernel::v1::{
    command, run_activation_result, Command, Commands, Payload, RunActivation, RunActivationResult,
    RunTask,
};
use orcher_proto::prost::Message;
use orcher_sdk_core::{Error, Host, HostConfig, Registrations};

async fn worker(engine: &Engine) -> Host {
    let addr = engine.serve().await;
    Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300)),
        Registrations::new(["checkout"], ["charge"], [] as [&str; 0]),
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

fn call(seq: u64, satisfied: bool, step_id: &str, task_type: &str) -> Command {
    Command {
        seq,
        satisfied,
        step_id: step_id.into(),
        what: Some(command::What::RunTask(RunTask {
            task_type: task_type.into(),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// An activation crosses encoded, and its encoded answer reaches the engine.
#[tokio::test]
async fn an_activation_and_its_answer_cross_encoded() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = worker(&engine).await;
    let encoded = host.encoded();

    let bytes = encoded.next_activation().await.expect("an activation");
    let activation = RunActivation::decode(bytes.as_slice()).expect("a RunActivation");
    assert_eq!(activation.activation_id, b"act-1");

    let answer = RunActivationResult {
        activation_id: activation.activation_id,
        // The recorded task, answered from history, then a new one.
        outcome: Some(run_activation_result::Outcome::Commands(Commands {
            commands: vec![
                call(0, true, "charge_0", "charge"),
                call(1, false, "ship_1", "ship"),
            ],
            ..Default::default()
        })),
        ..Default::default()
    };
    encoded
        .complete_activation(&answer.encode_to_vec())
        .await
        .unwrap();
    eventually("the answer reached the engine", || {
        !engine.script().workflow_completions.is_empty()
    })
    .await;
    host.shutdown().await;
}

/// A task, its heartbeat and its outcome cross encoded.
#[tokio::test]
async fn a_task_its_heartbeat_and_its_outcome_cross_encoded() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("charge_0", "token-1"));
    let host = worker(&engine).await;
    let encoded = host.encoded();

    let bytes = encoded.next_task().await.expect("a task");
    let assignment = TaskAssignment::decode(bytes.as_slice()).expect("a TaskAssignment");
    assert_eq!(assignment.token, b"token-1");

    let answer = encoded
        .heartbeat(
            &TaskHeartbeat {
                token: assignment.token.clone(),
                ..Default::default()
            }
            .encode_to_vec(),
        )
        .unwrap();
    let answer = HeartbeatAnswer::decode(answer.as_slice()).expect("a HeartbeatAnswer");
    assert!(!answer.cancel_requested);

    let outcome = TaskOutcome {
        token: assignment.token,
        result: Some(task_outcome::Result::Value(Payload {
            data: b"{}".to_vec(),
            ..Default::default()
        })),
        ..Default::default()
    };
    encoded
        .complete_task(&outcome.encode_to_vec())
        .await
        .unwrap();
    eventually("the outcome reached the engine", || {
        !engine.script().completed.is_empty()
    })
    .await;
    host.shutdown().await;
}

/// Bytes that are not the message an operation takes are refused as a
/// protocol error, and nothing is sent.
#[tokio::test]
async fn bytes_that_are_not_the_message_are_a_protocol_error() {
    let engine = Engine::default();
    let host = worker(&engine).await;
    let encoded = host.encoded();
    let garbage = [0xff, 0xff, 0xff];

    assert!(matches!(
        encoded.complete_activation(&garbage).await,
        Err(Error::Protocol(_))
    ));
    assert!(matches!(
        encoded.complete_task(&garbage).await,
        Err(Error::Protocol(_))
    ));
    assert!(matches!(
        encoded.heartbeat(&garbage),
        Err(Error::Protocol(_))
    ));
    assert!(matches!(
        encoded.complete_actor_operation(&garbage).await,
        Err(Error::Protocol(_))
    ));
    assert!(engine.script().workflow_completions.is_empty());
    assert!(engine.script().completed.is_empty());
    host.shutdown().await;
}

/// A task's rate limit reaches the language with its assignment; the cost
/// it used and the provider's refusal reach the engine with its outcome.
#[tokio::test]
async fn a_tasks_rate_limit_crosses_both_ways() {
    use orcher_proto::kernel::v1::Failure;
    use orcher_proto::orcher::v1::RateLimitUse;

    let engine = Engine::default();
    for (step, token) in [("charge_0", "token-1"), ("charge_1", "token-2")] {
        let mut handed = task(step, token);
        handed.rate_limit = Some(RateLimitUse {
            key: "openai".into(),
            cost: 1_200,
            ..Default::default()
        });
        engine.script().tasks.push_back(handed);
    }
    let host = worker(&engine).await;
    let encoded = host.encoded();

    // A call that went through, using fewer tokens than expected.
    let bytes = encoded.next_task().await.expect("a task");
    let assignment = TaskAssignment::decode(bytes.as_slice()).expect("a TaskAssignment");
    let limit = assignment.rate_limit.expect("the task's rate limit");
    assert_eq!((limit.key.as_str(), limit.cost), ("openai", 1_200));
    let outcome = TaskOutcome {
        token: assignment.token,
        result: Some(task_outcome::Result::Value(Payload {
            data: b"{}".to_vec(),
            ..Default::default()
        })),
        rate_limit_used_cost: 830,
        ..Default::default()
    };
    encoded
        .complete_task(&outcome.encode_to_vec())
        .await
        .unwrap();

    // A call the provider refused, asking for a 20 second wait.
    let bytes = encoded.next_task().await.expect("a task");
    let assignment = TaskAssignment::decode(bytes.as_slice()).expect("a TaskAssignment");
    let outcome = TaskOutcome {
        token: assignment.token,
        result: Some(task_outcome::Result::Failure(Failure {
            message: "429 Too Many Requests".into(),
            ..Default::default()
        })),
        rate_limited_for: Some(orcher_proto::prost_types::Duration {
            seconds: 20,
            nanos: 0,
        }),
        ..Default::default()
    };
    encoded
        .complete_task(&outcome.encode_to_vec())
        .await
        .unwrap();

    eventually("both outcomes reached the engine", || {
        let script = engine.script();
        !script.completed.is_empty() && !script.failed.is_empty()
    })
    .await;
    let (used, wait) = {
        let script = engine.script();
        (
            script.completed[0].rate_limit_used_cost,
            script.failed[0].rate_limited_for,
        )
    };
    assert_eq!(used, 830);
    assert_eq!(wait.expect("the refusal's wait").seconds, 20);
    host.shutdown().await;
}

/// What a task reports it used of a model reaches the engine with its
/// outcome, failed or not; a task that reports nothing sends none.
#[tokio::test]
async fn a_tasks_model_usage_reaches_the_engine() {
    use orcher_proto::host::v1::TaskUsage;
    use orcher_proto::kernel::v1::Failure;

    let engine = Engine::default();
    for (step, token) in [
        ("ask_0", "token-1"),
        ("ask_1", "token-2"),
        ("ask_2", "token-3"),
    ] {
        engine.script().tasks.push_back(task(step, token));
    }
    let host = worker(&engine).await;
    let encoded = host.encoded();
    let usage = TaskUsage {
        input_tokens: 1_000,
        output_tokens: 250,
        finish_reason: "stop".into(),
        cost_micros: 3_800,
        currency: "EUR".into(),
        ..Default::default()
    };

    let mut outcomes = vec![
        Some(task_outcome::Result::Value(Payload {
            data: b"{}".to_vec(),
            ..Default::default()
        })),
        Some(task_outcome::Result::Failure(Failure {
            message: "the reply did not parse".into(),
            ..Default::default()
        })),
        Some(task_outcome::Result::Value(Payload {
            data: b"{}".to_vec(),
            ..Default::default()
        })),
    ]
    .into_iter();
    for reported in [Some(usage.clone()), Some(usage.clone()), None] {
        let bytes = encoded.next_task().await.expect("a task");
        let assignment = TaskAssignment::decode(bytes.as_slice()).expect("a TaskAssignment");
        let outcome = TaskOutcome {
            token: assignment.token,
            result: outcomes.next().unwrap(),
            usage: reported,
            ..Default::default()
        };
        encoded
            .complete_task(&outcome.encode_to_vec())
            .await
            .unwrap();
    }

    eventually("every outcome reached the engine", || {
        let script = engine.script();
        script.completed.len() == 2 && script.failed.len() == 1
    })
    .await;
    {
        let script = engine.script();
        let sent = script.completed[0].usage.clone().expect("the usage");
        assert_eq!(
            (
                sent.input_tokens,
                sent.output_tokens,
                sent.finish_reason.as_str(),
                sent.cost_micros,
                sent.currency.as_str()
            ),
            (1_000, 250, "stop", 3_800, "EUR")
        );
        assert_eq!(
            script.failed[0].usage.as_ref().map(|u| u.output_tokens),
            Some(250)
        );
        assert!(script.completed[1].usage.is_none());
    }
    host.shutdown().await;
}

/// A language on the older protocol reports its cost in micro-USD; it
/// reaches the engine as the same cost in USD.
#[tokio::test]
async fn a_cost_in_micro_usd_reaches_the_engine_in_usd() {
    use orcher_proto::host::v1::TaskUsage;

    let engine = Engine::default();
    engine.script().tasks.push_back(task("ask_0", "token-1"));
    let host = worker(&engine).await;
    let encoded = host.encoded();
    let bytes = encoded.next_task().await.expect("a task");
    let assignment = TaskAssignment::decode(bytes.as_slice()).expect("a TaskAssignment");
    #[allow(deprecated)]
    let usage = TaskUsage {
        cost_micro_usd: 4_100,
        ..Default::default()
    };
    let outcome = TaskOutcome {
        token: assignment.token,
        result: Some(task_outcome::Result::Value(Payload {
            data: b"{}".to_vec(),
            ..Default::default()
        })),
        usage: Some(usage),
        ..Default::default()
    };
    encoded
        .complete_task(&outcome.encode_to_vec())
        .await
        .unwrap();
    eventually("the outcome reached the engine", || {
        !engine.script().completed.is_empty()
    })
    .await;
    let sent = engine.script().completed[0]
        .usage
        .clone()
        .expect("the usage");
    assert_eq!((sent.cost_micros, sent.currency.as_str()), (4_100, "USD"));
    host.shutdown().await;
}

fn chunk(stream: &str, text: &str) -> orcher_proto::host::v1::StreamChunk {
    orcher_proto::host::v1::StreamChunk {
        stream: stream.into(),
        data: Some(Payload {
            data: text.as_bytes().to_vec(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

async fn append(
    encoded: &orcher_sdk_core::EncodedHost,
    writer: orcher_proto::host::v1::stream_append::Writer,
    chunks: Vec<orcher_proto::host::v1::StreamChunk>,
) -> orcher_sdk_core::Result<orcher_proto::host::v1::StreamAppended> {
    let append = orcher_proto::host::v1::StreamAppend {
        writer: Some(writer),
        chunks,
        ..Default::default()
    };
    let bytes = encoded.append_stream(&append.encode_to_vec()).await?;
    Ok(orcher_proto::host::v1::StreamAppended::decode(bytes.as_slice()).unwrap())
}

/// A running task's chunks reach the engine under its token, numbered from 1
/// per stream across its writes, and come back with their offsets.
#[tokio::test]
async fn a_tasks_stream_chunks_reach_the_engine_numbered() {
    use orcher_proto::host::v1::stream_append::Writer;

    let engine = Engine::default();
    engine.script().tasks.push_back(task("ask_0", "token-1"));
    let host = worker(&engine).await;
    let encoded = host.encoded();
    let bytes = encoded.next_task().await.expect("a task");
    let token = TaskAssignment::decode(bytes.as_slice()).unwrap().token;

    let first = append(
        &encoded,
        Writer::TaskToken(token.clone()),
        vec![
            chunk("tokens", "Good"),
            chunk("", "step 1"),
            chunk("tokens", "lo"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(first.offsets, [0, 0, 1]);
    let second = append(
        &encoded,
        Writer::TaskToken(token.clone()),
        vec![chunk("tokens", "!")],
    )
    .await
    .unwrap();
    assert_eq!(second.offsets, [2]);

    let calls = engine.script().append_calls.clone();
    assert_eq!(calls[0].task_token, token);
    let numbered: Vec<_> = calls
        .iter()
        .flat_map(|call| call.appends.iter().map(|a| (a.stream.clone(), a.sequence)))
        .collect();
    assert_eq!(
        numbered,
        [
            ("tokens".to_string(), 1),
            (String::new(), 1),
            ("tokens".to_string(), 2),
            ("tokens".to_string(), 3)
        ]
    );
    host.shutdown().await;
}

/// A write the engine could not take is sent again with the same numbers,
/// and stored once.
#[tokio::test]
async fn a_write_that_did_not_get_through_is_resent_and_stored_once() {
    use orcher_proto::host::v1::stream_append::Writer;

    let engine = Engine::default();
    engine.script().tasks.push_back(task("ask_0", "token-1"));
    engine
        .script()
        .refuse_appends
        .extend([tonic::Code::Unavailable, tonic::Code::Unavailable]);
    let host = worker(&engine).await;
    let encoded = host.encoded();
    let bytes = encoded.next_task().await.expect("a task");
    let token = TaskAssignment::decode(bytes.as_slice()).unwrap().token;

    let appended = append(
        &encoded,
        Writer::TaskToken(token),
        vec![chunk("tokens", "Hi")],
    )
    .await
    .unwrap();
    assert_eq!(appended.offsets, [0]);
    {
        let script = engine.script();
        assert_eq!(script.append_calls.len(), 3);
        assert!(script
            .append_calls
            .iter()
            .all(|call| call.appends[0].sequence == 1));
        assert_eq!(script.streams["tokens"].len(), 1);
    }
    host.shutdown().await;
}

/// A task whose outcome was reported, or that the host never handed out,
/// may not write.
#[tokio::test]
async fn a_task_the_host_does_not_hold_may_not_write() {
    use orcher_proto::host::v1::stream_append::Writer;

    let engine = Engine::default();
    let host = worker(&engine).await;
    let encoded = host.encoded();
    let refused = append(
        &encoded,
        Writer::TaskToken(b"unknown".to_vec()),
        vec![chunk("tokens", "x")],
    )
    .await;
    assert!(matches!(refused, Err(orcher_sdk_core::Error::Protocol(_))));
    assert!(engine.script().append_calls.is_empty());
    host.shutdown().await;
}
