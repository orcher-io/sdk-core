//! Workflow activations handed to the language as the kernel protocol's
//! messages, against a fake engine.

use crate::common::typed::TypedWork;
use std::time::Duration;

use crate::common::{activation, Engine};
use orcher_proto::kernel::v1::{
    command, outcome, resolution, run_activation_result, Command, Commands, End, Failure, Outcome,
    Payload, ProtocolError, RecordValue, RunActivationResult, RunTask, StartChild, StepIdScheme,
};
use orcher_proto::kernel::v1::{ActivationMode, Patch};
use orcher_proto::orcher::v1::command::Attributes;
use orcher_proto::orcher::v1::{replay_verdict, PollWorkflowExecutionResponse, ReplayClean};
use orcher_sdk_core::{Host, HostConfig, Registrations};

async fn workflow_worker(engine: &Engine) -> Host {
    let addr = engine.serve().await;
    Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(std::time::Duration::from_millis(300)),
        Registrations::new(["checkout"], [] as [&str; 0], [] as [&str; 0]),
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

/// The language receives the history resolved: the run starting with its
/// input, then the recorded task's outcome, with no journal.
#[tokio::test]
async fn an_activation_reaches_the_language_resolved() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;

    let run = host.typed().next_activation().await.expect("an activation");
    assert_eq!(run.activation_id, b"act-1");
    assert_eq!(run.run.as_ref().unwrap().workflow_type, "checkout");
    let kinds: Vec<&str> = run
        .resolutions
        .iter()
        .map(|r| match r.what.as_ref().unwrap() {
            resolution::What::Started(_) => "started",
            resolution::What::Step(_) => "step",
            _ => "other",
        })
        .collect();
    assert_eq!(kinds, ["started", "step"]);
    assert_eq!(run.resolutions[1].step_id, "charge_0");
    host.shutdown().await;
}

/// The answer reaches the engine as commands: the satisfied call checked
/// against history and sent as nothing, the new call as a task with the id
/// the SDK supplied.
#[tokio::test]
async fn an_answer_reaches_the_engine_as_commands() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.unwrap();

    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![
                    call(0, true, "charge_0", "charge"),
                    call(1, false, "ship_1", "ship"),
                ],
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("the completion", || {
        !engine.script().workflow_completions.is_empty()
    })
    .await;
    let completion = engine.script().workflow_completions[0].clone();
    assert_eq!(completion.commands.len(), 1, "{:?}", completion.commands);
    let Some(Attributes::ScheduleTask(task)) = &completion.commands[0].attributes else {
        panic!("{:?}", completion.commands[0]);
    };
    assert_eq!(
        (task.task_id.as_str(), task.task_type.as_str()),
        ("ship_1", "ship")
    );
    // Counted on the wire: one activation with its journal, one report
    // carrying the one command sent (sdk-core#43).
    eventually("the report counted", || {
        host.wire_metrics().work.workflow_reports == 1
    })
    .await;
    let work = host.wire_metrics().work;
    assert_eq!(work.activations, 1);
    assert!(work.activation_journal_entries >= 1, "{work:?}");
    assert_eq!(work.workflow_commands, 1);
    assert_eq!(work.workflow_failures, 0);
    host.shutdown().await;
}

/// Code that has nothing new to issue, as a run held between activations
/// waking on a task it is not waiting for, answers with no commands: the
/// run is suspended, as it was, and never failed.
#[tokio::test]
async fn an_answer_with_nothing_new_suspends_the_run() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.unwrap();

    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![call(0, true, "charge_0", "charge")],
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("the completion", || {
        !engine.script().workflow_completions.is_empty()
    })
    .await;
    let completion = engine.script().workflow_completions[0].clone();
    assert!(completion.commands.is_empty(), "{:?}", completion.commands);
    assert!(engine.script().workflow_failures.is_empty());
    host.shutdown().await;
}

/// Code that no longer issues the recorded step is held, not applied: the
/// kernel's determinism check sees the satisfied calls the language sent.
#[tokio::test]
async fn an_answer_that_disagrees_with_history_is_not_applied() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.unwrap();

    // The journal recorded a `charge` task at charge_0; the code now issues a
    // `refund` there.
    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![call(0, false, "charge_0", "refund")],
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("the activation handed back", || {
        !engine.script().releases.is_empty()
    })
    .await;
    assert!(engine.script().workflow_completions.is_empty());
    assert!(engine.script().workflow_failures.is_empty());
    host.shutdown().await;
}

/// A protocol error hands the activation back at once; it does not fail the
/// run.
#[tokio::test]
async fn a_protocol_error_hands_the_activation_back() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.unwrap();

    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::ProtocolError(
                ProtocolError {
                    message: "unknown resolution".into(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("the release", || !engine.script().releases.is_empty()).await;
    assert!(engine.script().workflow_failures.is_empty());
    assert!(engine.script().workflow_completions.is_empty());
    host.shutdown().await;
}

/// A workflow failure fails the run.
#[tokio::test]
async fn a_workflow_failure_fails_the_run() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.unwrap();

    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::WorkflowFailed(Failure {
                message: "out of stock".into(),
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("the failure", || {
        !engine.script().workflow_failures.is_empty()
    })
    .await;
    let failure = engine.script().workflow_failures[0]
        .failure
        .clone()
        .unwrap();
    assert!(
        failure.message.contains("out of stock"),
        "{}",
        failure.message
    );
    host.shutdown().await;
}

fn failed(activation_id: Vec<u8>, calls: Vec<Command>) -> RunActivationResult {
    RunActivationResult {
        activation_id,
        outcome: Some(run_activation_result::Outcome::WorkflowFailed(Failure {
            message: "out of stock".into(),
            ..Default::default()
        })),
        calls_before_failure: Some(Commands {
            commands: calls,
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Code that fails having reached the recorded step fails the run.
#[tokio::test]
async fn a_failure_after_every_recorded_step_fails_the_run() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.unwrap();

    host.typed()
        .complete_activation(failed(
            run.activation_id,
            vec![call(0, true, "charge_0", "charge")],
        ))
        .await
        .unwrap();

    eventually("the failure", || {
        !engine.script().workflow_failures.is_empty()
    })
    .await;
    assert!(engine.script().releases.is_empty());
    host.shutdown().await;
}

/// Code that fails without reaching the recorded step no longer replays its
/// history, so the run is held, not failed: the kernel's determinism check
/// sees the calls made before the failure.
#[tokio::test]
async fn a_failure_that_left_a_recorded_step_behind_is_held() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.unwrap();

    host.typed()
        .complete_activation(failed(run.activation_id, vec![]))
        .await
        .unwrap();

    eventually("the activation handed back", || {
        !engine.script().releases.is_empty()
    })
    .await;
    assert!(engine.script().workflow_failures.is_empty());
    assert!(engine.script().workflow_completions.is_empty());
    host.shutdown().await;
}

/// An answer to an activation the host does not hold is refused.
#[tokio::test]
async fn an_answer_to_no_held_activation_is_refused() {
    let engine = Engine::default();
    let host = workflow_worker(&engine).await;
    let error = host
        .typed()
        .complete_activation(RunActivationResult {
            activation_id: b"never-handed-out".to_vec(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(error.to_string().contains("no activation"), "{error}");
    host.shutdown().await;
}

/// A worker that reports the kernel's step-id scheme says so on every poll;
/// a run the engine bound to it starts with the scheme, its lineage and the
/// seed derived from it, and the kernel names its steps: a task by its call
/// sequence, a child started without a workflow id from the lineage.
#[tokio::test]
async fn a_run_under_the_kernel_scheme_gets_its_ids_from_the_kernel() {
    let engine = Engine::default();
    let mut fresh = activation("act-1");
    fresh.journal.truncate(1);
    fresh.step_ids = StepIdScheme::Kernel as i32;
    fresh.history_lineage = "lineage-1".into();
    engine.script().activations.push_back(fresh);
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_step_ids([
                orcher_sdk_core::StepIdScheme::Kernel,
                orcher_sdk_core::StepIdScheme::RustV0,
            ]),
        Registrations::new(["checkout"], [] as [&str; 0], [] as [&str; 0]),
    )
    .await
    .unwrap();

    let run = host.typed().next_activation().await.expect("an activation");
    assert_eq!(
        engine.script().polled_step_ids[0],
        [StepIdScheme::Kernel as i32, StepIdScheme::RustV0 as i32]
    );
    let Some(resolution::What::Started(started)) = &run.resolutions[0].what else {
        panic!("the run does not start first: {:?}", run.resolutions);
    };
    assert_eq!(started.step_ids, StepIdScheme::Kernel as i32);
    assert_eq!(started.history_lineage, "lineage-1");
    assert_eq!(
        started.random_seed,
        orcher_sdk_core::kernel::random::seed_for_lineage("lineage-1")
    );

    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![
                    call(0, false, "", "charge"),
                    Command {
                        seq: 1,
                        what: Some(command::What::StartChild(StartChild {
                            workflow_type: "ship".into(),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("the completion", || {
        !engine.script().workflow_completions.is_empty()
    })
    .await;
    let completion = engine.script().workflow_completions[0].clone();
    let Some(Attributes::ScheduleTask(task)) = &completion.commands[0].attributes else {
        panic!("{:?}", completion.commands);
    };
    assert_eq!(task.task_id, "task-0");
    let Some(Attributes::StartChildWorkflow(child)) = &completion.commands[1].attributes else {
        panic!("{:?}", completion.commands);
    };
    assert_eq!(child.workflow_id, "lineage-1-child-1");
    host.shutdown().await;
}

/// A worker that reports no scheme reports none, and a run the engine bound
/// to none starts with no seed, its SDK supplying its ids as before.
#[tokio::test]
async fn a_worker_reporting_no_scheme_runs_as_before() {
    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;

    let run = host.typed().next_activation().await.expect("an activation");
    assert!(engine.script().polled_step_ids[0].is_empty());
    let Some(resolution::What::Started(started)) = &run.resolutions[0].what else {
        panic!("the run does not start first: {:?}", run.resolutions);
    };
    assert_eq!(started.step_ids, StepIdScheme::Unspecified as i32);
    assert!(started.random_seed.is_empty());
    assert!(started.history_lineage.is_empty());
    host.shutdown().await;
}

// ── Step results sent ahead of the answer ───────────────────────────────────

/// An inline step's call, finished with `value`.
fn recorded(seq: u64, value: &str) -> Command {
    Command {
        seq,
        what: Some(command::What::RecordValue(RecordValue {
            outcome: Some(Outcome {
                result: Some(outcome::Result::Value(Payload {
                    data: value.as_bytes().to_vec(),
                    ..Default::default()
                })),
                end: End::Completed as i32,
                attempts: 1,
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn so_far(activation_id: &[u8], commands: Vec<Command>) -> RunActivationResult {
    RunActivationResult {
        activation_id: activation_id.to_vec(),
        outcome: Some(run_activation_result::Outcome::Commands(Commands {
            commands,
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// A fresh run under the kernel's scheme whose claim the engine renews, and
/// records step results on, when `takes_steps`.
async fn renewed_worker(engine: &Engine, takes_steps: bool) -> Host {
    let mut fresh = activation("act-1");
    fresh.journal.truncate(1);
    fresh.step_ids = StepIdScheme::Kernel as i32;
    fresh.history_lineage = "lineage-1".into();
    fresh.claim_term = Some(orcher_proto::prost_types::Duration {
        seconds: 30,
        nanos: 0,
    });
    fresh.checkpoint_commands_accepted = takes_steps;
    engine.script().renews_claims = true;
    engine.script().activations.push_back(fresh);
    let addr = engine.serve().await;
    Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_step_ids([orcher_sdk_core::StepIdScheme::Kernel]),
        Registrations::new(["checkout"], [] as [&str; 0], [] as [&str; 0]),
    )
    .await
    .unwrap()
}

/// The step results each checkpoint carried, by step, in order.
fn steps_sent(engine: &Engine) -> Vec<Vec<String>> {
    engine
        .script()
        .checkpoints
        .iter()
        .filter(|checkpoint| !checkpoint.commands.is_empty())
        .map(|checkpoint| {
            checkpoint
                .commands
                .iter()
                .map(|command| match &command.attributes {
                    Some(Attributes::RecordStepResult(step)) => step.step_name.clone(),
                    other => panic!("not a step result: {other:?}"),
                })
                .collect()
        })
        .collect()
}

/// Each inline step's result reaches the engine as soon as the language
/// hands over the calls so far, once, with the activation's claim renewal;
/// the answer still carries every one.
#[tokio::test]
async fn a_finished_step_reaches_the_engine_before_the_answer() {
    let engine = Engine::default();
    let host = renewed_worker(&engine, true).await;
    let run = host.typed().next_activation().await.expect("an activation");

    host.typed()
        .checkpoint_activation(so_far(&run.activation_id, vec![recorded(0, "1")]))
        .unwrap();
    eventually("the first step sent", || steps_sent(&engine).len() == 1).await;
    host.typed()
        .checkpoint_activation(so_far(
            &run.activation_id,
            vec![recorded(0, "1"), recorded(1, "2")],
        ))
        .unwrap();
    eventually("the second step sent", || steps_sent(&engine).len() == 2).await;
    let sent = steps_sent(&engine);
    assert_eq!(sent[0].len(), 1);
    assert_eq!(sent[1].len(), 1, "the first is not sent again: {sent:?}");
    assert_ne!(sent[0], sent[1]);

    host.typed()
        .complete_activation(so_far(
            &run.activation_id,
            vec![recorded(0, "1"), recorded(1, "2")],
        ))
        .await
        .unwrap();
    eventually("the completion", || {
        !engine.script().workflow_completions.is_empty()
    })
    .await;
    let completion = engine.script().workflow_completions[0].clone();
    let answered: Vec<String> = completion
        .commands
        .iter()
        .filter_map(|command| match &command.attributes {
            Some(Attributes::RecordStepResult(step)) => Some(step.step_name.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(answered, [sent[0][0].clone(), sent[1][0].clone()]);
    host.shutdown().await;
}

/// A step result is not sent ahead of an event the same calls send: a step
/// may send it inside itself, and a run that crashed with the result
/// recorded and the event not sent would skip the step on replay and never
/// send the event. The answer carries both.
#[tokio::test]
async fn no_step_is_sent_ahead_of_an_event_sent_with_it() {
    let engine = Engine::default();
    let host = renewed_worker(&engine, true).await;
    let run = host.typed().next_activation().await.expect("an activation");

    let send_event = Command {
        seq: 0,
        what: Some(command::What::SendEvent(
            orcher_proto::kernel::v1::SendEvent {
                workflow_id: "child-1".into(),
                name: "approve".into(),
                ..Default::default()
            },
        )),
        ..Default::default()
    };
    host.typed()
        .checkpoint_activation(so_far(
            &run.activation_id,
            vec![send_event.clone(), recorded(1, "sent")],
        ))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(steps_sent(&engine).is_empty());

    host.typed()
        .complete_activation(so_far(
            &run.activation_id,
            vec![send_event, recorded(1, "sent")],
        ))
        .await
        .unwrap();
    eventually("the completion", || {
        !engine.script().workflow_completions.is_empty()
    })
    .await;
    let kinds: Vec<_> = engine.script().workflow_completions[0]
        .commands
        .iter()
        .map(|command| command.command_type)
        .collect();
    assert_eq!(kinds.len(), 2, "{kinds:?}");
    host.shutdown().await;
}

/// An engine that does not record step results ahead of the answer is sent
/// none: the calls handed over are taken, and the answer carries them.
#[tokio::test]
async fn no_step_is_sent_ahead_to_an_engine_that_does_not_record_it() {
    let engine = Engine::default();
    let host = renewed_worker(&engine, false).await;
    let run = host.typed().next_activation().await.expect("an activation");

    host.typed()
        .checkpoint_activation(so_far(&run.activation_id, vec![recorded(0, "1")]))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(steps_sent(&engine).is_empty());
    assert!(host
        .typed()
        .checkpoint_activation(so_far(b"no-such-activation", vec![]))
        .is_err());
    host.shutdown().await;
}

/// Calls that do not yet replay the run's history send nothing ahead: a
/// recorded step the code has not reached may still turn out to disagree.
#[tokio::test]
async fn no_step_is_sent_ahead_while_history_is_still_replaying() {
    let engine = Engine::default();
    let mut replaying = activation("act-1");
    replaying.claim_term = Some(orcher_proto::prost_types::Duration {
        seconds: 30,
        nanos: 0,
    });
    replaying.checkpoint_commands_accepted = true;
    engine.script().renews_claims = true;
    engine.script().activations.push_back(replaying);
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.expect("an activation");

    // charge_0 is recorded, and the code has not reached it.
    let mut early = recorded(0, "1");
    early.step_id = "note_0".into();
    host.typed()
        .checkpoint_activation(so_far(&run.activation_id, vec![early]))
        .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(steps_sent(&engine).is_empty());

    // Past it: sent.
    let mut after = recorded(1, "1");
    after.step_id = "note_1".into();
    host.typed()
        .checkpoint_activation(so_far(
            &run.activation_id,
            vec![call(0, true, "charge_0", "charge"), after],
        ))
        .unwrap();
    eventually("the step sent", || steps_sent(&engine).len() == 1).await;
    assert_eq!(steps_sent(&engine), [["note_1"]]);
    host.shutdown().await;
}

// ── Verify activations (release checks) ─────────────────────────────────────

/// A verify activation: the recorded run, marked for a release check, naming
/// no claim.
fn verify_activation(token: &str) -> PollWorkflowExecutionResponse {
    PollWorkflowExecutionResponse {
        stream_entry_id: String::new(),
        verify_token: token.into(),
        ..activation("unused")
    }
}

/// A worker that runs verify activations asks for them on its polls, runs
/// each in verify mode, and answers it with a verdict: the code replays the
/// history, with the patches that took their old branch, or the first call
/// that disagrees. Nothing is completed, failed or released.
#[tokio::test]
async fn a_verify_activation_is_answered_with_a_verdict() {
    let engine = Engine::default();
    engine
        .script()
        .activations
        .extend([verify_activation("check-1"), verify_activation("check-2")]);
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_version_id("release-b")
            .with_verify_activations(),
        Registrations::new(["checkout"], [] as [&str; 0], [] as [&str; 0]),
    )
    .await
    .unwrap();

    // Replays: a patch asked before the recorded task keeps the old branch.
    let run = host.typed().next_activation().await.expect("an activation");
    assert_eq!(run.mode(), ActivationMode::Verify);
    assert_eq!(run.activation_id, b"check-1");
    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![
                    Command {
                        seq: 0,
                        what: Some(command::What::Patch(Patch {
                            patch_id: "fraud-check".into(),
                            taken: false,
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                    call(0, true, "charge_0", "charge"),
                    call(1, false, "", "ship"),
                ],
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    // Diverges: another task where history recorded `charge`.
    let run = host.typed().next_activation().await.expect("an activation");
    assert_eq!(run.activation_id, b"check-2");
    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![call(0, false, "charge_0", "validate")],
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();

    eventually("both verdicts", || engine.script().verdicts.len() == 2).await;
    let (polled_verify, mut verdicts, answered) = {
        let script = engine.script();
        (
            script.polled_verify.clone(),
            script.verdicts.clone(),
            script.workflow_completions.len()
                + script.workflow_failures.len()
                + script.releases.len(),
        )
    };
    assert!(polled_verify.iter().all(|asked| *asked));
    // Nothing is completed, failed or released.
    assert_eq!(answered, 0);
    verdicts.sort_by(|a, b| a.verify_token.cmp(&b.verify_token));
    assert_eq!(verdicts[0].verify_token, "check-1");
    assert_eq!(verdicts[0].execution_id, "run-1");
    assert_eq!(
        verdicts[0].verdict.as_ref().unwrap().outcome,
        Some(replay_verdict::Outcome::Replays(ReplayClean {
            old_branch_patches: vec!["fraud-check".into()],
            ..Default::default()
        }))
    );
    let Some(replay_verdict::Outcome::Diverged(diverged)) =
        &verdicts[1].verdict.as_ref().unwrap().outcome
    else {
        panic!("{:?}", verdicts[1]);
    };
    assert_eq!(diverged.step_id, "charge_0");
    assert_eq!(diverged.kind, "task type");
    assert_eq!(diverged.expected, r#"task "charge_0" of type "charge""#);
    assert_eq!(diverged.actual, r#"task "charge_0" of type "validate""#);
    host.shutdown().await;
}

/// A worker that declares no release, or whose SDK does not run verify
/// activations, asks for none.
#[tokio::test]
async fn a_worker_without_a_release_asks_for_no_verify_activations() {
    let engine = Engine::default();
    let addr = engine.serve().await;
    let host = Host::start(
        HostConfig::new(format!("http://{addr}"), "orders")
            .with_shutdown_grace(Duration::from_millis(300))
            .with_verify_activations(),
        Registrations::new(["checkout"], [] as [&str; 0], [] as [&str; 0]),
    )
    .await
    .unwrap();
    eventually("a poll", || !engine.script().polled_verify.is_empty()).await;
    assert!(engine.script().polled_verify.iter().all(|asked| !asked));
    host.shutdown().await;
}

/// A journal too large for one message comes in parts: the worker says it
/// reads them, reads the rest page by page after the entries it has, and
/// the language gets the activation resolved from the whole journal.
#[tokio::test]
async fn a_journal_sent_in_parts_reaches_the_language_whole() {
    let engine = Engine::default();
    let mut whole = activation("act-1");
    let rest: Vec<_> = whole.journal.drain(1..).collect();
    whole.journal_end_entry_id = 3;
    {
        let mut script = engine.script();
        script.activations.push_back(whole);
        for (i, entry) in rest.into_iter().enumerate() {
            script.journal_pages.push_back(Ok(
                orcher_proto::orcher::v1::ReadActivationJournalResponse {
                    entries: vec![entry],
                    complete: i == 1,
                    ..Default::default()
                },
            ));
        }
    }
    let host = workflow_worker(&engine).await;

    let run = host.typed().next_activation().await.expect("an activation");
    assert_eq!(run.activation_id, b"act-1");
    let kinds: Vec<&str> = run
        .resolutions
        .iter()
        .map(|r| match r.what.as_ref().unwrap() {
            resolution::What::Started(_) => "started",
            resolution::What::Step(_) => "step",
            _ => "other",
        })
        .collect();
    assert_eq!(kinds, ["started", "step"]);
    let (asked, reads) = {
        let script = engine.script();
        let reads: Vec<_> = script
            .journal_reads
            .iter()
            .map(|read| (read.stream_entry_id.clone(), read.after_entry_id))
            .collect();
        (
            script.polled_journal_parts.iter().all(|&parts| parts),
            reads,
        )
    };
    assert!(asked);
    assert_eq!(reads, [("act-1".to_string(), 1), ("act-1".to_string(), 2)]);
    host.shutdown().await;
}

/// Parts that do not join on exactly leave the activation unrun: it is
/// handed back for the engine to offer again.
#[tokio::test]
async fn a_journal_whose_parts_do_not_join_is_handed_back() {
    let engine = Engine::default();
    let mut whole = activation("act-1");
    let mut rest: Vec<_> = whole.journal.drain(1..).collect();
    whole.journal_end_entry_id = 3;
    {
        let mut script = engine.script();
        script.activations.push_back(whole);
        // Entry 2 is missing.
        script.journal_pages.push_back(Ok(
            orcher_proto::orcher::v1::ReadActivationJournalResponse {
                entries: vec![rest.pop().unwrap()],
                complete: true,
                ..Default::default()
            },
        ));
    }
    let host = workflow_worker(&engine).await;

    eventually("the activation handed back", || {
        !engine.script().releases.is_empty()
    })
    .await;
    let release = engine.script().releases[0].clone();
    assert_eq!(release.execution_id, "run-1");
    assert!(!release.history_missing);
    host.shutdown().await;
}

/// The messages of the events at info and above that a worker logged.
#[derive(Clone, Default)]
struct InfoLines(std::sync::Arc<std::sync::Mutex<Vec<String>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for InfoLines {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Message(String);
        impl tracing::field::Visit for Message {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        if *event.metadata().level() <= tracing::Level::INFO {
            let mut message = Message(String::new());
            event.record(&mut message);
            self.0.lock().unwrap().push(message.0);
        }
    }
}

impl InfoLines {
    fn taken(&self) -> Vec<String> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }
}

/// A worker says it started in one line at info, and an activation run and
/// answered adds none: what each poller and activation does is at debug.
#[tokio::test]
async fn a_worker_logs_one_start_line_and_nothing_per_activation_at_info() {
    use tracing_subscriber::layer::SubscriberExt;
    let lines = InfoLines::default();
    let _logging =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(lines.clone()));

    let engine = Engine::default();
    engine.script().activations.push_back(activation("act-1"));
    let host = workflow_worker(&engine).await;
    let run = host.typed().next_activation().await.unwrap();
    // Registering, pollers starting and connecting, and the activation's
    // replay log nothing at info.
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(lines.taken(), ["Worker host started"]);

    host.typed()
        .complete_activation(RunActivationResult {
            activation_id: run.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![call(0, true, "charge_0", "charge")],
                ..Default::default()
            })),
            ..Default::default()
        })
        .await
        .unwrap();
    eventually("the completion", || {
        !engine.script().workflow_completions.is_empty()
    })
    .await;
    assert_eq!(lines.taken(), Vec::<String>::new());
    host.shutdown().await;
}
