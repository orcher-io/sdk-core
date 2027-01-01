//! The worker session's messages (`WorkerSession.Open`): what the worker
//! sends on the stream as `orcher.v1` messages, and what the engine sends
//! as what the session hands on.
//!
//! The work pushed (activations and tasks) is handed on as the messages a
//! poll answers with, since the pollers take it as they take a poll's
//! answer.

use std::time::Duration;

use futures::StreamExt;
use orcher_proto::orcher::v1 as proto;
use proto::{engine_message, session_reply, worker_message};
use tokio::sync::mpsc;

use crate::error::Error;
use crate::worker::drivers::registration::WorkerRegistrationConfig;
use crate::worker::metrics::WorkerMetricsSnapshot;
use crate::worker::session::Connect;

/// A workflow activation pushed: as a workflow poll answers.
pub(crate) type Activation = proto::PollWorkflowExecutionResponse;
/// A task pushed: as a task poll answers.
pub(crate) type Task = proto::PollTaskExecutionResponse;
/// An actor operation pushed: as an actor poll carries each.
pub(crate) type Operation = proto::ActorOperation;
/// The poll the workflow driver would make: what it says of itself.
pub(crate) type WorkflowPoll = proto::PollWorkflowExecutionRequest;
/// The poll the task driver would make.
pub(crate) type TaskPoll = proto::PollTaskExecutionRequest;
/// The session's first message.
pub(crate) type Hello = proto::SessionHello;

/// The session protocol version this worker speaks.
const SESSION_VERSION: u32 = 1;

/// How long the engine has to accept the hello.
const ACCEPT_TIMEOUT: Duration = Duration::from_secs(30);

/// The kinds of work a session is granted credit for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    Activation,
    Task,
    ActorOperation,
}

/// What the worker sends on an open stream.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Outbound {
    /// Credit for `kind` on `task_queue`: `withdraw` taken back first, then
    /// `grant` added. The restriction replaces the one before.
    Credit {
        kind: Kind,
        task_queue: String,
        grant: u32,
        withdraw: u32,
        held_runs_only: bool,
        or_journal_up_to: u32,
    },
    /// The runs the worker holds live now, replacing the ones before.
    Held {
        runs: Vec<String>,
    },
    /// The work the worker holds now, on a stream that carries on from one
    /// that ended. Tasks by token: running, or with a result sent and not yet
    /// answered. Runs by execution id: whose current activation it has and
    /// has not yet seen answered. Work started under this worker before and
    /// not listed was lost on the way, and the engine offers it again at
    /// once. `None` says nothing about that kind.
    Holding {
        tasks: Option<Vec<Vec<u8>>>,
        activations: Option<Vec<String>>,
    },
    Ping {
        nonce: u64,
    },
    Load(WorkerMetricsSnapshot),
    /// The worker is shutting down.
    Drain {
        reason: String,
    },
    /// Hands back a task pushed and not run, without spending its attempt.
    ReleaseTask {
        task_token: Vec<u8>,
        reason: String,
    },
    /// Hands back an actor operation pushed and not run.
    ReleaseActorOperation {
        operation_id: String,
        execution_id: String,
        reason: String,
    },
    /// A message the engine answers with a reply carrying `request_id`.
    Request {
        request_id: u64,
        message: Box<worker_message::Message>,
    },
}

/// A report the session carries in place of the unary call of the same
/// name, and the answer that call would give.
pub(crate) trait OnSession {
    /// What the call answers.
    type Answer: Default;
    /// The message's name, for remembering which ones the engine does not
    /// serve.
    const NAME: &'static str;
    /// The report, as the session's message.
    fn message(self) -> worker_message::Message;
    /// The call's answer, from the reply's; `None` when the reply answers
    /// something else.
    fn answer(answer: session_reply::Answer) -> Option<Self::Answer>;
}

/// What a report leaves to the session to fill in: an actor's service id,
/// which on a session is the session's own and is refused if it is
/// anything else.
trait FilledIn {
    fn fill_in(&mut self) {}
}

impl FilledIn for proto::CompleteActorOperationRequest {
    fn fill_in(&mut self) {
        self.service_id.clear();
    }
}

impl FilledIn for proto::AppendRunStreamRequest {
    fn fill_in(&mut self) {
        if let Some(actor) = &mut self.actor {
            actor.service_id.clear();
        }
    }
}

macro_rules! nothing_filled_in {
    ($($request:ident,)*) => {$(impl FilledIn for proto::$request {})*};
}

nothing_filled_in! {
    CompleteWorkflowExecutionRequest,
    FailWorkflowExecutionRequest,
    ReleaseWorkflowExecutionRequest,
    CheckpointWorkflowExecutionRequest,
    ReadActivationJournalRequest,
    RecordReplayVerdictRequest,
    CompleteTaskExecutionRequest,
    FailTaskExecutionRequest,
    CancelTaskExecutionRequest,
    RecordTaskHeartbeatsRequest,
    GetStateRequest,
    SetStateRequest,
    DeleteStateRequest,
    ListStateKeysRequest,
}

macro_rules! on_session {
    ($($request:ident => $answer:ident as $variant:ident,)*) => {$(
        impl OnSession for proto::$request {
            type Answer = proto::$answer;
            const NAME: &'static str = stringify!($variant);
            fn message(mut self) -> worker_message::Message {
                self.fill_in();
                worker_message::Message::$variant(self)
            }
            fn answer(answer: session_reply::Answer) -> Option<Self::Answer> {
                match answer {
                    session_reply::Answer::$variant(answer) => Some(answer),
                    _ => None,
                }
            }
        }
    )*};
}

on_session! {
    CompleteWorkflowExecutionRequest => CompleteWorkflowExecutionResponse as CompleteWorkflow,
    FailWorkflowExecutionRequest => FailWorkflowExecutionResponse as FailWorkflow,
    ReleaseWorkflowExecutionRequest => ReleaseWorkflowExecutionResponse as ReleaseWorkflow,
    CheckpointWorkflowExecutionRequest => CheckpointWorkflowExecutionResponse as CheckpointWorkflows,
    RecordReplayVerdictRequest => RecordReplayVerdictResponse as ReplayVerdict,
    ReadActivationJournalRequest => ReadActivationJournalResponse as ReadJournal,
    CompleteTaskExecutionRequest => CompleteTaskExecutionResponse as CompleteTask,
    FailTaskExecutionRequest => FailTaskExecutionResponse as FailTask,
    CancelTaskExecutionRequest => CancelTaskExecutionResponse as CancelTask,
    RecordTaskHeartbeatsRequest => RecordTaskHeartbeatsResponse as TaskHeartbeats,
    AppendRunStreamRequest => AppendRunStreamResponse as AppendStream,
    CompleteActorOperationRequest => CompleteActorOperationResponse as CompleteActorOperation,
    GetStateRequest => GetStateResponse as GetState,
    SetStateRequest => SetStateResponse as SetState,
    DeleteStateRequest => DeleteStateResponse as DeleteState,
    ListStateKeysRequest => ListStateKeysResponse as ListStateKeys,
}

impl Outbound {
    fn encode(self) -> proto::WorkerMessage {
        use worker_message::Message;
        let message = match self {
            Outbound::Credit {
                kind,
                task_queue,
                grant,
                withdraw,
                held_runs_only,
                or_journal_up_to,
            } => Message::Credits(proto::GrantCredits {
                credits: vec![proto::Credit {
                    kind: match kind {
                        Kind::Activation => proto::WorkKind::WorkflowActivation,
                        Kind::Task => proto::WorkKind::Task,
                        Kind::ActorOperation => proto::WorkKind::ActorOperation,
                    } as i32,
                    task_queue,
                    grant,
                    withdraw,
                    held_runs_only,
                    or_journal_up_to,
                    ..Default::default()
                }],
                ..Default::default()
            }),
            Outbound::Held { runs } => Message::Held(proto::HeldWork {
                runs_held: runs,
                replace: true,
                ..Default::default()
            }),
            Outbound::Holding { tasks, activations } => Message::Held(proto::HeldWork {
                tasks_held: tasks.map(|task_tokens| proto::HeldTasks {
                    task_tokens,
                    ..Default::default()
                }),
                activations_held: activations.map(|execution_ids| proto::HeldActivations {
                    execution_ids,
                    ..Default::default()
                }),
                // Says nothing about runs: they are told on their own.
                replace: false,
                ..Default::default()
            }),
            Outbound::Ping { nonce } => Message::Ping(proto::Ping {
                nonce,
                ..Default::default()
            }),
            Outbound::Load(load) => Message::Load(proto::WorkerLoadMetrics {
                workflows_in_progress: u32::try_from(load.workflows_in_progress)
                    .unwrap_or(u32::MAX),
                workflows_completed: load.workflows_completed,
                workflows_failed: load.workflows_failed,
                tasks_in_progress: u32::try_from(load.tasks_in_progress).unwrap_or(u32::MAX),
                tasks_completed: load.tasks_completed,
                tasks_failed: load.tasks_failed,
                ..Default::default()
            }),
            Outbound::Drain { reason } => Message::Drain(proto::Drain {
                reason,
                ..Default::default()
            }),
            Outbound::ReleaseActorOperation {
                operation_id,
                execution_id,
                reason,
            } => Message::ReleaseActorOperation(proto::ReleaseActorOperation {
                operation_id,
                execution_id,
                reason,
                ..Default::default()
            }),
            Outbound::ReleaseTask { task_token, reason } => {
                Message::ReleaseTask(proto::ReleaseTask {
                    task_token,
                    reason,
                    ..Default::default()
                })
            }
            Outbound::Request {
                request_id,
                message,
            } => {
                return proto::WorkerMessage {
                    request_id,
                    message: Some(*message),
                    ..Default::default()
                };
            }
        };
        proto::WorkerMessage {
            request_id: 0,
            message: Some(message),
            ..Default::default()
        }
    }
}

/// What the engine sends on an open stream, as far as the session acts on
/// it.
#[derive(Debug)]
pub(crate) enum Inbound {
    Activation(Box<Activation>),
    Task(Box<Task>),
    /// An actor operation, against the session's actor credit.
    ActorOperation(Box<Operation>),
    /// The engine is shutting down or moving the session.
    Drain,
    /// The answer to a message that asked for one.
    Reply(Reply),
    /// Cancellation of a running task was requested, by its token.
    CancelTask(Vec<u8>),
    /// Cancellation of an actor operation was requested, by its id.
    CancelActorOperation(String),
    /// The engine no longer routes these runs (by execution id) or actor
    /// instances to this worker.
    Evict {
        runs: Vec<String>,
        instances: usize,
    },
    /// Anything the session does not act on: wake-ups (the worker grants
    /// credit whenever it has room) and pongs.
    Other,
}

impl Inbound {
    fn decode(message: proto::EngineMessage) -> Self {
        use engine_message::Message;
        match message.message {
            Some(Message::Activation(activation)) => Inbound::Activation(Box::new(activation)),
            Some(Message::Task(task)) => Inbound::Task(Box::new(task)),
            Some(Message::ActorOperation(operation)) => {
                Inbound::ActorOperation(Box::new(operation))
            }
            Some(Message::Drain(_)) => Inbound::Drain,
            Some(Message::Reply(reply)) => Inbound::Reply(Reply(Box::new(reply))),
            Some(Message::Cancel(cancel)) => match cancel.target {
                Some(proto::cancel_requested::Target::TaskToken(token)) => {
                    Inbound::CancelTask(token)
                }
                Some(proto::cancel_requested::Target::ActorOperationId(id)) => {
                    Inbound::CancelActorOperation(id)
                }
                None => Inbound::Other,
            },
            Some(Message::Evict(evict)) => Inbound::Evict {
                runs: evict.runs,
                instances: evict.instances.len(),
            },
            _ => Inbound::Other,
        }
    }
}

/// The engine's answer to a message that asked for one.
#[derive(Debug)]
pub(crate) struct Reply(Box<proto::SessionReply>);

impl Reply {
    /// The id of the message it answers.
    pub(crate) fn request_id(&self) -> u64 {
        self.0.request_id
    }

    /// The answer, as the unary call would give it, or the status that
    /// call would have failed with.
    pub(crate) fn answer<R: OnSession>(self) -> Result<R::Answer, tonic::Status> {
        let reply = *self.0;
        match reply.error {
            Some(error) => Err(tonic::Status::new(
                tonic::Code::from(i32::try_from(error.code).unwrap_or(i32::MAX)),
                error.message,
            )),
            None => Ok(reply.answer.and_then(R::answer).unwrap_or_default()),
        }
    }

    #[cfg(test)]
    pub(crate) fn of(request_id: u64, refused: Option<(tonic::Code, &str)>) -> Self {
        Self(Box::new(proto::SessionReply {
            request_id,
            error: refused.map(|(code, message)| proto::SessionError {
                code: code as u32,
                message: message.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        }))
    }
}

/// What the worker says of itself: what it would register as on the
/// polling transport, as the session's hello.
pub(crate) fn base_hello(
    registration: &WorkerRegistrationConfig,
    worker_instance_id: &str,
) -> Hello {
    Hello {
        namespace: registration.namespace.clone(),
        identity: registration.identity.clone(),
        worker_instance_id: worker_instance_id.to_string(),
        version_id: registration.version_id.clone().unwrap_or_default(),
        capabilities: Some(proto::WorkerCapabilities {
            workflow_types: registration.workflow_types.clone(),
            task_types: registration.task_types.clone(),
            max_concurrent_workflows: registration.max_concurrent_workflows,
            max_concurrent_tasks: registration.max_concurrent_tasks,
            protocol_version: registration.protocol_version,
            ..Default::default()
        }),
        metadata: registration.metadata.clone(),
        ..Default::default()
    }
}

/// `base`, with what the drivers' polls would say of what they do with
/// their work.
pub(crate) fn hello(
    mut base: Hello,
    workflows: Option<&WorkflowPoll>,
    tasks: Option<&TaskPoll>,
) -> Hello {
    base.session_version = SESSION_VERSION;
    if let Some(poll) = workflows {
        base.supported_step_ids = poll.supported_step_ids.clone();
        base.history_cached = poll.history_cached;
        base.verify_activations = poll.verify_activations;
        base.renews_claims = poll.renews_claims;
        base.candidate_activations = poll.candidate_activations;
        base.reads_journal_parts = poll.reads_journal_parts;
    }
    if let Some(poll) = tasks {
        base.task_capabilities = poll.task_capabilities;
    }
    base
}

/// The task queue a driver's poll names.
pub(crate) fn workflow_queue(poll: &WorkflowPoll) -> &str {
    &poll.task_queue
}

/// The hand-back of an actor operation pushed and not run.
pub(crate) fn release_actor_operation(operation: &Operation, reason: &str) -> Outbound {
    Outbound::ReleaseActorOperation {
        operation_id: operation.operation_id.clone(),
        execution_id: operation.execution_id.clone(),
        reason: reason.to_string(),
    }
}

/// `hello`, registering the actor `handlers` too: on the session they are
/// registered by the hello, not by `RegisterHandlers`.
pub(crate) fn with_actor_handlers(
    mut hello: Hello,
    handlers: &[crate::worker::host::ActorHandler],
) -> Hello {
    hello.actor_handlers = handlers
        .iter()
        .map(|handler| proto::ActorHandler {
            actor_name: handler.actor_name.clone(),
            operation: handler.operation.clone(),
            mode: if handler.shared {
                proto::OperationMode::Shared
            } else {
                proto::OperationMode::Exclusive
            } as i32,
            ..Default::default()
        })
        .collect();
    hello
}

/// The hand-back of a task pushed and not run.
pub(crate) fn release_task(task: &Task, reason: &str) -> Outbound {
    Outbound::ReleaseTask {
        task_token: task.task_token.clone(),
        reason: reason.to_string(),
    }
}

/// The task queue a driver's poll names.
pub(crate) fn task_queue(poll: &TaskPoll) -> &str {
    &poll.task_queue
}

/// An open stream, with the engine's answer to its hello.
pub(crate) struct Opened {
    pub(crate) out: mpsc::UnboundedSender<Outbound>,
    pub(crate) inbound: Incoming,
    pub(crate) session_id: String,
    /// Whether the hello resumed an earlier session, whose claims this one
    /// now holds.
    pub(crate) resumed: bool,
    /// How often the engine wants to hear from an idle worker, if it says.
    pub(crate) keepalive: Option<Duration>,
}

/// What arrives on an open stream.
pub(crate) struct Incoming(tonic::Streaming<proto::EngineMessage>);

impl Incoming {
    /// The next message; `None` once the engine ends the stream.
    pub(crate) async fn next(&mut self) -> Result<Option<Inbound>, Error> {
        self.0
            .message()
            .await
            .map(|message| message.map(Inbound::decode))
            .map_err(crate::wire::status::error)
    }
}

/// Why a session did not open.
#[derive(Debug)]
pub(crate) enum Refused {
    /// The engine does not serve sessions.
    Unimplemented,
    /// The engine refused the hello itself, such as for actor handlers that
    /// give an operation another mode than a live service does: trying again
    /// mends nothing until the handlers or the other service change.
    Rejected(Error),
    /// Anything else: worth trying again.
    Failed(Error),
}

/// Open a session, and wait for the engine to accept `hello`.
pub(crate) async fn open(connect: &Connect, hello: &Hello) -> Result<Opened, Refused> {
    let channel = crate::transport::channel::connect_channel(
        &connect.server_url,
        connect.tls.as_ref(),
        connect.connect_timeout,
        &connect.wire,
    )
    .await
    .map_err(Refused::Failed)?;
    let mut client = crate::transport::limits::sized!(
        proto::worker_session_client::WorkerSessionClient::new(channel),
        connect.max_message_bytes
    );
    let (out, outbound) = mpsc::unbounded_channel::<Outbound>();
    let first = proto::WorkerMessage {
        request_id: 0,
        message: Some(worker_message::Message::Hello(hello.clone())),
        ..Default::default()
    };
    let outbound = futures::stream::once(async move { first }).chain(futures::stream::unfold(
        outbound,
        |mut outbound| async move {
            outbound
                .recv()
                .await
                .map(|message| (message.encode(), outbound))
        },
    ));
    let mut request = crate::transport::credentialed_request(
        outbound,
        connect.api_key.as_deref(),
        connect.organization_id.as_deref(),
    );
    crate::transport::limits::state_receive_limit(&mut request, connect.max_message_bytes);
    let refused = |status: tonic::Status| {
        if status.code() == tonic::Code::Unimplemented {
            Refused::Unimplemented
        } else if status.code() == tonic::Code::FailedPrecondition {
            Refused::Rejected(Error::Configuration(format!(
                "the engine refused the worker session: {}",
                status.message()
            )))
        } else {
            Refused::Failed(crate::wire::status::error(status))
        }
    };
    let mut inbound = tokio::time::timeout(ACCEPT_TIMEOUT, client.open(request))
        .await
        .map_err(|_| Refused::Failed(Error::timeout("open the worker session")))?
        .map_err(refused)?
        .into_inner();
    let first = tokio::time::timeout(ACCEPT_TIMEOUT, inbound.message())
        .await
        .map_err(|_| Refused::Failed(Error::timeout("the worker session's hello")))?
        .map_err(refused)?;
    match first.and_then(|message| message.message) {
        Some(engine_message::Message::Accepted(accepted)) => Ok({
            crate::wire::registration_warnings::log(&accepted.actor_warnings);
            Opened {
                out,
                inbound: Incoming(inbound),
                session_id: accepted.session_id,
                resumed: accepted.resumed,
                keepalive: accepted
                    .keepalive_interval
                    .and_then(|interval| Duration::try_from(interval).ok())
                    .filter(|interval| !interval.is_zero()),
            }
        }),
        other => Err(Refused::Failed(Error::Internal(format!(
            "the engine answered the worker session's hello with {other:?}"
        )))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_credit_is_sent_as_one_grant() {
        let message = Outbound::Credit {
            kind: Kind::Activation,
            task_queue: "q".to_string(),
            grant: 3,
            withdraw: 1,
            held_runs_only: true,
            or_journal_up_to: 7,
        }
        .encode();
        let Some(worker_message::Message::Credits(credits)) = message.message else {
            panic!("not a credit message");
        };
        let credit = &credits.credits[0];
        assert_eq!(credit.kind, proto::WorkKind::WorkflowActivation as i32);
        assert_eq!((credit.grant, credit.withdraw), (3, 1));
        assert!(credit.held_runs_only);
        assert_eq!(credit.or_journal_up_to, 7);
    }

    #[test]
    fn held_runs_replace_the_ones_before() {
        let message = Outbound::Held {
            runs: vec!["run-1".to_string()],
        }
        .encode();
        let Some(worker_message::Message::Held(held)) = message.message else {
            panic!("not a held message");
        };
        assert!(held.replace);
        assert_eq!(held.runs_held, ["run-1"]);
        assert!(held.tasks_held.is_none(), "says nothing about tasks");
    }

    #[test]
    fn held_work_leaves_the_runs_as_they_are() {
        let message = Outbound::Holding {
            tasks: Some(vec![b"task-1".to_vec()]),
            activations: Some(vec!["run-1".to_string()]),
        }
        .encode();
        let Some(worker_message::Message::Held(held)) = message.message else {
            panic!("not a held message");
        };
        assert!(!held.replace);
        assert!(held.runs_held.is_empty());
        assert_eq!(
            held.tasks_held.expect("tasks told").task_tokens,
            [b"task-1".to_vec()]
        );
        assert_eq!(
            held.activations_held
                .expect("activations told")
                .execution_ids,
            ["run-1"]
        );
    }

    #[test]
    fn held_work_of_one_kind_says_nothing_of_the_other() {
        let message = Outbound::Holding {
            tasks: None,
            activations: Some(Vec::new()),
        }
        .encode();
        let Some(worker_message::Message::Held(held)) = message.message else {
            panic!("not a held message");
        };
        assert!(held.tasks_held.is_none());
        assert!(held
            .activations_held
            .expect("told: none")
            .execution_ids
            .is_empty());
    }
}
