//! A gRPC server standing in for the engine: it registers workers, hands out
//! scripted tasks, and records what the worker reports.

#![allow(dead_code)]

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orcher_proto::orcher::v1::actor_service_server::{ActorService, ActorServiceServer};
use orcher_proto::orcher::v1::execution_service_server::{
    ExecutionService, ExecutionServiceServer,
};
use orcher_proto::orcher::v1::worker_service_server::{WorkerService, WorkerServiceServer};
use orcher_proto::orcher::v1::*;
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

pub mod typed;

#[derive(Default)]
pub struct Script {
    /// Runs CheckRuns answers are no longer open; `None`: CheckRuns is
    /// unimplemented, as on engines before it.
    pub closed_runs: Option<std::collections::HashSet<String>>,
    /// Each CheckRuns question: its namespace and execution ids.
    pub run_checks: Vec<(String, Vec<String>)>,
    /// Tasks to hand out, one per poll of the worker's own queue.
    pub tasks: VecDeque<PollTaskExecutionResponse>,
    /// Tasks to hand out, one per poll of a session queue.
    pub session_tasks: VecDeque<PollTaskExecutionResponse>,
    /// The queue each task poll named.
    pub polled_queues: Vec<String>,
    /// Workflow activations to hand out, one per poll.
    pub activations: VecDeque<PollWorkflowExecutionResponse>,
    /// The step-id schemes each workflow poll reported.
    pub polled_step_ids: Vec<Vec<i32>>,
    pub workflow_completions: Vec<CompleteWorkflowExecutionRequest>,
    pub workflow_failures: Vec<FailWorkflowExecutionRequest>,
    pub releases: Vec<ReleaseWorkflowExecutionRequest>,
    /// The verdicts verify activations were answered with.
    pub verdicts: Vec<RecordReplayVerdictRequest>,
    /// Whether each workflow poll asked for verify activations.
    pub polled_verify: Vec<bool>,
    /// Whether each workflow poll said it reads journals in parts.
    pub polled_journal_parts: Vec<bool>,
    /// The pages of an activation's journal to answer reads with, in order.
    pub journal_pages: VecDeque<
        std::result::Result<orcher_proto::orcher::v1::ReadActivationJournalResponse, tonic::Code>,
    >,
    /// Every read of an activation's journal.
    pub journal_reads: Vec<orcher_proto::orcher::v1::ReadActivationJournalRequest>,
    /// Whether heartbeats are answered with a cancellation request.
    pub cancel_requested: bool,
    pub completed: Vec<CompleteTaskExecutionRequest>,
    /// Task completions to refuse, one per completion, with these codes.
    pub refuse_completions: VecDeque<tonic::Code>,
    pub failed: Vec<FailTaskExecutionRequest>,
    pub heartbeats: Vec<RecordTaskHeartbeatRequest>,
    pub registrations: Vec<RegisterWorkerRequest>,
    /// Actor operations handed out by the next actor poll.
    pub actor_operations: Vec<ActorOperation>,
    pub actor_completions: Vec<CompleteActorOperationRequest>,
    pub handler_registrations: Vec<RegisterHandlersRequest>,
    /// Ask the next actor heartbeat for the handlers again.
    pub re_register: bool,
    /// The registration each actor heartbeat named.
    pub actor_heartbeats: Vec<String>,
    /// Refuse this many actor heartbeats, as unavailable, before taking any.
    pub refuse_actor_heartbeats: usize,
    /// When each actor heartbeat arrived, refused ones included.
    pub actor_heartbeats_at: Vec<std::time::Instant>,
    /// End actor registrations; otherwise the engine does not know the call.
    pub ends_actor_registrations: bool,
    /// The actor registrations ended.
    pub handler_deregistrations: Vec<DeregisterHandlersRequest>,
    /// The registration each actor poll named.
    pub actor_poll_registrations: Vec<String>,
    /// When it ends actor registrations: actor polls wait, until the
    /// registration ends, for work, and the poll open then brings these, as
    /// if claimed just as the registration ended.
    pub operations_at_deregistration: Vec<ActorOperation>,
    /// Wakes the actor polls waiting when a registration ends.
    pub actor_registration_ended: Arc<tokio::sync::Notify>,
    /// Actor state, by actor, key and state key: value and version.
    pub actor_state: HashMap<(String, String, String), (Vec<u8>, u64)>,
    /// The operation each state write and deletion named, in order.
    pub state_write_operations: Vec<String>,
    /// The credentials each actor service call carried: the method, its
    /// authorization header and organization.
    pub actor_credentials: Vec<(&'static str, String, String)>,
    /// The namespace each actor service call named, with its method.
    pub actor_namespaces: Vec<(&'static str, String)>,
    pub deregistrations: Vec<DeregisterWorkerRequest>,
    /// The worker heartbeats that arrived, with the load each reported.
    pub worker_heartbeats: Vec<WorkerHeartbeatRequest>,
    /// Renew activation claims, every checkpoint accepted; otherwise the
    /// engine does not know the call.
    pub renews_claims: bool,
    /// The checkpoints that arrived, when it renews claims.
    pub checkpoints: Vec<ActivationCheckpoint>,
    /// Every stream append that arrived, refused or not.
    pub append_calls: Vec<orcher_proto::orcher::v1::AppendRunStreamRequest>,
    /// Appends to refuse, one per call, with these codes.
    pub refuse_appends: VecDeque<tonic::Code>,
    /// The chunks stored, by stream: each one's number and content.
    pub streams: HashMap<String, Vec<(u64, Vec<u8>)>>,
    /// Serve worker sessions; otherwise the engine does not know them.
    pub serves_sessions: bool,
    /// Refuse actor handlers, on a registration and on a session's hello,
    /// as FAILED_PRECONDITION with this message.
    pub refuses_actor_modes: Option<String>,
    /// Refuse every hello as FAILED_PRECONDITION with this message and no
    /// mark, as for a session version the engine does not speak.
    pub refuses_hellos_unmarked: Option<String>,
    /// Accept actor handlers with these warnings, on a registration and on
    /// a session's hello.
    pub actor_warnings: Vec<orcher_proto::orcher::v1::RegistrationWarning>,
    /// Refuse to open sessions as UNAVAILABLE, as an engine that is down
    /// behind its balancer does, while it is set.
    pub sessions_down: bool,
    /// The hello each session opened with.
    pub hellos: Vec<SessionHello>,
    /// Every credit message sessions sent, in order.
    pub session_credits: Vec<Credit>,
    /// Tasks to push on a session, against its task credit.
    pub pushed_tasks: VecDeque<PollTaskExecutionResponse>,
    /// Activations to push on a session, against its workflow credit.
    pub pushed_activations: VecDeque<PollWorkflowExecutionResponse>,
    /// The sessions that drained, by the reason they gave.
    pub session_drains: Vec<String>,
    /// The reports that arrived on a session, by message name, in order.
    pub session_reports: Vec<&'static str>,
    /// Reports a session answers UNIMPLEMENTED, by message name.
    pub session_unserved: Vec<&'static str>,
    /// Tasks to cancel on a session, by token, once one is open.
    pub session_cancels: VecDeque<Vec<u8>>,
    /// Runs to evict on a session, once one is open.
    pub session_evictions: Vec<String>,
    /// Ask the open session to move this many times, one after the other.
    pub session_moves: u32,
    /// Resume a session a hello names; otherwise every one is new.
    pub resumes_sessions: bool,
    /// The tasks handed back on sessions, by token.
    pub released_tasks: Vec<Vec<u8>>,
    /// Each list of the tasks a session said it holds, by token.
    pub held_tasks: Vec<Vec<Vec<u8>>>,
    /// Each list of the runs whose activation a session said it holds.
    pub held_activations: Vec<Vec<String>>,
    /// Actor operations to push on a session, against its actor credit.
    pub pushed_operations: VecDeque<ActorOperation>,
    /// The actor operations handed back on sessions, by id.
    pub released_operations: Vec<String>,
}

#[derive(Clone, Default)]
pub struct Engine {
    pub script: Arc<Mutex<Script>>,
}

impl Engine {
    pub fn script(&self) -> std::sync::MutexGuard<'_, Script> {
        self.script.lock().unwrap()
    }

    /// Serves this engine on a free local port; returns its address.
    pub async fn serve(&self) -> SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let engine = self.clone();
        tokio::spawn(async move {
            Server::builder()
                .add_service(WorkerServiceServer::new(engine.clone()))
                .add_service(ActorServiceServer::new(engine.clone()))
                .add_service(ExecutionServiceServer::new(engine.clone()))
                .add_service(
                    orcher_proto::orcher::v1::worker_session_server::WorkerSessionServer::new(
                        engine,
                    ),
                )
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .unwrap();
        });
        addr
    }
}

/// A task the engine hands out.
pub fn task(task_id: &str, token: &str) -> PollTaskExecutionResponse {
    PollTaskExecutionResponse {
        workflow_id: "order-7".into(),
        execution_id: "run-1".into(),
        task_id: task_id.into(),
        task_type: "charge".into(),
        task_queue: "orders".into(),
        task_token: token.as_bytes().to_vec(),
        input: br#"{"amount":7}"#.to_vec(),
        attempt: 2,
        start_to_close_timeout: Some(orcher_proto::prost_types::Duration {
            seconds: 30,
            nanos: 0,
        }),
        ..Default::default()
    }
}

#[tonic::async_trait]
impl WorkerService for Engine {
    async fn register_worker(
        &self,
        request: Request<RegisterWorkerRequest>,
    ) -> Result<Response<RegisterWorkerResponse>, Status> {
        self.script().registrations.push(request.into_inner());
        Ok(Response::new(RegisterWorkerResponse {
            success: true,
            registration_id: "registration-1".to_string(),
            ..Default::default()
        }))
    }

    async fn worker_heartbeat(
        &self,
        request: Request<WorkerHeartbeatRequest>,
    ) -> Result<Response<WorkerHeartbeatResponse>, Status> {
        self.script().worker_heartbeats.push(request.into_inner());
        Ok(Response::new(WorkerHeartbeatResponse {
            success: true,
            ..Default::default()
        }))
    }

    async fn deregister_worker(
        &self,
        request: Request<DeregisterWorkerRequest>,
    ) -> Result<Response<DeregisterWorkerResponse>, Status> {
        self.script().deregistrations.push(request.into_inner());
        Ok(Response::new(DeregisterWorkerResponse {
            success: true,
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl ExecutionService for Engine {
    async fn check_runs(
        &self,
        request: Request<CheckRunsRequest>,
    ) -> Result<Response<CheckRunsResponse>, Status> {
        let request = request.into_inner();
        let mut script = self.script();
        script
            .run_checks
            .push((request.namespace.clone(), request.execution_ids.clone()));
        let Some(closed) = &script.closed_runs else {
            return Err(Status::unimplemented("an engine before CheckRuns"));
        };
        Ok(Response::new(CheckRunsResponse {
            closed_execution_ids: request
                .execution_ids
                .into_iter()
                .filter(|id| closed.contains(id))
                .collect(),
            ..Default::default()
        }))
    }

    async fn read_activation_journal(
        &self,
        request: tonic::Request<orcher_proto::orcher::v1::ReadActivationJournalRequest>,
    ) -> std::result::Result<
        tonic::Response<orcher_proto::orcher::v1::ReadActivationJournalResponse>,
        tonic::Status,
    > {
        let mut script = self.script();
        script.journal_reads.push(request.into_inner());
        match script.journal_pages.pop_front() {
            Some(Ok(page)) => Ok(tonic::Response::new(page)),
            Some(Err(code)) => Err(tonic::Status::new(code, "refused by the script")),
            None => Err(tonic::Status::failed_precondition("no page scripted")),
        }
    }
    async fn append_run_stream(
        &self,
        request: tonic::Request<orcher_proto::orcher::v1::AppendRunStreamRequest>,
    ) -> std::result::Result<
        tonic::Response<orcher_proto::orcher::v1::AppendRunStreamResponse>,
        tonic::Status,
    > {
        let request = request.into_inner();
        let mut script = self.script();
        script.append_calls.push(request.clone());
        if let Some(code) = script.refuse_appends.pop_front() {
            return Err(tonic::Status::new(code, "refused by the script"));
        }
        // Each stream's chunks in order; a chunk whose number the stream
        // already holds gets its first offset back.
        let mut offsets = Vec::new();
        for append in request.appends {
            let stored = script.streams.entry(append.stream.clone()).or_default();
            let offset = match stored
                .iter()
                .position(|(sequence, _)| *sequence == append.sequence)
            {
                Some(at) => at,
                None => {
                    stored.push((append.sequence, append.data.unwrap_or_default().data));
                    stored.len() - 1
                }
            };
            offsets.push(offset as u64);
        }
        Ok(tonic::Response::new(
            orcher_proto::orcher::v1::AppendRunStreamResponse {
                offsets,
                cancel_requested: script.cancel_requested,
                ..Default::default()
            },
        ))
    }
    async fn checkpoint_workflow_execution(
        &self,
        request: Request<orcher_proto::orcher::v1::CheckpointWorkflowExecutionRequest>,
    ) -> std::result::Result<
        Response<orcher_proto::orcher::v1::CheckpointWorkflowExecutionResponse>,
        Status,
    > {
        let mut script = self.script();
        if !script.renews_claims {
            return Err(Status::unimplemented(
                "an engine that does not renew activation claims",
            ));
        }
        let checkpoints = request.into_inner().checkpoints;
        let answers = checkpoints
            .iter()
            .map(|checkpoint| ActivationCheckpointAnswer {
                workflow_id: checkpoint.workflow_id.clone(),
                execution_id: checkpoint.execution_id.clone(),
                stream_entry_id: checkpoint.stream_entry_id.clone(),
                ..Default::default()
            })
            .collect();
        script.checkpoints.extend(checkpoints);
        Ok(Response::new(CheckpointWorkflowExecutionResponse {
            answers,
            ..Default::default()
        }))
    }
    async fn record_task_heartbeats(
        &self,
        _: Request<RecordTaskHeartbeatsRequest>,
    ) -> std::result::Result<Response<RecordTaskHeartbeatsResponse>, Status> {
        Err(Status::unimplemented(
            "an engine that takes one heartbeat per call",
        ))
    }
    async fn poll_workflow_executions(
        &self,
        _: Request<PollWorkflowExecutionsRequest>,
    ) -> std::result::Result<Response<PollWorkflowExecutionsResponse>, Status> {
        Err(Status::unimplemented(
            "an engine that hands out one item per poll",
        ))
    }
    async fn poll_task_executions(
        &self,
        _: Request<PollTaskExecutionsRequest>,
    ) -> std::result::Result<Response<PollTaskExecutionsResponse>, Status> {
        Err(Status::unimplemented(
            "an engine that hands out one item per poll",
        ))
    }
    async fn poll_workflow_execution(
        &self,
        request: Request<PollWorkflowExecutionRequest>,
    ) -> Result<Response<PollWorkflowExecutionResponse>, Status> {
        let next = {
            let mut script = self.script();
            let poll = request.into_inner();
            script.polled_verify.push(poll.verify_activations);
            script.polled_journal_parts.push(poll.reads_journal_parts);
            script.polled_step_ids.push(poll.supported_step_ids);
            script.activations.pop_front()
        };
        match next {
            Some(activation) => Ok(Response::new(activation)),
            None => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(Response::new(PollWorkflowExecutionResponse::default()))
            }
        }
    }

    async fn poll_task_execution(
        &self,
        request: Request<PollTaskExecutionRequest>,
    ) -> Result<Response<PollTaskExecutionResponse>, Status> {
        let queue = request.into_inner().task_queue;
        let next = {
            let mut script = self.script();
            script.polled_queues.push(queue.clone());
            if queue.contains("__session__") {
                script.session_tasks.pop_front()
            } else {
                script.tasks.pop_front()
            }
        };
        match next {
            Some(task) => Ok(Response::new(task)),
            None => {
                tokio::time::sleep(Duration::from_millis(50)).await;
                Ok(Response::new(PollTaskExecutionResponse::default()))
            }
        }
    }

    async fn complete_workflow_execution(
        &self,
        request: Request<CompleteWorkflowExecutionRequest>,
    ) -> Result<Response<CompleteWorkflowExecutionResponse>, Status> {
        self.script()
            .workflow_completions
            .push(request.into_inner());
        Ok(Response::new(CompleteWorkflowExecutionResponse::default()))
    }

    async fn fail_workflow_execution(
        &self,
        request: Request<FailWorkflowExecutionRequest>,
    ) -> Result<Response<FailWorkflowExecutionResponse>, Status> {
        self.script().workflow_failures.push(request.into_inner());
        Ok(Response::new(FailWorkflowExecutionResponse::default()))
    }

    async fn complete_task_execution(
        &self,
        request: Request<CompleteTaskExecutionRequest>,
    ) -> Result<Response<CompleteTaskExecutionResponse>, Status> {
        if let Some(code) = self.script().refuse_completions.pop_front() {
            return Err(Status::new(code, "refused by the fake engine"));
        }
        self.script().completed.push(request.into_inner());
        Ok(Response::new(CompleteTaskExecutionResponse::default()))
    }

    async fn fail_task_execution(
        &self,
        request: Request<FailTaskExecutionRequest>,
    ) -> Result<Response<FailTaskExecutionResponse>, Status> {
        self.script().failed.push(request.into_inner());
        Ok(Response::new(FailTaskExecutionResponse::default()))
    }

    async fn cancel_task_execution(
        &self,
        _: Request<CancelTaskExecutionRequest>,
    ) -> Result<Response<CancelTaskExecutionResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn record_task_heartbeat(
        &self,
        request: Request<RecordTaskHeartbeatRequest>,
    ) -> Result<Response<RecordTaskHeartbeatResponse>, Status> {
        let mut script = self.script();
        script.heartbeats.push(request.into_inner());
        Ok(Response::new(RecordTaskHeartbeatResponse {
            cancel_requested: script.cancel_requested,
            ..Default::default()
        }))
    }

    async fn respond_query_task(
        &self,
        _: Request<RespondQueryTaskRequest>,
    ) -> Result<Response<RespondQueryTaskResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn respond_update_task(
        &self,
        _: Request<RespondUpdateTaskRequest>,
    ) -> Result<Response<RespondUpdateTaskResponse>, Status> {
        Err(Status::unimplemented("fake engine"))
    }

    async fn record_replay_verdict(
        &self,
        request: Request<RecordReplayVerdictRequest>,
    ) -> Result<Response<RecordReplayVerdictResponse>, Status> {
        self.script().verdicts.push(request.into_inner());
        Ok(Response::new(RecordReplayVerdictResponse::default()))
    }

    async fn release_workflow_execution(
        &self,
        request: Request<ReleaseWorkflowExecutionRequest>,
    ) -> Result<Response<ReleaseWorkflowExecutionResponse>, Status> {
        self.script().releases.push(request.into_inner());
        Ok(Response::new(ReleaseWorkflowExecutionResponse::default()))
    }

    async fn shutdown_worker(
        &self,
        _: Request<ShutdownWorkerRequest>,
    ) -> Result<Response<ShutdownWorkerResponse>, Status> {
        Ok(Response::new(ShutdownWorkerResponse::default()))
    }
}

/// A journal entry recorded at `ms` milliseconds.
fn entry(
    id: i64,
    ms: i64,
    entry_type: EntryType,
    attributes: journal_entry::Attributes,
) -> JournalEntry {
    JournalEntry {
        entry_id: id,
        timestamp: Some(orcher_proto::prost_types::Timestamp {
            seconds: ms / 1000,
            nanos: ((ms % 1000) * 1_000_000) as i32,
        }),
        entry_type: entry_type as i32,
        version: 1,
        attributes: Some(attributes),
        ..Default::default()
    }
}

/// An activation of run `run-1` whose history records task `charge_0`
/// scheduled and completed with `"ok"`.
pub fn activation(token: &str) -> PollWorkflowExecutionResponse {
    PollWorkflowExecutionResponse {
        workflow_id: "order-7".into(),
        execution_id: "run-1".into(),
        workflow_type: "checkout".into(),
        task_queue: "orders".into(),
        input: br#"{"n":1}"#.to_vec(),
        stream_entry_id: token.into(),
        journal: vec![
            entry(
                1,
                1_000,
                EntryType::WorkflowExecutionStarted,
                journal_entry::Attributes::WorkflowExecutionStarted(Default::default()),
            ),
            entry(
                2,
                1_100,
                EntryType::TaskScheduled,
                journal_entry::Attributes::TaskScheduled(TaskScheduledEventAttributes {
                    task_id: "charge_0".into(),
                    task_type: "charge".into(),
                    ..Default::default()
                }),
            ),
            entry(
                3,
                1_200,
                EntryType::StepCompleted,
                journal_entry::Attributes::StepCompleted(StepCompletedEventAttributes {
                    step_name: "charge_0".into(),
                    result: br#""ok""#.to_vec(),
                    execution_attempt: 1,
                    ..Default::default()
                }),
            ),
        ],
        ..Default::default()
    }
}

impl Engine {
    fn credentials<T>(&self, method: &'static str, request: &Request<T>) {
        let header = |name: &str| {
            request
                .metadata()
                .get(name)
                .and_then(|value| value.to_str().ok())
                .unwrap_or_default()
                .to_string()
        };
        let carried = (method, header("authorization"), header("x-organization-id"));
        self.script().actor_credentials.push(carried);
    }
}

fn state_key(actor: &str, key: &str, state_key: &str) -> (String, String, String) {
    (actor.to_string(), key.to_string(), state_key.to_string())
}

#[tonic::async_trait]
impl ActorService for Engine {
    async fn poll_actor_operation(
        &self,
        request: Request<PollActorOperationRequest>,
    ) -> Result<Response<PollActorOperationResponse>, Status> {
        self.credentials("poll", &request);
        self.script()
            .actor_namespaces
            .push(("poll", request.get_ref().namespace.clone()));
        let (operations, waits, ended) = {
            let mut script = self.script();
            script
                .actor_poll_registrations
                .push(request.get_ref().registration_id.clone());
            (
                std::mem::take(&mut script.actor_operations),
                script.ends_actor_registrations,
                Arc::clone(&script.actor_registration_ended),
            )
        };
        let operations = if !operations.is_empty() {
            operations
        } else if waits {
            let woken = ended.notified();
            if !self.script().handler_deregistrations.is_empty() {
                vec![]
            } else {
                let _ = tokio::time::timeout(Duration::from_secs(20), woken).await;
                std::mem::take(&mut self.script().operations_at_deregistration)
            }
        } else {
            tokio::time::sleep(Duration::from_millis(50)).await;
            operations
        };
        Ok(Response::new(PollActorOperationResponse {
            operations,
            ..Default::default()
        }))
    }

    async fn complete_actor_operation(
        &self,
        request: Request<CompleteActorOperationRequest>,
    ) -> Result<Response<CompleteActorOperationResponse>, Status> {
        self.credentials("complete", &request);
        self.script().actor_completions.push(request.into_inner());
        Ok(Response::new(CompleteActorOperationResponse {
            success: true,
            ..Default::default()
        }))
    }

    async fn get_state(
        &self,
        request: Request<GetStateRequest>,
    ) -> Result<Response<GetStateResponse>, Status> {
        self.credentials("get_state", &request);
        self.script()
            .actor_namespaces
            .push(("get_state", request.get_ref().namespace.clone()));
        let request = request.into_inner();
        let stored = self
            .script()
            .actor_state
            .get(&state_key(
                &request.actor_name,
                &request.key,
                &request.state_key,
            ))
            .cloned();
        Ok(Response::new(match stored {
            Some((value, version)) => GetStateResponse {
                value,
                exists: true,
                version: version.to_string(),
                ..Default::default()
            },
            None => GetStateResponse::default(),
        }))
    }

    async fn set_state(
        &self,
        request: Request<SetStateRequest>,
    ) -> Result<Response<SetStateResponse>, Status> {
        self.credentials("set_state", &request);
        self.script()
            .actor_namespaces
            .push(("set_state", request.get_ref().namespace.clone()));
        let request = request.into_inner();
        let mut script = self.script();
        script
            .state_write_operations
            .push(request.operation_id.clone());
        let slot = state_key(&request.actor_name, &request.key, &request.state_key);
        let current = script
            .actor_state
            .get(&slot)
            .map_or(0, |(_, version)| *version);
        if !request.expected_version.is_empty() && request.expected_version != current.to_string() {
            return Ok(Response::new(SetStateResponse {
                success: false,
                error_message: format!("version is {current}"),
                ..Default::default()
            }));
        }
        script
            .actor_state
            .insert(slot, (request.value, current + 1));
        Ok(Response::new(SetStateResponse {
            success: true,
            version: (current + 1).to_string(),
            ..Default::default()
        }))
    }

    async fn delete_state(
        &self,
        request: Request<DeleteStateRequest>,
    ) -> Result<Response<DeleteStateResponse>, Status> {
        self.credentials("delete_state", &request);
        self.script()
            .actor_namespaces
            .push(("delete_state", request.get_ref().namespace.clone()));
        let request = request.into_inner();
        let mut script = self.script();
        script
            .state_write_operations
            .push(request.operation_id.clone());
        let existed = script
            .actor_state
            .remove(&state_key(
                &request.actor_name,
                &request.key,
                &request.state_key,
            ))
            .is_some();
        Ok(Response::new(DeleteStateResponse {
            success: true,
            existed,
            ..Default::default()
        }))
    }

    async fn list_state_keys(
        &self,
        request: Request<ListStateKeysRequest>,
    ) -> Result<Response<ListStateKeysResponse>, Status> {
        self.credentials("list_state_keys", &request);
        self.script()
            .actor_namespaces
            .push(("list_state_keys", request.get_ref().namespace.clone()));
        let request = request.into_inner();
        let mut keys: Vec<String> = self
            .script()
            .actor_state
            .keys()
            .filter(|(actor, key, state_key)| {
                *actor == request.actor_name
                    && *key == request.key
                    && state_key.starts_with(&request.prefix)
            })
            .map(|(_, _, state_key)| state_key.clone())
            .collect();
        keys.sort();
        Ok(Response::new(ListStateKeysResponse {
            keys,
            ..Default::default()
        }))
    }

    async fn invoke_operation(
        &self,
        _: Request<InvokeOperationRequest>,
    ) -> Result<Response<InvokeOperationResponse>, Status> {
        Err(Status::unimplemented("not a worker call"))
    }

    async fn register_handlers(
        &self,
        request: Request<RegisterHandlersRequest>,
    ) -> Result<Response<RegisterHandlersResponse>, Status> {
        self.credentials("register_handlers", &request);
        self.script()
            .actor_namespaces
            .push(("register_handlers", request.get_ref().namespace.clone()));
        let mut script = self.script();
        script.handler_registrations.push(request.into_inner());
        if let Some(refusal) = &script.refuses_actor_modes {
            return Err(refused_handlers(refusal));
        }
        let registration_id = format!("reg-{}", script.handler_registrations.len());
        Ok(Response::new(RegisterHandlersResponse {
            success: true,
            registration_id,
            warnings: script.actor_warnings.clone(),
            ..Default::default()
        }))
    }

    async fn deregister_handlers(
        &self,
        request: Request<DeregisterHandlersRequest>,
    ) -> Result<Response<DeregisterHandlersResponse>, Status> {
        let mut script = self.script();
        if !script.ends_actor_registrations {
            return Err(Status::unimplemented("not served"));
        }
        script
            .actor_namespaces
            .push(("deregister_handlers", request.get_ref().namespace.clone()));
        script.handler_deregistrations.push(request.into_inner());
        script.actor_registration_ended.notify_waiters();
        Ok(Response::new(DeregisterHandlersResponse {
            ended: true,
            ..Default::default()
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        self.credentials("heartbeat", &request);
        self.script()
            .actor_namespaces
            .push(("heartbeat", request.get_ref().namespace.clone()));
        let mut script = self.script();
        script.actor_heartbeats_at.push(std::time::Instant::now());
        if script.refuse_actor_heartbeats > 0 {
            script.refuse_actor_heartbeats -= 1;
            return Err(Status::unavailable("the engine is restarting"));
        }
        script
            .actor_heartbeats
            .push(request.into_inner().registration_id);
        let re_register = std::mem::take(&mut script.re_register);
        Ok(Response::new(HeartbeatResponse {
            success: true,
            re_register,
            ..Default::default()
        }))
    }
}

impl Engine {
    /// Answer a report that arrived on a session as the unary call of the
    /// same name would, through the same handler.
    // The handlers' own error type; newer clippy finds it large.
    #[allow(clippy::result_large_err)]
    async fn answer_on_session(
        &self,
        message: worker_message::Message,
    ) -> Result<Option<session_reply::Answer>, Status> {
        use session_reply::Answer;
        use worker_message::Message;
        Ok(Some(match message {
            Message::CompleteWorkflow(r) => Answer::CompleteWorkflow(
                self.complete_workflow_execution(Request::new(r))
                    .await?
                    .into_inner(),
            ),
            Message::FailWorkflow(r) => Answer::FailWorkflow(
                self.fail_workflow_execution(Request::new(r))
                    .await?
                    .into_inner(),
            ),
            Message::ReleaseWorkflow(r) => Answer::ReleaseWorkflow(
                self.release_workflow_execution(Request::new(r))
                    .await?
                    .into_inner(),
            ),
            Message::CheckpointWorkflows(r) => Answer::CheckpointWorkflows(
                self.checkpoint_workflow_execution(Request::new(r))
                    .await?
                    .into_inner(),
            ),
            Message::ReplayVerdict(r) => Answer::ReplayVerdict(
                self.record_replay_verdict(Request::new(r))
                    .await?
                    .into_inner(),
            ),
            Message::CompleteTask(r) => Answer::CompleteTask(
                self.complete_task_execution(Request::new(r))
                    .await?
                    .into_inner(),
            ),
            Message::FailTask(r) => Answer::FailTask(
                self.fail_task_execution(Request::new(r))
                    .await?
                    .into_inner(),
            ),
            Message::AppendStream(r) => {
                Answer::AppendStream(self.append_run_stream(Request::new(r)).await?.into_inner())
            }
            Message::CompleteActorOperation(r) => {
                if !r.service_id.is_empty() {
                    return Err(Status::invalid_argument("service_id is not this session's"));
                }
                Answer::CompleteActorOperation(
                    self.complete_actor_operation(Request::new(r))
                        .await?
                        .into_inner(),
                )
            }
            Message::GetState(r) => {
                Answer::GetState(self.get_state(Request::new(r)).await?.into_inner())
            }
            Message::SetState(r) => {
                Answer::SetState(self.set_state(Request::new(r)).await?.into_inner())
            }
            Message::DeleteState(r) => {
                Answer::DeleteState(self.delete_state(Request::new(r)).await?.into_inner())
            }
            Message::ListStateKeys(r) => {
                Answer::ListStateKeys(self.list_state_keys(Request::new(r)).await?.into_inner())
            }
            // Several heartbeats in one message, each handled as a
            // heartbeat of its own.
            Message::TaskHeartbeats(r) => {
                let mut answers = Vec::new();
                for entry in r.heartbeats {
                    let answer = self
                        .record_task_heartbeat(Request::new(RecordTaskHeartbeatRequest {
                            task_token: entry.task_token,
                            namespace: r.namespace.clone(),
                            identity: r.identity.clone(),
                            details: entry.details,
                            ..Default::default()
                        }))
                        .await?
                        .into_inner();
                    answers.push(TaskHeartbeatAnswer {
                        cancel_requested: answer.cancel_requested,
                        ..Default::default()
                    });
                }
                Answer::TaskHeartbeats(RecordTaskHeartbeatsResponse {
                    answers,
                    ..Default::default()
                })
            }
            _ => return Err(Status::unimplemented("not served by the fake engine")),
        }))
    }
}

/// A report's message name, as the session protocol names it.
fn report_name(message: &worker_message::Message) -> Option<&'static str> {
    use worker_message::Message;
    Some(match message {
        Message::CompleteWorkflow(_) => "CompleteWorkflow",
        Message::FailWorkflow(_) => "FailWorkflow",
        Message::ReleaseWorkflow(_) => "ReleaseWorkflow",
        Message::CheckpointWorkflows(_) => "CheckpointWorkflows",
        Message::ReplayVerdict(_) => "ReplayVerdict",
        Message::CompleteTask(_) => "CompleteTask",
        Message::FailTask(_) => "FailTask",
        Message::CancelTask(_) => "CancelTask",
        Message::TaskHeartbeats(_) => "TaskHeartbeats",
        Message::AppendStream(_) => "AppendStream",
        Message::CompleteActorOperation(_) => "CompleteActorOperation",
        Message::GetState(_) => "GetState",
        Message::SetState(_) => "SetState",
        Message::DeleteState(_) => "DeleteState",
        Message::ListStateKeys(_) => "ListStateKeys",
        _ => return None,
    })
}

#[tonic::async_trait]
impl orcher_proto::orcher::v1::worker_session_server::WorkerSession for Engine {
    /// Pushes the scripted work as the session's credit allows: one item
    /// per credit, of the kind and queue granted.
    async fn open(
        &self,
        request: Request<tonic::Streaming<WorkerMessage>>,
    ) -> Result<Response<tonic::codegen::BoxStream<EngineMessage>>, Status> {
        if self.script().sessions_down {
            return Err(Status::unavailable("the engine is down"));
        }
        if !self.script().serves_sessions {
            return Err(Status::unimplemented("sessions are not served"));
        }
        let mut inbound = request.into_inner();
        let (out, outbound) = tokio::sync::mpsc::unbounded_channel();
        let engine = self.clone();
        tokio::spawn(async move {
            let mut credit: HashMap<i32, u32> = HashMap::new();
            let mut tick = tokio::time::interval(Duration::from_millis(10));
            loop {
                tokio::select! {
                    message = inbound.message() => {
                        let Ok(Some(message)) = message else { return };
                        match message.message {
                            Some(worker_message::Message::Hello(hello)) => {
                                let (session_id, resumed, refusal, actor_warnings) = {
                                    let mut script = engine.script();
                                    let resumed =
                                        script.resumes_sessions && !hello.resume_session_id.is_empty();
                                    let has_actors = !hello.actor_handlers.is_empty();
                                    script.hellos.push(hello);
                                    (
                                        format!("session-{}", script.hellos.len()),
                                        resumed,
                                        script.refuses_actor_modes.clone().filter(|_| has_actors),
                                        script.actor_warnings.clone(),
                                    )
                                };
                                let unmarked = engine.script().refuses_hellos_unmarked.clone();
                                if let Some(reason) = unmarked {
                                    let _ = out.send(Err(Status::failed_precondition(reason)));
                                    return;
                                }
                                if let Some(refusal) = refusal {
                                    let _ = out.send(Err(refused_handlers(&refusal)));
                                    return;
                                }
                                let accepted = EngineMessage {
                                    message: Some(engine_message::Message::Accepted(
                                        SessionAccepted {
                                            session_id,
                                            resumed,
                                            session_version: 1,
                                            actor_warnings,
                                            ..Default::default()
                                        },
                                    )),
                                    ..Default::default()
                                };
                                if out.send(Ok(accepted)).is_err() {
                                    return;
                                }
                            }
                            Some(worker_message::Message::Credits(credits)) => {
                                for grant in credits.credits {
                                    let left = credit.entry(grant.kind).or_default();
                                    *left = left.saturating_sub(grant.withdraw) + grant.grant;
                                    engine.script().session_credits.push(grant);
                                }
                            }
                            Some(worker_message::Message::Drain(drain)) => {
                                engine.script().session_drains.push(drain.reason);
                            }
                            Some(worker_message::Message::ReleaseTask(release)) => {
                                engine.script().released_tasks.push(release.task_token);
                            }
                            Some(worker_message::Message::Held(held)) => {
                                if let Some(tasks) = held.tasks_held {
                                    engine.script().held_tasks.push(tasks.task_tokens);
                                }
                                if let Some(activations) = held.activations_held {
                                    engine
                                        .script()
                                        .held_activations
                                        .push(activations.execution_ids);
                                }
                            }
                            Some(worker_message::Message::ReleaseActorOperation(release)) => {
                                engine.script().released_operations.push(release.operation_id);
                            }
                            Some(report) => {
                                let Some(name) = report_name(&report) else { continue };
                                let unserved = {
                                    let mut script = engine.script();
                                    script.session_reports.push(name);
                                    script.session_unserved.contains(&name)
                                };
                                let answered = if unserved {
                                    Err(Status::unimplemented("not served on sessions"))
                                } else {
                                    engine.answer_on_session(report).await
                                };
                                let reply = match answered {
                                    Ok(answer) => SessionReply {
                                        request_id: message.request_id,
                                        answer,
                                        ..Default::default()
                                    },
                                    Err(status) => SessionReply {
                                        request_id: message.request_id,
                                        error: Some(SessionError {
                                            code: status.code() as u32,
                                            message: status.message().to_string(),
                                            ..Default::default()
                                        }),
                                        ..Default::default()
                                    },
                                };
                                let _ = out.send(Ok(EngineMessage {
                                    message: Some(engine_message::Message::Reply(reply)),
                                    ..Default::default()
                                }));
                            }
                            None => {}
                        }
                    }
                    _ = tick.tick() => {}
                }
                let mut script = engine.script();
                if script.session_moves > 0 && !script.hellos.is_empty() {
                    script.session_moves -= 1;
                    let _ = out.send(Ok(EngineMessage {
                        message: Some(engine_message::Message::Drain(DrainRequested::default())),
                        ..Default::default()
                    }));
                    return;
                }
                while let Some(token) = script.session_cancels.pop_front() {
                    let _ = out.send(Ok(EngineMessage {
                        message: Some(engine_message::Message::Cancel(CancelRequested {
                            target: Some(cancel_requested::Target::TaskToken(token)),
                            ..Default::default()
                        })),
                        ..Default::default()
                    }));
                }
                if !script.session_evictions.is_empty() {
                    let runs = std::mem::take(&mut script.session_evictions);
                    let _ = out.send(Ok(EngineMessage {
                        message: Some(engine_message::Message::Evict(Evict {
                            runs,
                            ..Default::default()
                        })),
                        ..Default::default()
                    }));
                }
                let operations = credit.entry(WorkKind::ActorOperation as i32).or_default();
                while *operations > 0 {
                    let Some(operation) = script.pushed_operations.pop_front() else {
                        break;
                    };
                    *operations -= 1;
                    let _ = out.send(Ok(EngineMessage {
                        message: Some(engine_message::Message::ActorOperation(operation)),
                        ..Default::default()
                    }));
                }
                let tasks = credit.entry(WorkKind::Task as i32).or_default();
                while *tasks > 0 {
                    let Some(task) = script.pushed_tasks.pop_front() else {
                        break;
                    };
                    *tasks -= 1;
                    let _ = out.send(Ok(EngineMessage {
                        message: Some(engine_message::Message::Task(task)),
                        ..Default::default()
                    }));
                }
                let activations = credit
                    .entry(WorkKind::WorkflowActivation as i32)
                    .or_default();
                while *activations > 0 {
                    let Some(activation) = script.pushed_activations.pop_front() else {
                        break;
                    };
                    *activations -= 1;
                    let _ = out.send(Ok(EngineMessage {
                        message: Some(engine_message::Message::Activation(activation)),
                        ..Default::default()
                    }));
                }
            }
        });
        Ok(Response::new(Box::pin(
            tokio_stream::wrappers::UnboundedReceiverStream::new(outbound),
        )))
    }
}

/// The engine's refusal of actor handlers, marked as it marks it.
fn refused_handlers(reason: &str) -> Status {
    let mut status = Status::failed_precondition(reason);
    status
        .metadata_mut()
        .insert("x-orcher-refused", "actor-handlers".parse().unwrap());
    status
}
