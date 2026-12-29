//! Task and actor reports against a scripted engine.
//!
//! As in the workflow completion tests, each test stands up a real gRPC
//! server that answers the way the test says and records what arrived: what
//! the driver sends, how often, and whether one slow report holds up the
//! rest are only visible from the other end of a real call.

use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, Semaphore};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::transport::Server;
use tonic::{Code, Request, Response, Status};

use super::*;
use crate::error::Error;
use crate::worker::drivers::{
    ActorDriver, ActorDriverConfig, ActorWorkResult, WorkflowDriverConfig,
};
use crate::worker::metrics::WorkerMetrics as Metrics;
use crate::worker::poll::completion::{EagerTasks, Report};
use orcher_proto::orcher::v1::actor_service_server::{ActorService, ActorServiceServer};
use orcher_proto::orcher::v1::execution_service_server::{
    ExecutionService, ExecutionServiceServer,
};
use orcher_proto::orcher::v1::*;

#[derive(Default)]
struct Script {
    /// Tasks handed out by successive task polls; an empty poll after.
    tasks: VecDeque<PollTaskExecutionResponse>,
    /// When set, each task poll waits for a permit before it is answered.
    poll_gate: Option<Arc<Semaphore>>,
    /// Task polls that have reached the engine.
    polls_started: usize,
    /// Answers to successive task completions and failure reports; OK after.
    answers: VecDeque<Code>,
    /// Answer every task completion and failure report with this.
    always: Option<Code>,
    /// Tokens of the task completions that arrived, in order.
    completes: Vec<Vec<u8>>,
    /// The result each task completion carried, in the order of `completes`.
    results: Vec<Vec<u8>>,
    /// Tokens of the task failure reports that arrived, in order.
    fails: Vec<Vec<u8>>,
    /// The failures those reports carried, in the same order.
    failures: Vec<Failure>,
    /// When set, every task completion waits for a permit before it is
    /// answered.
    gate: Option<Arc<Semaphore>>,
    /// A completion carrying this token waits for a permit from the
    /// semaphore beside it before it is answered; the others do not.
    slow: Option<(Vec<u8>, Arc<Semaphore>)>,
    /// Actor operations handed out by successive actor polls, as many as
    /// each asks for.
    operations: Vec<ActorOperation>,
    /// How many operations each actor poll asked for, in order.
    actor_polls_asked: Vec<u32>,
    /// Answers to successive completions of each actor operation, by id:
    /// the success flag, or an error. `Ok(true)` after.
    actor_answers: HashMap<String, VecDeque<std::result::Result<bool, Code>>>,
    /// Operation ids of the actor completions that arrived, in order.
    actor_calls: Vec<String>,
    /// The actor completions that arrived, in order.
    actor_completions: Vec<CompleteActorOperationRequest>,
    /// The registration each actor heartbeat named, in order.
    actor_heartbeat_registrations: Vec<String>,
    /// ShutdownWorker calls that arrived. From the first, open polls are
    /// answered at once with nothing, as the engine does.
    shutdowns: Vec<ShutdownWorkerRequest>,
    /// The instance id each task poll carried.
    poll_instance_ids: Vec<String>,
    /// The queue each task poll named.
    poll_queues: Vec<String>,
    /// The identity each task poll carried, which names its poller.
    poll_identities: Vec<String>,
    /// Answer ShutdownWorker UNIMPLEMENTED and keep polls open, as an engine
    /// before 0.5.0 does.
    old_engine: bool,
    /// The capabilities each task poll declared.
    poll_capabilities: Vec<Option<TaskCapabilities>>,
    /// Task heartbeats that arrived: token, details, and when.
    heartbeats: Vec<(Vec<u8>, Vec<u8>, Instant)>,
    /// Answer every heartbeat with this code instead of OK.
    heartbeat_error: Option<Code>,
    /// Answer every heartbeat asking the task to stop.
    cancel_requested: bool,
    /// When set, accept workflow completions, handing these tasks back
    /// eagerly with the first; refuse them as unimplemented otherwise.
    workflow_eager: Option<Vec<PollTaskExecutionResponse>>,
    /// The eager-task capabilities each accepted workflow completion declared.
    eager_capabilities: Vec<Option<TaskCapabilities>>,
    /// The eager task slots each accepted workflow completion offered.
    eager_slots: Vec<u32>,
    /// Hand out several tasks to a poll that asks for them; refuse such
    /// polls as unimplemented otherwise, as an engine that predates them does.
    serves_batches: bool,
    /// How many tasks each poll for several asked for, in order.
    batches_asked: Vec<u32>,
    /// Take several heartbeats in one call; refuse such calls as
    /// unimplemented otherwise, as an engine that predates them does.
    takes_heartbeat_batches: bool,
    /// How many heartbeats each call of several carried, in order.
    heartbeat_batches: Vec<usize>,
}

#[derive(Clone, Default)]
struct Engine(Arc<StdMutex<Script>>);

impl Engine {
    fn script(&self) -> std::sync::MutexGuard<'_, Script> {
        self.0.lock().unwrap()
    }
    fn answer(&self) -> std::result::Result<(), Status> {
        let mut script = self.script();
        let code = match script.always {
            Some(code) => code,
            None => script.answers.pop_front().unwrap_or(Code::Ok),
        };
        match code {
            Code::Ok => Ok(()),
            code => Err(Status::new(code, "scripted")),
        }
    }
    fn completes(&self) -> Vec<Vec<u8>> {
        self.script().completes.clone()
    }
    fn fails(&self) -> Vec<Vec<u8>> {
        self.script().fails.clone()
    }
    fn failures(&self) -> Vec<Failure> {
        self.script().failures.clone()
    }
    /// When each heartbeat for `token` arrived, and the details it carried.
    fn heartbeats(&self, token: &str) -> Vec<(Instant, Vec<u8>)> {
        self.script()
            .heartbeats
            .iter()
            .filter(|(t, _, _)| t == token.as_bytes())
            .map(|(_, details, at)| (*at, details.clone()))
            .collect()
    }
    fn actor_calls(&self, operation_id: &str) -> usize {
        self.script()
            .actor_calls
            .iter()
            .filter(|id| *id == operation_id)
            .count()
    }
}

#[tonic::async_trait]
impl ExecutionService for Engine {
    async fn append_run_stream(
        &self,
        _: tonic::Request<orcher_proto::orcher::v1::AppendRunStreamRequest>,
    ) -> std::result::Result<
        tonic::Response<orcher_proto::orcher::v1::AppendRunStreamResponse>,
        tonic::Status,
    > {
        Err(tonic::Status::unimplemented("not scripted"))
    }
    async fn checkpoint_workflow_execution(
        &self,
        _: Request<orcher_proto::orcher::v1::CheckpointWorkflowExecutionRequest>,
    ) -> std::result::Result<
        Response<orcher_proto::orcher::v1::CheckpointWorkflowExecutionResponse>,
        Status,
    > {
        Err(Status::unimplemented(
            "an engine that does not renew activation claims",
        ))
    }
    /// Unimplemented unless the script takes batches: then each heartbeat as
    /// a call of its own would be taken, the batch's size noted.
    async fn record_task_heartbeats(
        &self,
        request: Request<RecordTaskHeartbeatsRequest>,
    ) -> std::result::Result<Response<RecordTaskHeartbeatsResponse>, Status> {
        let batch = request.into_inner();
        if !self.script().takes_heartbeat_batches {
            return Err(Status::unimplemented(
                "an engine that takes one heartbeat per call",
            ));
        }
        self.script().heartbeat_batches.push(batch.heartbeats.len());
        let mut answers = Vec::new();
        for heartbeat in batch.heartbeats {
            let single = RecordTaskHeartbeatRequest {
                task_token: heartbeat.task_token.clone(),
                details: heartbeat.details,
                ..Default::default()
            };
            answers.push(
                match self.record_task_heartbeat(Request::new(single)).await {
                    Ok(answer) => TaskHeartbeatAnswer {
                        task_token: heartbeat.task_token,
                        cancel_requested: answer.into_inner().cancel_requested,
                        ..Default::default()
                    },
                    Err(status) => TaskHeartbeatAnswer {
                        task_token: heartbeat.task_token,
                        refused_code: status.code() as i32,
                        refused_message: status.message().to_string(),
                        ..Default::default()
                    },
                },
            );
        }
        Ok(Response::new(RecordTaskHeartbeatsResponse {
            answers,
            ..Default::default()
        }))
    }
    async fn poll_workflow_executions(
        &self,
        _: Request<PollWorkflowExecutionsRequest>,
    ) -> std::result::Result<Response<PollWorkflowExecutionsResponse>, Status> {
        Err(Status::unimplemented(
            "an engine that hands out one activation per poll",
        ))
    }
    /// Unimplemented unless the script serves batches: then up to
    /// `max_items` of the scripted tasks, each counted as a poll for one.
    async fn poll_task_executions(
        &self,
        request: Request<PollTaskExecutionsRequest>,
    ) -> std::result::Result<Response<PollTaskExecutionsResponse>, Status> {
        let batch = request.into_inner();
        if !self.script().serves_batches {
            return Err(Status::unimplemented(
                "an engine that hands out one task per poll",
            ));
        }
        self.script().batches_asked.push(batch.max_items);
        let first = self
            .poll_task_execution(Request::new(batch.poll.clone().unwrap_or_default()))
            .await?
            .into_inner();
        if first.task_token.is_empty() {
            return Ok(Response::new(PollTaskExecutionsResponse::default()));
        }
        let mut tasks = vec![first];
        while tasks.len() < batch.max_items as usize {
            let Some(next) = self.script().tasks.pop_front() else {
                break;
            };
            tasks.push(next);
        }
        Ok(Response::new(PollTaskExecutionsResponse {
            tasks,
            ..Default::default()
        }))
    }
    async fn poll_workflow_execution(
        &self,
        _: Request<PollWorkflowExecutionRequest>,
    ) -> std::result::Result<Response<PollWorkflowExecutionResponse>, Status> {
        tokio::time::sleep(Duration::from_millis(50)).await;
        Ok(Response::new(PollWorkflowExecutionResponse::default()))
    }
    async fn poll_task_execution(
        &self,
        request: Request<PollTaskExecutionRequest>,
    ) -> std::result::Result<Response<PollTaskExecutionResponse>, Status> {
        let gate = {
            let mut script = self.script();
            script.polls_started += 1;
            let request = request.into_inner();
            script.poll_instance_ids.push(request.worker_instance_id);
            script.poll_queues.push(request.task_queue);
            script.poll_identities.push(request.identity);
            script.poll_capabilities.push(request.task_capabilities);
            script.poll_gate.clone()
        };
        if let Some(gate) = gate {
            // A closed gate lets every poll through; a shutdown ends the
            // wait with nothing.
            tokio::select! {
                permit = gate.acquire() => {
                    if let Ok(permit) = permit {
                        permit.forget();
                    }
                }
                _ = async {
                    while self.script().shutdowns.is_empty() || self.script().old_engine {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                } => return Ok(Response::new(PollTaskExecutionResponse::default())),
            }
        }
        let next = self.script().tasks.pop_front();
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
    ) -> std::result::Result<Response<CompleteWorkflowExecutionResponse>, Status> {
        let mut script = self.script();
        let Some(eager) = script.workflow_eager.as_mut() else {
            return Err(Status::unimplemented("scripted engine"));
        };
        let eager_tasks = std::mem::take(eager);
        let request = request.into_inner();
        script.eager_slots.push(request.eager_task_slots);
        script
            .eager_capabilities
            .push(request.eager_task_capabilities);
        Ok(Response::new(CompleteWorkflowExecutionResponse {
            eager_tasks,
            ..Default::default()
        }))
    }
    async fn fail_workflow_execution(
        &self,
        _: Request<FailWorkflowExecutionRequest>,
    ) -> std::result::Result<Response<FailWorkflowExecutionResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn complete_task_execution(
        &self,
        request: Request<CompleteTaskExecutionRequest>,
    ) -> std::result::Result<Response<CompleteTaskExecutionResponse>, Status> {
        let request = request.into_inner();
        let token = request.task_token;
        let wait = {
            let mut script = self.script();
            script.completes.push(token.clone());
            script.results.push(request.result);
            match &script.slow {
                Some((slow, gate)) if *slow == token => Some(Arc::clone(gate)),
                _ => script.gate.clone(),
            }
        };
        if let Some(gate) = wait {
            // A closed gate lets every completion through.
            if let Ok(permit) = gate.acquire().await {
                permit.forget();
            }
        }
        self.answer()?;
        Ok(Response::new(CompleteTaskExecutionResponse::default()))
    }
    async fn fail_task_execution(
        &self,
        request: Request<FailTaskExecutionRequest>,
    ) -> std::result::Result<Response<FailTaskExecutionResponse>, Status> {
        let request = request.into_inner();
        let mut script = self.script();
        script.fails.push(request.task_token);
        script.failures.extend(request.failure);
        drop(script);
        self.answer()?;
        Ok(Response::new(FailTaskExecutionResponse::default()))
    }
    async fn cancel_task_execution(
        &self,
        _: Request<CancelTaskExecutionRequest>,
    ) -> std::result::Result<Response<CancelTaskExecutionResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn record_task_heartbeat(
        &self,
        request: Request<RecordTaskHeartbeatRequest>,
    ) -> std::result::Result<Response<RecordTaskHeartbeatResponse>, Status> {
        let request = request.into_inner();
        let mut script = self.script();
        script
            .heartbeats
            .push((request.task_token, request.details, Instant::now()));
        if let Some(code) = script.heartbeat_error {
            return Err(Status::new(code, "scripted"));
        }
        Ok(Response::new(RecordTaskHeartbeatResponse {
            cancel_requested: script.cancel_requested,
            ..Default::default()
        }))
    }
    async fn respond_query_task(
        &self,
        _: Request<RespondQueryTaskRequest>,
    ) -> std::result::Result<Response<RespondQueryTaskResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn respond_update_task(
        &self,
        _: Request<RespondUpdateTaskRequest>,
    ) -> std::result::Result<Response<RespondUpdateTaskResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn record_replay_verdict(
        &self,
        _: Request<orcher_proto::orcher::v1::RecordReplayVerdictRequest>,
    ) -> std::result::Result<Response<orcher_proto::orcher::v1::RecordReplayVerdictResponse>, Status>
    {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn release_workflow_execution(
        &self,
        _: Request<ReleaseWorkflowExecutionRequest>,
    ) -> std::result::Result<Response<ReleaseWorkflowExecutionResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn shutdown_worker(
        &self,
        request: Request<ShutdownWorkerRequest>,
    ) -> std::result::Result<Response<ShutdownWorkerResponse>, Status> {
        let mut script = self.script();
        script.shutdowns.push(request.into_inner());
        if script.old_engine {
            return Err(Status::unimplemented("unknown method"));
        }
        Ok(Response::new(ShutdownWorkerResponse {
            ..Default::default()
        }))
    }
}

#[tonic::async_trait]
impl ActorService for Engine {
    async fn poll_actor_operation(
        &self,
        request: Request<PollActorOperationRequest>,
    ) -> std::result::Result<Response<PollActorOperationResponse>, Status> {
        let asked = request.into_inner().max_operations;
        let operations = {
            let mut script = self.script();
            script.actor_polls_asked.push(asked);
            let take = (asked as usize).min(script.operations.len());
            script.operations.drain(..take).collect::<Vec<_>>()
        };
        if operations.is_empty() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(Response::new(PollActorOperationResponse {
            operations,
            ..Default::default()
        }))
    }
    async fn complete_actor_operation(
        &self,
        request: Request<CompleteActorOperationRequest>,
    ) -> std::result::Result<Response<CompleteActorOperationResponse>, Status> {
        let request = request.into_inner();
        let operation_id = request.operation_id.clone();
        let answer = {
            let mut script = self.script();
            script.actor_calls.push(operation_id.clone());
            script.actor_completions.push(request);
            script
                .actor_answers
                .get_mut(&operation_id)
                .and_then(|answers| answers.pop_front())
                .unwrap_or(Ok(true))
        };
        match answer {
            Ok(success) => Ok(Response::new(CompleteActorOperationResponse {
                success,
                error_message: if success {
                    String::new()
                } else {
                    "unknown operation".into()
                },
                ..Default::default()
            })),
            Err(code) => Err(Status::new(code, "scripted")),
        }
    }
    async fn get_state(
        &self,
        _: Request<GetStateRequest>,
    ) -> std::result::Result<Response<GetStateResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn set_state(
        &self,
        _: Request<SetStateRequest>,
    ) -> std::result::Result<Response<SetStateResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn delete_state(
        &self,
        _: Request<DeleteStateRequest>,
    ) -> std::result::Result<Response<DeleteStateResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn list_state_keys(
        &self,
        _: Request<ListStateKeysRequest>,
    ) -> std::result::Result<Response<ListStateKeysResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn invoke_operation(
        &self,
        _: Request<InvokeOperationRequest>,
    ) -> std::result::Result<Response<InvokeOperationResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn register_handlers(
        &self,
        _: Request<RegisterHandlersRequest>,
    ) -> std::result::Result<Response<RegisterHandlersResponse>, Status> {
        Err(Status::unimplemented("scripted engine"))
    }
    async fn heartbeat(
        &self,
        request: Request<HeartbeatRequest>,
    ) -> std::result::Result<Response<HeartbeatResponse>, Status> {
        self.script()
            .actor_heartbeat_registrations
            .push(request.into_inner().registration_id);
        Ok(Response::new(HeartbeatResponse::default()))
    }
}

async fn serve(engine: Engine) -> SocketAddr {
    serve_until_stopped(engine).await.0
}

/// Serve `engine` until the returned notify is notified, then stop taking
/// connections: after that nothing answers at the address.
async fn serve_until_stopped(engine: Engine) -> (SocketAddr, Arc<tokio::sync::Notify>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Arc::new(tokio::sync::Notify::new());
    let stopped = Arc::clone(&stop);
    tokio::spawn(
        Server::builder()
            .add_service(ExecutionServiceServer::new(engine.clone()))
            .add_service(ActorServiceServer::new(engine))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async move {
                stopped.notified().await
            }),
    );
    (addr, stop)
}

/// The grace every test driver gets, and the most `run` may take past it.
const GRACE: Duration = Duration::from_secs(5);
const MARGIN: Duration = Duration::from_secs(2);

/// Wait for a running driver to return, failing the test if it takes longer
/// than `limit`: a shutdown that hangs is a failure, not something to wait
/// out and ignore.
async fn stops_within(running: tokio::task::JoinHandle<Result<()>>, limit: Duration) {
    match tokio::time::timeout(limit, running).await {
        Ok(joined) => joined.expect("run panicked").expect("run failed"),
        Err(_) => panic!("run did not return within {limit:?}"),
    }
}

/// Poll until `done` holds, for up to ten seconds.
async fn wait_for(done: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Retries quick enough for a test to watch several of them.
fn quick() -> CompletionRetryConfig {
    CompletionRetryConfig::default()
        .with_max_attempts(5)
        .with_backoff(Duration::from_millis(10), Duration::from_millis(40))
        .with_budget(Duration::from_secs(10))
        .with_shutdown_grace(GRACE)
}

fn task(task_id: &str, token: &str) -> PollTaskExecutionResponse {
    PollTaskExecutionResponse {
        workflow_id: "wf-1".into(),
        execution_id: "exec-1".into(),
        task_id: task_id.into(),
        task_type: "t".into(),
        task_queue: "default".into(),
        task_token: token.as_bytes().to_vec(),
        ..Default::default()
    }
}

fn succeeded(work: &TaskWork) -> TaskWorkResult {
    TaskWorkResult {
        rate_limit: Default::default(),
        usage: Default::default(),
        task_token: work.task.task_token.clone(),
        result: Ok(b"{}".to_vec()),
    }
}

struct TaskParts {
    driver: TaskDriver,
    work_rx: mpsc::Receiver<TaskWork>,
    result_tx: mpsc::Sender<TaskWorkResult>,
    /// Adds and removes session queues. Held so the driver does not see the
    /// binding go away.
    sessions: mpsc::UnboundedSender<SessionQueueChange>,
}

/// A task driver for `engine` with one poller, so the order of polls is the
/// order the script gives.
async fn task_driver(engine: &Engine, config: TaskDriverConfig) -> TaskParts {
    let addr = serve(engine.clone()).await;
    task_driver_at(addr, config).await
}

async fn task_driver_at(addr: SocketAddr, config: TaskDriverConfig) -> TaskParts {
    let (driver, work_rx, result_tx, sessions) = TaskDriver::new(TaskDriverConfig {
        server_url: format!("http://{addr}"),
        poller_count: 1,
        poll_timeout: Duration::from_secs(1),
        ..config
    })
    .await
    .unwrap();
    TaskParts {
        driver: driver.with_completion_retry(quick()),
        work_rx,
        result_tx,
        sessions,
    }
}

async fn next_work(work_rx: &mut mpsc::Receiver<TaskWork>) -> TaskWork {
    tokio::time::timeout(Duration::from_secs(5), work_rx.recv())
        .await
        .expect("a task handed over")
        .expect("the driver is running")
}

/// A completion the engine could not take is sent again, with the token from
/// the poll every time, until it lands.
#[tokio::test]
async fn a_task_completion_is_retried_on_unavailable_with_the_same_token() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.tasks.push_back(task("t-1", "tok-1"));
        script.answers = VecDeque::from([Code::Unavailable, Code::Unavailable]);
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let work = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&work)).await.unwrap();
    wait_for(|| engine.completes().len() >= 3).await;

    assert_eq!(engine.completes(), vec![b"tok-1".to_vec(); 3]);
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
    assert_eq!(engine.completes().len(), 3, "sent again after it landed");
}

/// A report the engine refuses for good — from an attempt it no longer runs,
/// for a token it does not know, malformed, or not this worker's to send —
/// is sent once: another attempt would get the same answer. The engine
/// answered, so the connection is not blamed. Once nothing answers at all,
/// it is: the same breaker check then comes out the other way.
#[tokio::test]
async fn a_final_refusal_of_a_task_report_is_not_retried_and_does_not_trip_the_breaker() {
    let refusals = [
        Code::FailedPrecondition,
        Code::NotFound,
        Code::InvalidArgument,
        Code::PermissionDenied,
    ];
    let engine = Engine::default();
    {
        let mut script = engine.script();
        for i in 0..=refusals.len() {
            script
                .tasks
                .push_back(task(&format!("t-{i}"), &format!("tok-{i}")));
        }
        script.answers = VecDeque::from(refusals);
    }
    let (addr, stop) = serve_until_stopped(engine.clone()).await;
    let mut parts = task_driver_at(addr, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let channel_manager = Arc::clone(&parts.driver.channel_manager);
    let mut driver = parts
        .driver
        .with_completion_retry(quick().with_shutdown_grace(Duration::from_secs(1)));
    let running = tokio::spawn(async move { driver.run().await });

    // Completions and failure reports in turn, each answered with the next
    // refusal.
    for i in 0..refusals.len() {
        let work = next_work(&mut parts.work_rx).await;
        let result = if i % 2 == 0 {
            succeeded(&work)
        } else {
            TaskWorkResult {
                rate_limit: Default::default(),
                usage: Default::default(),
                task_token: work.task.task_token.clone(),
                result: Err(crate::Error::internal("the handler failed")),
            }
        };
        parts.result_tx.send(result).await.unwrap();
        wait_for(|| engine.completes().len() + engine.fails().len() == i + 1).await;
    }
    let last = next_work(&mut parts.work_rx).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(
        engine.completes(),
        vec![b"tok-0".to_vec(), b"tok-2".to_vec()]
    );
    assert_eq!(engine.fails(), vec![b"tok-1".to_vec(), b"tok-3".to_vec()]);
    assert!(
        !channel_manager.is_cooling_off(),
        "an engine that answered tripped the breaker"
    );

    // Once nothing answers at all, the connection is to blame.
    stop.notify_one();
    tokio::time::sleep(Duration::from_millis(200)).await;
    parts.result_tx.send(succeeded(&last)).await.unwrap();
    wait_for(|| channel_manager.is_cooling_off()).await;
    assert!(
        channel_manager.is_cooling_off(),
        "a server that was gone did not trip the breaker"
    );

    handle.shutdown();
    stops_within(running, Duration::from_secs(1) + MARGIN).await;
}

/// A completion the engine is slow to answer holds up neither the next
/// result nor the hand-off of a task polled meanwhile.
#[tokio::test]
async fn a_slow_task_completion_holds_up_neither_other_results_nor_new_tasks() {
    let engine = Engine::default();
    let slow = Arc::new(Semaphore::new(0));
    let polls = Arc::new(Semaphore::new(2));
    {
        let mut script = engine.script();
        script.tasks.push_back(task("t-slow", "tok-slow"));
        script.tasks.push_back(task("t-fast", "tok-fast"));
        script.tasks.push_back(task("t-next", "tok-next"));
        script.slow = Some((b"tok-slow".to_vec(), Arc::clone(&slow)));
        script.poll_gate = Some(Arc::clone(&polls));
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let slow_work = next_work(&mut parts.work_rx).await;
    let fast_work = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&slow_work)).await.unwrap();
    wait_for(|| engine.completes().len() == 1).await;

    parts.result_tx.send(succeeded(&fast_work)).await.unwrap();
    wait_for(|| engine.completes().len() == 2).await;
    assert_eq!(
        engine.completes(),
        vec![b"tok-slow".to_vec(), b"tok-fast".to_vec()],
        "the second result waited on the first completion"
    );

    polls.add_permits(1);
    let next = tokio::time::timeout(Duration::from_secs(3), parts.work_rx.recv())
        .await
        .expect("a task polled meanwhile waited on the slow completion")
        .unwrap();
    assert_eq!(next.task.task_id, "t-next");

    // Let everything through and answer the last task, so the shutdown has
    // nothing to wait for and does not sit out the grace.
    slow.close();
    polls.close();
    parts.result_tx.send(succeeded(&next)).await.unwrap();
    wait_for(|| engine.completes().len() == 3).await;
    handle.shutdown();
    stops_within(running, Duration::from_secs(2)).await;
}

/// With every slot taken by a report still being sent, the driver takes no
/// further result and hands over no further task, and a task counts as
/// finished only once its report has landed.
#[tokio::test]
async fn task_completions_in_flight_are_capped_and_counted_when_they_land() {
    let engine = Engine::default();
    let gate = Arc::new(Semaphore::new(0));
    {
        let mut script = engine.script();
        script.tasks.push_back(task("t-1", "tok-1"));
        script.tasks.push_back(task("t-2", "tok-2"));
        script.gate = Some(Arc::clone(&gate));
    }
    let metrics = Metrics::new();
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 1,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver.with_metrics(Arc::clone(&metrics));
    let running = tokio::spawn(async move { driver.run().await });

    let first = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&first)).await.unwrap();
    wait_for(|| engine.completes().len() == 1).await;
    // With the slot taken, a result the SDK hands back waits in the channel,
    // as the next task waits in the pollers'.
    let early = TaskWorkResult {
        rate_limit: Default::default(),
        usage: Default::default(),
        task_token: b"tok-early".to_vec(),
        result: Ok(b"{}".to_vec()),
    };
    parts.result_tx.send(early).await.unwrap();
    let held = tokio::time::timeout(Duration::from_millis(300), parts.work_rx.recv()).await;

    assert!(held.is_err(), "a task was handed over with no slot free");
    assert_eq!(engine.completes().len(), 1, "a second report was taken");
    assert_eq!(
        metrics.snapshot().tasks_completed,
        0,
        "counted before its report landed"
    );

    gate.add_permits(3);
    let second = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&second)).await.unwrap();
    wait_for(|| metrics.snapshot().tasks_completed == 3).await;
    assert_eq!(
        engine.completes(),
        vec![b"tok-1".to_vec(), b"tok-early".to_vec(), b"tok-2".to_vec()]
    );
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A task a poll brings back after shutdown was asked for is handed over,
/// and its completion sent, before the driver stops — well within the
/// grace, since nothing else is left to wait for.
#[tokio::test]
async fn a_task_polled_during_shutdown_is_run_and_completed() {
    let engine = Engine::default();
    let polls = Arc::new(Semaphore::new(0));
    {
        let mut script = engine.script();
        script.tasks.push_back(task("t-late", "tok-late"));
        script.poll_gate = Some(Arc::clone(&polls));
        // An engine that would end the poll at the shutdown never lets it
        // bring anything back; one before 0.5.0 does.
        script.old_engine = true;
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    wait_for(|| engine.script().polls_started >= 1).await;
    handle.shutdown();
    let asked = Instant::now();
    tokio::time::sleep(Duration::from_millis(100)).await;
    polls.add_permits(1);

    let work = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&work)).await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), running)
        .await
        .expect("the driver stops")
        .unwrap()
        .unwrap();

    assert_eq!(engine.completes(), vec![b"tok-late".to_vec()]);
    assert!(
        asked.elapsed() < Duration::from_secs(4),
        "waited out the grace: {:?}",
        asked.elapsed()
    );
    assert_eq!(
        engine.script().polls_started,
        1,
        "polled again after shutdown"
    );
}

/// An actor operation's completion the engine could not take is sent again
/// until it lands; one the engine answers with `success: false` is not.
#[tokio::test]
async fn an_actor_completion_is_retried_on_unavailable_and_success_false_is_final() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        let operation = |id: &str| ActorOperation {
            operation_id: id.into(),
            execution_id: format!("{id}-exec"),
            actor_name: "Cart".into(),
            key: "k".into(),
            operation: "add".into(),
            ..Default::default()
        };
        script.operations = vec![operation("op-retry"), operation("op-unknown")];
        script.actor_answers.insert(
            "op-retry".into(),
            VecDeque::from([Err(Code::Unavailable), Err(Code::Unavailable), Ok(true)]),
        );
        script
            .actor_answers
            .insert("op-unknown".into(), VecDeque::from([Ok(false)]));
    }
    let addr = serve(engine.clone()).await;
    let (driver, mut work_rx, result_tx, _events) = ActorDriver::new(ActorDriverConfig {
        server_url: format!("http://{addr}"),
        poller_count: 1,
        poll_timeout: Duration::from_secs(1),
        enable_heartbeat: false,
        ..ActorDriverConfig::default()
    })
    .await
    .unwrap();
    let mut driver = driver.with_completion_retry(quick());
    let running = tokio::spawn(async move { driver.run().await });

    for _ in 0..2 {
        let work = tokio::time::timeout(Duration::from_secs(5), work_rx.recv())
            .await
            .expect("an operation handed over")
            .unwrap();
        result_tx
            .send(ActorWorkResult {
                operation_id: work.operation.operation_id.clone(),
                execution_id: work.operation.execution_id.clone(),
                result: Ok(b"{}".to_vec()),
            })
            .await
            .unwrap();
    }
    wait_for(|| engine.actor_calls("op-retry") >= 3 && engine.actor_calls("op-unknown") >= 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    assert_eq!(engine.actor_calls("op-retry"), 3);
    assert_eq!(
        engine.actor_calls("op-unknown"),
        1,
        "success:false was retried"
    );
    // A binding that lets go of both channels has gone; the driver stops.
    drop(result_tx);
    drop(work_rx);
    stops_within(running, MARGIN).await;
}

fn actor_operation(id: &str) -> ActorOperation {
    ActorOperation {
        operation_id: id.into(),
        execution_id: format!("{id}-exec"),
        actor_name: "Cart".into(),
        key: "k".into(),
        operation: "add".into(),
        ..Default::default()
    }
}

async fn actor_driver(
    engine: &Engine,
    config: ActorDriverConfig,
) -> (
    ActorDriver,
    mpsc::Receiver<crate::worker::ActorWork>,
    mpsc::Sender<ActorWorkResult>,
) {
    let addr = serve(engine.clone()).await;
    let (driver, work_rx, result_tx, _events) = ActorDriver::new(ActorDriverConfig {
        server_url: format!("http://{addr}"),
        poller_count: 1,
        poll_timeout: Duration::from_secs(1),
        ..config
    })
    .await
    .unwrap();
    (driver.with_completion_retry(quick()), work_rx, result_tx)
}

/// A failed operation is reported with the type the language SDK gave it,
/// or core's own code for an error of core's; every report says how long the
/// operation ran.
#[tokio::test]
async fn an_actor_failure_is_reported_with_its_type_and_duration() {
    let engine = Engine::default();
    engine.script().operations = vec![
        actor_operation("op-typed"),
        actor_operation("op-core"),
        actor_operation("op-ok"),
    ];
    let (mut driver, mut work_rx, result_tx) = actor_driver(
        &engine,
        ActorDriverConfig {
            enable_heartbeat: false,
            ..ActorDriverConfig::default()
        },
    )
    .await;
    let handle = driver.shutdown_handle();
    let running = tokio::spawn(async move { driver.run().await });

    for _ in 0..3 {
        let work = tokio::time::timeout(Duration::from_secs(5), work_rx.recv())
            .await
            .expect("an operation handed over")
            .unwrap();
        let operation = work.operation;
        tokio::time::sleep(Duration::from_millis(50)).await;
        let result = match operation.operation_id.as_str() {
            "op-typed" => Err(crate::TaskFailure::new("out of stock")
                .with_type("OutOfStock")
                .into()),
            "op-core" => Err(Error::Timeout {
                operation: "the store".into(),
            }),
            _ => Ok(b"{}".to_vec()),
        };
        result_tx
            .send(ActorWorkResult {
                operation_id: operation.operation_id,
                execution_id: operation.execution_id,
                result,
            })
            .await
            .unwrap();
    }
    wait_for(|| engine.script().actor_completions.len() >= 3).await;
    let completions: HashMap<String, CompleteActorOperationRequest> = engine
        .script()
        .actor_completions
        .iter()
        .map(|done| (done.operation_id.clone(), done.clone()))
        .collect();
    let typed = &completions["op-typed"];
    assert_eq!(typed.error_code, "OutOfStock");
    assert_eq!(typed.error_message, "out of stock");
    assert_eq!(completions["op-core"].error_code, "TIMEOUT");
    assert_eq!(completions["op-ok"].error_code, "");
    for done in completions.values() {
        assert!(
            done.duration_ms >= 50,
            "{}: {}ms",
            done.operation_id,
            done.duration_ms
        );
    }

    // The handle stops the driver while it runs.
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// The next operation the actor driver hands over.
async fn next_operation(work_rx: &mut mpsc::Receiver<crate::worker::ActorWork>) -> ActorOperation {
    tokio::time::timeout(Duration::from_secs(5), work_rx.recv())
        .await
        .expect("an operation handed over")
        .expect("the driver is running")
        .operation
}

/// The actor driver claims no more operations than it can run at once, and
/// claims the next once one is reported.
#[tokio::test]
async fn an_actor_driver_claims_no_more_operations_than_it_can_run() {
    let engine = Engine::default();
    engine.script().operations = (0..5)
        .map(|n| actor_operation(&format!("op-{n}")))
        .collect();
    let (mut driver, mut work_rx, result_tx) = actor_driver(
        &engine,
        ActorDriverConfig {
            enable_heartbeat: false,
            max_concurrent_executions: 2,
            ..ActorDriverConfig::default()
        },
    )
    .await;
    let handle = driver.shutdown_handle();
    let running = tokio::spawn(async move { driver.run().await });

    let first = next_operation(&mut work_rx).await;
    next_operation(&mut work_rx).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        engine.script().operations.len(),
        3,
        "claimed beyond its limit"
    );

    result_tx
        .send(ActorWorkResult {
            operation_id: first.operation_id,
            execution_id: first.execution_id,
            result: Ok(b"{}".to_vec()),
        })
        .await
        .unwrap();
    assert_eq!(next_operation(&mut work_rx).await.operation_id, "op-2");

    handle.shutdown();
    drop(result_tx);
    stops_within(running, GRACE + MARGIN).await;
}

/// An actor driver that shares the worker's budget claims no more than the
/// budget holds, whatever its own limit.
#[tokio::test]
async fn an_actor_driver_sharing_a_budget_claims_no_more_than_the_budget_allows() {
    let engine = Engine::default();
    engine.script().operations = (0..6)
        .map(|n| actor_operation(&format!("op-{n}")))
        .collect();
    // Four units, and each operation takes two: room for two operations, of
    // the ten the driver's own limit allows.
    let budget = crate::worker::governor::SharedBudget::new(4);
    let (mut driver, mut work_rx, _result_tx) = actor_driver(
        &engine,
        ActorDriverConfig {
            enable_heartbeat: false,
            max_concurrent_executions: 10,
            budget_share: Some(budget.share(2)),
            ..ActorDriverConfig::default()
        },
    )
    .await;
    let handle = driver.shutdown_handle();
    let running = tokio::spawn(async move { driver.run().await });

    next_operation(&mut work_rx).await;
    next_operation(&mut work_rx).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        engine.script().operations.len(),
        4,
        "claimed beyond the budget"
    );
    assert_eq!(budget.available(), 0);

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A poll of a driver sharing the budget takes extra credits for a batch only
/// while that leaves the other drivers' polls their units: here never, so
/// every poll asks for one operation, and each still gets one.
#[tokio::test]
async fn an_actor_batch_leaves_the_other_drivers_polls_their_units() {
    let engine = Engine::default();
    engine.script().operations = (0..4)
        .map(|n| actor_operation(&format!("op-{n}")))
        .collect();
    // Six units, five kept for the other drivers' polls: a poll's first
    // credit leaves at most five free, and an extra would leave four.
    let budget = crate::worker::governor::SharedBudget::new(6);
    let (mut driver, mut work_rx, _result_tx) = actor_driver(
        &engine,
        ActorDriverConfig {
            enable_heartbeat: false,
            budget_share: Some(budget.share(1).reserving(5)),
            ..ActorDriverConfig::default()
        },
    )
    .await;
    let handle = driver.shutdown_handle();
    let running = tokio::spawn(async move { driver.run().await });

    for _ in 0..4 {
        next_operation(&mut work_rx).await;
    }
    let asked = engine.script().actor_polls_asked.clone();
    assert!(asked.len() >= 4, "{asked:?}");
    assert!(
        asked.iter().all(|&n| n == 1),
        "a batch took the other drivers' units: {asked:?}"
    );

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Shut down, the actor driver stops polling but still reports the result of
/// an operation it handed over, within the grace; with nothing outstanding it
/// stops at once.
#[tokio::test]
async fn a_shut_down_actor_driver_reports_what_it_handed_over() {
    let engine = Engine::default();
    engine.script().operations = vec![actor_operation("op-1")];
    let (driver, mut work_rx, result_tx) = actor_driver(
        &engine,
        ActorDriverConfig {
            enable_heartbeat: false,
            ..ActorDriverConfig::default()
        },
    )
    .await;
    let mut driver =
        driver.with_completion_retry(quick().with_shutdown_grace(Duration::from_secs(3)));
    let handle = driver.shutdown_handle();
    let running = tokio::spawn(async move { driver.run().await });
    let work = tokio::time::timeout(Duration::from_secs(5), work_rx.recv())
        .await
        .expect("an operation handed over")
        .unwrap();

    handle.shutdown();
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !running.is_finished(),
        "stopped with an operation outstanding"
    );
    result_tx
        .send(ActorWorkResult {
            operation_id: work.operation.operation_id,
            execution_id: work.operation.execution_id,
            result: Ok(b"{}".to_vec()),
        })
        .await
        .unwrap();
    let asked = Instant::now();
    stops_within(running, Duration::from_secs(3)).await;
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "waited out the grace"
    );
    assert_eq!(engine.actor_calls("op-1"), 1, "the result was not reported");

    // Idle, it stops at once.
    let (driver, _work_rx, _result_tx) = actor_driver(
        &engine,
        ActorDriverConfig {
            enable_heartbeat: false,
            ..ActorDriverConfig::default()
        },
    )
    .await;
    let mut driver =
        driver.with_completion_retry(quick().with_shutdown_grace(Duration::from_secs(3)));
    let handle = driver.shutdown_handle();
    let running = tokio::spawn(async move { driver.run().await });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let asked = Instant::now();
    handle.shutdown();
    stops_within(running, Duration::from_secs(3)).await;
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "an idle driver waited out the grace"
    );
}

/// Heartbeats name the registration the driver was started with until the
/// handle replaces it, and the new one after.
#[tokio::test]
async fn actor_heartbeats_name_the_current_registration() {
    let engine = Engine::default();
    let (mut driver, _work_rx, _result_tx) = actor_driver(
        &engine,
        ActorDriverConfig {
            heartbeat_interval: Duration::from_millis(50),
            registration_id: Some("reg-1".into()),
            ..ActorDriverConfig::default()
        },
    )
    .await;
    let registration = driver.registration_handle();
    let handle = driver.shutdown_handle();
    let running = tokio::spawn(async move { driver.run().await });

    wait_for(|| !engine.script().actor_heartbeat_registrations.is_empty()).await;
    registration.set("reg-2");
    let seen = engine.script().actor_heartbeat_registrations.len();
    wait_for(|| engine.script().actor_heartbeat_registrations.len() > seen + 1).await;

    let names = engine.script().actor_heartbeat_registrations.clone();
    assert_eq!(names[0], "reg-1");
    assert_eq!(names.last().unwrap(), "reg-2", "{names:?}");
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A language SDK that lets go of both its channels without a shutdown has
/// gone: the driver stops promptly rather than running on for nobody.
#[tokio::test]
async fn a_task_driver_whose_sdk_is_gone_stops_promptly() {
    let engine = Engine::default();
    let parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });
    tokio::time::sleep(Duration::from_millis(200)).await;

    drop(parts.work_rx);
    drop(parts.result_tx);
    stops_within(running, MARGIN).await;
}

/// The run loop keeps a place in the work channel reserved for the next
/// polled task. That must not leave the workflow driver's eager tasks, which
/// are offered without waiting, with no room: with one execution allowed,
/// an idle driver still takes an eager task at once.
#[tokio::test]
async fn an_idle_driver_with_one_execution_still_takes_an_eager_task() {
    let engine = Engine::default();
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 1,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let injector = parts.driver.clone_work_sender();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });
    // Long enough for the loop to have reserved its place.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let eager = proto_task_to_task_work(task("t-eager", "tok-eager"), "default", None);
    assert!(
        injector.try_send(eager).is_ok(),
        "no room for an eager task in an idle driver"
    );
    let work = next_work(&mut parts.work_rx).await;
    assert_eq!(work.task.task_id, "t-eager");

    parts.result_tx.send(succeeded(&work)).await.unwrap();
    wait_for(|| engine.completes().len() == 1).await;
    assert_eq!(engine.completes(), vec![b"tok-eager".to_vec()]);
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A report the engine keeps failing to apply is retried to the end of its
/// attempts and then given up on, and its slot is freed: with one slot, the
/// next task is still taken and reported.
#[tokio::test]
async fn a_task_report_that_keeps_failing_is_given_up_on_and_frees_its_slot() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.tasks.push_back(task("t-stuck", "tok-stuck"));
        script.tasks.push_back(task("t-after", "tok-after"));
        script.always = Some(Code::Internal);
    }
    let metrics = Metrics::new();
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 1,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver.with_metrics(Arc::clone(&metrics));
    let running = tokio::spawn(async move { driver.run().await });

    let stuck = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&stuck)).await.unwrap();
    wait_for(|| metrics.snapshot().tasks_completed == 1).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        engine.completes(),
        vec![b"tok-stuck".to_vec(); 5],
        "not retried to the end of its attempts, or retried past it"
    );

    engine.script().always = None;
    let after = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&after)).await.unwrap();
    wait_for(|| engine.completes().len() == 6).await;
    assert_eq!(engine.completes()[5], b"tok-after".to_vec());
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// What each log line recorded: its message and its fields, by name.
#[derive(Clone, Default)]
struct Captured(Arc<StdMutex<Vec<HashMap<String, String>>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Captured {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        struct Fields(HashMap<String, String>);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0
                    .insert(field.name().to_string(), format!("{value:?}"));
            }
            fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
                self.0.insert(field.name().to_string(), value.to_string());
            }
        }
        let mut fields = Fields(HashMap::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
}

impl Captured {
    /// The fields of the first line whose message starts with `message`.
    fn line(&self, message: &str) -> HashMap<String, String> {
        self.0
            .lock()
            .unwrap()
            .iter()
            .find(|fields| {
                fields
                    .get("message")
                    .is_some_and(|m| m.starts_with(message))
            })
            .cloned()
            .unwrap_or_else(|| panic!("no line starting {message:?}"))
    }
}

/// A report's log lines name what it answers in fields of their own —
/// workflow and run for a workflow, task and workflow for a task — so that
/// a query on one of them finds every line about it. The task token is a
/// credential and appears in none of them.
#[tokio::test]
async fn report_log_lines_carry_their_ids_as_fields_and_never_the_token() {
    use tracing_subscriber::layer::SubscriberExt;
    let captured = Captured::default();
    let _logging =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(captured.clone()));

    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.tasks.push_back(task("t-1", "tok-secret"));
        script.answers = VecDeque::from([Code::Unavailable]);
    }
    let (addr, _stop) = serve_until_stopped(engine.clone()).await;
    let mut parts = task_driver_at(addr, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });
    let work = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&work)).await.unwrap();
    wait_for(|| engine.completes().len() == 2).await;
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;

    let task_line = captured.line("Task completion failed; sending it again");
    assert_eq!(task_line.get("task_id").map(String::as_str), Some("t-1"));
    assert_eq!(
        task_line.get("workflow_id").map(String::as_str),
        Some("wf-1")
    );

    // The scripted engine refuses workflow completions as unimplemented,
    // which is final: one attempt, one warning.
    let (shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    let completer = Completer {
        caller: Arc::new(Caller::from(&WorkflowDriverConfig::default())),
        channel_manager: Arc::new(ChannelManager::new(format!("http://{addr}"))),
        retry: quick(),
        shutdown: shutdown_rx,
        eager_task_injector: None,
        heartbeats: None,
        session: None,
    };
    completer
        .complete(
            "wf-9",
            "run-9",
            CompleteWorkflowExecutionRequest {
                task_token: b"tok-secret".to_vec(),
                ..Default::default()
            },
        )
        .await;
    drop(shutdown);
    let workflow_line = captured.line("Workflow completion refused");
    assert_eq!(
        workflow_line.get("workflow_id").map(String::as_str),
        Some("wf-9")
    );
    assert_eq!(
        workflow_line.get("run_id").map(String::as_str),
        Some("run-9")
    );

    for fields in captured.0.lock().unwrap().iter() {
        for (name, value) in fields {
            assert!(
                !value.contains("tok-secret"),
                "the token was logged, as {name}: {fields:?}"
            );
        }
    }
}

/// Shut down, a task driver tells the engine once, naming its namespace,
/// identity, this process, and its own queue with every session queue it
/// polls. The engine ends its open polls, so an idle driver stops at once
/// rather than after the grace. Every poll named the process.
#[tokio::test]
async fn a_task_driver_tells_the_engine_it_is_shutting_down_and_stops_at_once() {
    let engine = Engine::default();
    engine.script().poll_gate = Some(Arc::new(Semaphore::new(0)));
    let parts = task_driver(
        &engine,
        TaskDriverConfig {
            namespace: "ns-1".into(),
            identity: "task-worker".into(),
            task_queue: "q-1".into(),
            ..TaskDriverConfig::default()
        },
    )
    .await;
    parts
        .driver
        .add_session_queue("q-1__session__w".into())
        .await
        .unwrap();
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    wait_for(|| engine.script().polls_started >= 2).await;
    let asked = Instant::now();
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
    assert!(
        asked.elapsed() < Duration::from_secs(1),
        "an idle driver waited out the grace: {:?}",
        asked.elapsed()
    );

    let script = engine.script();
    assert_eq!(script.shutdowns.len(), 1, "told the engine once");
    let shutdown = &script.shutdowns[0];
    assert_eq!(shutdown.namespace, "ns-1");
    assert_eq!(shutdown.identity, "task-worker");
    assert_eq!(
        shutdown.worker_instance_id,
        crate::worker::lifecycle::worker_instance_id()
    );
    assert_eq!(shutdown.task_queues, vec!["q-1", "q-1__session__w"]);
    assert!(script.poll_instance_ids.len() >= 2);
    assert!(
        script
            .poll_instance_ids
            .iter()
            .all(|id| id == crate::worker::lifecycle::worker_instance_id()),
        "a poll did not name the process: {:?}",
        script.poll_instance_ids
    );
}

/// Polls the engine has had on `queue`.
fn polls_on(engine: &Engine, queue: &str) -> usize {
    engine
        .script()
        .poll_queues
        .iter()
        .filter(|polled| *polled == queue)
        .count()
}

/// Whether `queue` is still being polled: its poller has not ended, and the
/// engine keeps seeing polls on it.
async fn still_polled(engine: &Engine, driver_queues: &SessionQueues, queue: &str) -> bool {
    let before = polls_on(engine, queue);
    tokio::time::sleep(Duration::from_millis(300)).await;
    driver_queues.polled().iter().any(|polled| polled == queue) || polls_on(engine, queue) > before
}

const SESSION_QUEUE: &str = "q-1__session__w";

/// A session queue is polled from its first session's start to its last
/// session's end. All of a worker's sessions share one queue, so one session
/// ending must not stop the polling another still needs, and the last one
/// ending stops its poller rather than leaving it to poll until the worker
/// shuts down.
#[tokio::test]
async fn a_session_queue_is_polled_until_its_last_session_ends() {
    let engine = Engine::default();
    let parts = task_driver(
        &engine,
        TaskDriverConfig {
            task_queue: "q-1".into(),
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let queues = Arc::clone(&parts.driver.session_queues);
    let sessions = parts.sessions.clone();
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    sessions
        .send(SessionQueueChange::Add(SESSION_QUEUE.into()))
        .unwrap();
    sessions
        .send(SessionQueueChange::Add(SESSION_QUEUE.into()))
        .unwrap();
    wait_for(|| polls_on(&engine, SESSION_QUEUE) > 0).await;
    assert_eq!(queues.polled(), [SESSION_QUEUE], "one poller for the queue");

    sessions
        .send(SessionQueueChange::Remove(SESSION_QUEUE.into()))
        .unwrap();
    assert!(
        still_polled(&engine, &queues, SESSION_QUEUE).await,
        "one session ending stopped the polling the other needs"
    );

    sessions
        .send(SessionQueueChange::Remove(SESSION_QUEUE.into()))
        .unwrap();
    wait_for(|| queues.polled().is_empty()).await;
    assert!(queues.polled().is_empty(), "the poller did not stop");
    assert!(
        !still_polled(&engine, &queues, SESSION_QUEUE).await,
        "the queue was still polled after its last session ended"
    );

    // A new session on the worker polls the queue again.
    sessions
        .send(SessionQueueChange::Add(SESSION_QUEUE.into()))
        .unwrap();
    assert!(still_polled(&engine, &queues, SESSION_QUEUE).await);

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
    assert!(queues.polled().is_empty(), "shutdown left a session poller");
}

/// Removing a queue no session is on does nothing.
#[tokio::test]
async fn removing_a_queue_without_sessions_does_nothing() {
    let queues = SessionQueues::default();
    assert!(!queues.remove(SESSION_QUEUE));
    assert!(queues.add(SESSION_QUEUE).is_some());
    assert!(queues.add(SESSION_QUEUE).is_none());
    assert!(!queues.remove(SESSION_QUEUE));
    assert!(queues.remove(SESSION_QUEUE));
    assert!(!queues.remove(SESSION_QUEUE));
}

/// Against an engine before 0.5.0, which answers the shutdown UNIMPLEMENTED
/// and keeps the poll open, the driver waits out the grace and then stops
/// without an error.
#[tokio::test]
async fn a_task_driver_against_an_old_engine_stops_as_before() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.poll_gate = Some(Arc::new(Semaphore::new(0)));
        script.old_engine = true;
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    parts.driver = parts
        .driver
        .with_completion_retry(quick().with_shutdown_grace(Duration::from_millis(500)));
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    wait_for(|| engine.script().polls_started >= 1).await;
    let asked = Instant::now();
    handle.shutdown();
    stops_within(running, GRACE).await;
    assert!(asked.elapsed() >= Duration::from_millis(500));
    assert_eq!(engine.script().shutdowns.len(), 1);
}

/// A task failure is reported with the type its error was raised as and its
/// non-retryable mark, which the engine's retry decision reads. An error that
/// is only a message is still reported as a retryable `TaskExecutionError`.
#[tokio::test]
async fn a_task_failure_reports_its_type_and_non_retryable_mark() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.tasks.push_back(task("t-typed", "tok-typed"));
        script.tasks.push_back(task("t-final", "tok-final"));
        script.tasks.push_back(task("t-plain", "tok-plain"));
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let errors = [
        crate::Error::from(crate::TaskFailure::new("card declined").with_type("CardDeclined")),
        // Context added on the way does not hide what the task raised.
        crate::Error::WithContext {
            context: "charging".into(),
            source: Box::new(
                crate::TaskFailure::new("account closed")
                    .with_type("AccountClosed")
                    .with_non_retryable(true)
                    .into(),
            ),
        },
        crate::Error::internal("the handler failed"),
    ];
    for (i, error) in errors.into_iter().enumerate() {
        let work = next_work(&mut parts.work_rx).await;
        parts
            .result_tx
            .send(TaskWorkResult {
                rate_limit: Default::default(),
                usage: Default::default(),
                task_token: work.task.task_token.clone(),
                result: Err(error),
            })
            .await
            .unwrap();
        wait_for(|| engine.fails().len() == i + 1).await;
    }

    let reported: Vec<_> = engine
        .failures()
        .into_iter()
        .map(|f| (f.message, f.failure_type, f.non_retryable))
        .collect();
    assert_eq!(
        reported,
        vec![
            ("card declined".into(), "CardDeclined".into(), false),
            (
                "charging: account closed".into(),
                "AccountClosed".into(),
                true
            ),
            (
                "Internal SDK error: the handler failed".into(),
                "TaskExecutionError".into(),
                false
            ),
        ]
    );

    handle.shutdown();
    stops_within(running, Duration::from_secs(1) + MARGIN).await;
}

/// A task with a heartbeat timeout of `timeout_ms`.
fn heartbeating_task(task_id: &str, token: &str, timeout_ms: i32) -> PollTaskExecutionResponse {
    PollTaskExecutionResponse {
        heartbeat_timeout: Some(prost_types::Duration {
            seconds: 0,
            nanos: timeout_ms * 1_000_000,
        }),
        ..task(task_id, token)
    }
}

/// A task handed to the language SDK is heartbeated on its own while it runs,
/// at a third of its heartbeat timeout or less, though its code never asks —
/// and not once its result is sent. Its polls tell the engine so.
#[tokio::test]
async fn a_running_task_is_heartbeated_until_its_result_is_sent() {
    let engine = Engine::default();
    engine
        .script()
        .tasks
        .push_back(heartbeating_task("t-1", "tok-1", 900));
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let work = next_work(&mut parts.work_rx).await;
    let handed_at = Instant::now();
    // The task runs for three of its heartbeat timeouts.
    tokio::time::sleep(Duration::from_millis(2700)).await;
    let beats = engine.heartbeats("tok-1");
    assert!(
        beats.len() >= 7,
        "a running task was heartbeated {} times in three timeouts",
        beats.len()
    );
    let mut previous = handed_at;
    for (at, _) in &beats {
        assert!(
            at.duration_since(previous) < Duration::from_millis(600),
            "two heartbeats {:?} apart, with a 900ms heartbeat timeout",
            at.duration_since(previous)
        );
        previous = *at;
    }

    parts.result_tx.send(succeeded(&work)).await.unwrap();
    wait_for(|| engine.completes().len() == 1).await;
    // Heartbeats go on until the completion is answered, which is just
    // after it is recorded here.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let after_result = engine.heartbeats("tok-1").len();
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert_eq!(
        engine.heartbeats("tok-1").len(),
        after_result,
        "heartbeats went on after the result was sent"
    );
    assert!(
        engine
            .script()
            .poll_capabilities
            .iter()
            .all(|c| c.as_ref().is_some_and(|c| c.auto_heartbeat)),
        "a poll did not say its tasks are heartbeated"
    );

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// With auto-heartbeat off, the polls say nothing and a task is heartbeated
/// only when its code asks.
#[tokio::test]
async fn with_auto_heartbeat_off_only_the_tasks_own_heartbeats_are_sent() {
    let engine = Engine::default();
    engine
        .script()
        .tasks
        .push_back(heartbeating_task("t-1", "tok-1", 600));
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            auto_heartbeat: false,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let work = next_work(&mut parts.work_rx).await;
    tokio::time::sleep(Duration::from_millis(900)).await;
    assert!(
        engine.heartbeats("tok-1").is_empty(),
        "heartbeated on a timer"
    );
    work.heartbeat.record(Some(b"half".to_vec()));
    wait_for(|| engine.heartbeats("tok-1").len() == 1).await;
    assert_eq!(engine.heartbeats("tok-1")[0].1, b"half".to_vec());
    assert!(engine
        .script()
        .poll_capabilities
        .iter()
        .all(Option::is_none));

    parts.result_tx.send(succeeded(&work)).await.unwrap();
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Heartbeats the task's code records in a tight loop are folded into the
/// timed ones: one goes out at once, the rest wait for the next one due, which
/// carries the latest details; and a timed heartbeat after it keeps them.
#[tokio::test]
async fn a_tasks_own_heartbeats_are_coalesced_and_keep_their_details() {
    let engine = Engine::default();
    engine
        .script()
        .tasks
        .push_back(heartbeating_task("t-1", "tok-1", 1500));
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let work = next_work(&mut parts.work_rx).await;
    for i in 0..1000 {
        work.heartbeat.record(Some(format!("{i}").into_bytes()));
        if i % 100 == 0 {
            tokio::task::yield_now().await;
        }
    }
    // A period is 500ms: the first recorded goes at once, the rest with the
    // next due, and one more on the timer after that.
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let beats = engine.heartbeats("tok-1");
    assert!(
        (2..=4).contains(&beats.len()),
        "a thousand recorded heartbeats sent {} in two periods",
        beats.len()
    );
    assert_eq!(
        beats.last().map(|(_, d)| d.clone()),
        Some(b"999".to_vec()),
        "the latest details were not sent, or a timed heartbeat dropped them"
    );

    parts.result_tx.send(succeeded(&work)).await.unwrap();
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// The engine's answer asking a task to stop reaches the task's cancellation
/// token, and heartbeats go on while the task winds down.
#[tokio::test]
async fn a_cancel_request_in_a_heartbeat_answer_cancels_the_task() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script
            .tasks
            .push_back(heartbeating_task("t-1", "tok-1", 600));
        script.cancel_requested = true;
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let work = next_work(&mut parts.work_rx).await;
    let token = work.heartbeat.cancellation_token();
    tokio::time::timeout(Duration::from_secs(2), token.cancelled())
        .await
        .expect("the task was not told to stop");
    let seen = engine.heartbeats("tok-1").len();
    wait_for(|| engine.heartbeats("tok-1").len() > seen).await;
    assert!(
        engine.heartbeats("tok-1").len() > seen,
        "heartbeats stopped while the cancelled task was still running"
    );

    parts.result_tx.send(succeeded(&work)).await.unwrap();
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// An engine that no longer runs the attempt — it timed out, or finished
/// elsewhere — cancels the task, and its heartbeats stop.
#[tokio::test]
async fn an_attempt_the_engine_no_longer_runs_is_cancelled_and_not_heartbeated() {
    for code in [Code::FailedPrecondition, Code::NotFound] {
        let engine = Engine::default();
        {
            let mut script = engine.script();
            script
                .tasks
                .push_back(heartbeating_task("t-1", "tok-1", 600));
            script.heartbeat_error = Some(code);
        }
        let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
        let handle = parts.driver.shutdown_handle();
        let mut driver = parts.driver;
        let running = tokio::spawn(async move { driver.run().await });

        let work = next_work(&mut parts.work_rx).await;
        tokio::time::timeout(
            Duration::from_secs(2),
            work.heartbeat.cancellation_token().cancelled(),
        )
        .await
        .expect("the task was not told its attempt is gone");
        tokio::time::sleep(Duration::from_millis(700)).await;
        assert_eq!(
            engine.heartbeats("tok-1").len(),
            1,
            "heartbeated an attempt the engine answered {code:?} for"
        );

        parts.result_tx.send(succeeded(&work)).await.unwrap();
        handle.shutdown();
        stops_within(running, GRACE + MARGIN).await;
    }
}

/// A heartbeat that fails for a reason that may pass is not the end: the next
/// is sent on time.
#[tokio::test]
async fn a_failed_heartbeat_is_followed_by_the_next() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script
            .tasks
            .push_back(heartbeating_task("t-1", "tok-1", 600));
        script.heartbeat_error = Some(Code::Unavailable);
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let work = next_work(&mut parts.work_rx).await;
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert!(engine.heartbeats("tok-1").len() >= 3);
    assert!(!work.heartbeat.is_cancelled());

    parts.result_tx.send(succeeded(&work)).await.unwrap();
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A task with no heartbeat timeout — one from an engine that gives none —
/// is not heartbeated on a timer: nothing would enforce it.
#[tokio::test]
async fn a_task_with_no_heartbeat_timeout_is_not_heartbeated_on_a_timer() {
    let engine = Engine::default();
    engine.script().tasks.push_back(task("t-1", "tok-1"));
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let work = next_work(&mut parts.work_rx).await;
    assert_eq!(work.heartbeat.heartbeat_timeout(), None);
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(engine.heartbeats("tok-1").is_empty());
    work.heartbeat.record(None);
    wait_for(|| engine.heartbeats("tok-1").len() == 1).await;
    assert_eq!(engine.heartbeats("tok-1").len(), 1);

    parts.result_tx.send(succeeded(&work)).await.unwrap();
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Heartbeats stop when the driver stops, for a task whose result never came
/// back, and when the language SDK lets go of a task's work unanswered.
#[tokio::test]
async fn heartbeats_stop_with_the_driver_and_with_the_work() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script
            .tasks
            .push_back(heartbeating_task("t-1", "tok-1", 600));
        script
            .tasks
            .push_back(heartbeating_task("t-2", "tok-2", 600));
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts
        .driver
        .with_completion_retry(quick().with_shutdown_grace(Duration::from_millis(300)));
    let running = tokio::spawn(async move { driver.run().await });

    let kept = next_work(&mut parts.work_rx).await;
    let dropped = next_work(&mut parts.work_rx).await;
    wait_for(|| !engine.heartbeats("tok-2").is_empty()).await;
    drop(dropped);
    // Let go of with no result, a task is heartbeated a short grace longer,
    // for a result that may still be on its way, and then not at all.
    tokio::time::sleep(Duration::from_millis(2300)).await;
    let after_drop = engine.heartbeats("tok-2").len();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        engine.heartbeats("tok-2").len(),
        after_drop,
        "a task the language SDK let go of is still heartbeated"
    );
    assert!(engine.heartbeats("tok-1").len() >= 2);

    handle.shutdown();
    stops_within(running, Duration::from_millis(300) + MARGIN).await;
    assert!(kept.heartbeat.is_finished());
    let after_stop = engine.heartbeats("tok-1").len();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        engine.heartbeats("tok-1").len(),
        after_stop,
        "heartbeats went on after the driver stopped"
    );
}

/// Tasks the engine hands back with a workflow completion join the task
/// driver's heartbeats when the workflow driver was given the task driver's
/// injector, and the completion tells the engine they will; given a bare work
/// channel, nothing heartbeats them and the completion says nothing.
#[tokio::test]
async fn eager_tasks_join_the_task_drivers_heartbeats_and_say_so() {
    let engine = Engine::default();
    engine.script().workflow_eager = Some(vec![heartbeating_task("t-e", "tok-e", 600)]);
    let (addr, _stop) = serve_until_stopped(engine.clone()).await;
    let mut parts = task_driver_at(addr, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let injectors = [
        parts.driver.eager_task_injector(),
        EagerTaskInjector::from(parts.driver.clone_work_sender()),
    ];
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });
    // Long enough for the loop to have reserved its place.
    tokio::time::sleep(Duration::from_millis(200)).await;

    for (i, injector) in injectors.into_iter().enumerate() {
        let (_shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
        let completer = Completer {
            caller: Arc::new(Caller::from(&WorkflowDriverConfig::default())),
            channel_manager: Arc::new(ChannelManager::new(format!("http://{addr}"))),
            retry: quick(),
            shutdown: shutdown_rx,
            eager_task_injector: Some(EagerTasks {
                sender: injector.sender,
                heartbeats: injector.heartbeats,
                credits: injector.credits,
                default_queue: "default".into(),
                handed: injector.handed,
            }),
            heartbeats: None,
            session: None,
        };
        completer
            .send(Report::Complete {
                workflow_id: "wf-1".into(),
                run_id: "run-1".into(),
                token: format!("activation-{i}").into_bytes(),
                stream_entry_id: String::new(),
                commands: vec![],
                query_results: vec![],
                update_results: vec![],
            })
            .await;
        if i == 0 {
            let work = next_work(&mut parts.work_rx).await;
            assert_eq!(work.task.task_id, "t-e");
            wait_for(|| engine.heartbeats("tok-e").len() >= 2).await;
            assert!(
                engine.heartbeats("tok-e").len() >= 2,
                "an eager task was not heartbeated"
            );
            parts.result_tx.send(succeeded(&work)).await.unwrap();
            engine.script().workflow_eager = Some(vec![]);
        }
    }
    assert_eq!(
        engine.script().eager_capabilities,
        vec![
            Some(TaskCapabilities {
                auto_heartbeat: true,
                ..Default::default()
            }),
            None
        ]
    );

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A task the engine handed back eagerly with a workflow completion is
/// outstanding like a polled one: a driver asked to stop waits for its
/// result and sends it, rather than stopping as if nothing were running.
#[tokio::test]
async fn a_stopping_driver_reports_an_eager_task_that_finishes_in_its_grace() {
    let engine = Engine::default();
    engine.script().workflow_eager = Some(vec![heartbeating_task("t-e", "tok-e", 600)]);
    let (addr, _stop) = serve_until_stopped(engine.clone()).await;
    let mut parts = task_driver_at(addr, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let injector = parts.driver.eager_task_injector();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (_shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    let completer = Completer {
        caller: Arc::new(Caller::from(&WorkflowDriverConfig::default())),
        channel_manager: Arc::new(ChannelManager::new(format!("http://{addr}"))),
        retry: quick(),
        shutdown: shutdown_rx,
        eager_task_injector: Some(EagerTasks {
            sender: injector.sender,
            heartbeats: injector.heartbeats,
            credits: injector.credits,
            default_queue: "default".into(),
            handed: injector.handed,
        }),
        heartbeats: None,
        session: None,
    };
    completer
        .send(Report::Complete {
            workflow_id: "wf-1".into(),
            run_id: "run-1".into(),
            token: b"activation-1".to_vec(),
            stream_entry_id: String::new(),
            commands: vec![],
            query_results: vec![],
            update_results: vec![],
        })
        .await;
    let work = next_work(&mut parts.work_rx).await;
    assert_eq!(work.task.task_id, "t-e");

    // Asked to stop while the eager task runs; it finishes within the grace.
    handle.shutdown();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!running.is_finished(), "stopped with an eager task running");
    parts.result_tx.send(succeeded(&work)).await.unwrap();
    stops_within(running, GRACE + MARGIN).await;
    assert_eq!(engine.completes(), vec![b"tok-e".to_vec()]);
}

/// A task the engine hands back with a workflow completion is counted as a
/// polled one is: in the wire metrics' tasks and input bytes once it reaches
/// the language, and in progress until its report is sent.
#[tokio::test]
async fn an_eager_task_is_counted_as_a_polled_one_is() {
    let engine = Engine::default();
    let mut eager = heartbeating_task("t-e", "tok-e", 600);
    eager.input = b"\"order\"".to_vec();
    engine.script().workflow_eager = Some(vec![eager]);
    let (addr, _stop) = serve_until_stopped(engine.clone()).await;
    let wire = crate::observability::WireMetrics::new();
    let mut parts = task_driver_at(
        addr,
        TaskDriverConfig {
            wire: Arc::clone(&wire),
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let metrics = Metrics::new();
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver.with_metrics(Arc::clone(&metrics));
    let injector = driver.eager_task_injector();
    let running = tokio::spawn(async move { driver.run().await });
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (_shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    let completer = Completer {
        caller: Arc::new(Caller::from(&WorkflowDriverConfig::default())),
        channel_manager: Arc::new(ChannelManager::new(format!("http://{addr}"))),
        retry: quick(),
        shutdown: shutdown_rx,
        eager_task_injector: Some(EagerTasks {
            sender: injector.sender,
            heartbeats: injector.heartbeats,
            credits: injector.credits,
            default_queue: "default".into(),
            handed: injector.handed,
        }),
        heartbeats: None,
        session: None,
    };
    completer
        .send(Report::Complete {
            workflow_id: "wf-1".into(),
            run_id: "run-1".into(),
            token: b"activation-1".to_vec(),
            stream_entry_id: String::new(),
            commands: vec![],
            query_results: vec![],
            update_results: vec![],
        })
        .await;
    let work = next_work(&mut parts.work_rx).await;
    assert_eq!(work.task.task_id, "t-e");
    let counted = wire.snapshot().work;
    assert_eq!((counted.tasks, counted.task_input_bytes), (1, 7));
    assert_eq!(metrics.snapshot().tasks_in_progress, 1);

    parts.result_tx.send(succeeded(&work)).await.unwrap();
    wait_for(|| engine.completes().len() == 1).await;
    wait_for(|| metrics.snapshot().tasks_completed == 1).await;
    assert_eq!(metrics.snapshot().tasks_in_progress, 0);
    assert_eq!(wire.snapshot().work.task_reports, 1);
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A completion offers the engine one slot for each task it schedules, as
/// many as the task driver has credits free: slots the engine hands no task
/// back for are free again for the next completion, and a task it hands back
/// keeps its slot until it is done.
#[tokio::test]
async fn a_completion_offers_the_task_slots_that_are_free() {
    let engine = Engine::default();
    engine.script().workflow_eager = Some(vec![]);
    let (addr, _stop) = serve_until_stopped(engine.clone()).await;
    let mut parts = task_driver_at(
        addr,
        TaskDriverConfig {
            max_concurrent_executions: 3,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let injector = parts.driver.eager_task_injector();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });
    // Long enough for the loop to have reserved its place.
    tokio::time::sleep(Duration::from_millis(200)).await;

    let (_shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
    let completer = Completer {
        caller: Arc::new(Caller::from(&WorkflowDriverConfig::default())),
        channel_manager: Arc::new(ChannelManager::new(format!("http://{addr}"))),
        retry: quick(),
        shutdown: shutdown_rx,
        eager_task_injector: Some(EagerTasks {
            sender: injector.sender,
            heartbeats: injector.heartbeats,
            credits: injector.credits,
            default_queue: "default".into(),
            handed: injector.handed,
        }),
        heartbeats: None,
        session: None,
    };
    let schedule = |n: usize| -> Vec<Command> {
        (0..n)
            .map(|i| Command {
                command_type: CommandType::ScheduleTask as i32,
                attributes: Some(command::Attributes::ScheduleTask(
                    ScheduleTaskCommandAttributes {
                        task_id: format!("t-{i}"),
                        task_type: "work".into(),
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })
            .collect()
    };
    let complete = |i: usize, scheduled: usize| {
        completer.send(Report::Complete {
            workflow_id: "wf-1".into(),
            run_id: "run-1".into(),
            token: format!("activation-{i}").into_bytes(),
            stream_entry_id: String::new(),
            commands: schedule(scheduled),
            query_results: vec![],
            update_results: vec![],
        })
    };

    // Nothing scheduled: nothing offered.
    complete(0, 0).await;
    // Five scheduled, three credits free: three offered, and given back when
    // the engine hands nothing back.
    complete(1, 5).await;
    complete(2, 5).await;
    // One scheduled: one offered, and the task handed back keeps it.
    engine.script().workflow_eager = Some(vec![task("t-e", "tok-e")]);
    complete(3, 1).await;
    let work = next_work(&mut parts.work_rx).await;
    assert_eq!(work.task.task_id, "t-e");
    engine.script().workflow_eager = Some(vec![]);
    complete(4, 5).await;
    // Done, its slot is free again.
    parts.result_tx.send(succeeded(&work)).await.unwrap();
    wait_for(|| engine.completes().len() == 1).await;
    complete(5, 5).await;

    assert_eq!(engine.script().eager_slots, vec![0, 3, 3, 1, 2, 3]);

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A task is heartbeated until its result has reached the engine, though the
/// language SDK let go of it as soon as it handed the result back: a
/// completion held up for longer than the task's heartbeat timeout does not
/// find its attempt timed out.
#[tokio::test]
async fn a_task_is_heartbeated_until_its_result_reaches_the_engine() {
    let engine = Engine::default();
    let gate = Arc::new(Semaphore::new(0));
    {
        let mut script = engine.script();
        script
            .tasks
            .push_back(heartbeating_task("t-1", "tok-1", 600));
        script.gate = Some(Arc::clone(&gate));
    }
    let mut parts = task_driver(&engine, TaskDriverConfig::default()).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let work = next_work(&mut parts.work_rx).await;
    parts.result_tx.send(succeeded(&work)).await.unwrap();
    drop(work);
    wait_for(|| engine.completes().len() == 1).await;
    let at_result = engine.heartbeats("tok-1").len();
    // Held up for four heartbeat timeouts, past the grace for a let-go task.
    tokio::time::sleep(Duration::from_millis(2400)).await;
    assert!(
        engine.heartbeats("tok-1").len() >= at_result + 8,
        "the task was not heartbeated while its completion was held up"
    );

    gate.close();
    tokio::time::sleep(Duration::from_millis(100)).await;
    let delivered = engine.heartbeats("tok-1").len();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert_eq!(
        engine.heartbeats("tok-1").len(),
        delivered,
        "heartbeated after its completion was answered"
    );

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// The pollers, by number, whose polls reached the engine since `from`.
fn pollers_seen(engine: &Engine, from: usize) -> std::collections::BTreeSet<String> {
    engine.script().poll_identities[from..]
        .iter()
        .map(|identity| identity.rsplit('-').next().unwrap_or_default().to_string())
        .collect()
}

/// A task driver for `engine` with four pollers, which scale with the work.
async fn scaled_task_driver(engine: &Engine) -> TaskParts {
    let addr = serve(engine.clone()).await;
    let (driver, work_rx, result_tx, sessions) = TaskDriver::new(TaskDriverConfig {
        server_url: format!("http://{addr}"),
        poller_count: 4,
        max_concurrent_executions: 8,
        poll_timeout: Duration::from_secs(1),
        ..TaskDriverConfig::default()
    })
    .await
    .unwrap();
    TaskParts {
        driver: driver.with_completion_retry(quick()),
        work_rx,
        result_tx,
        sessions,
    }
}

/// An idle driver holds one poll, however many pollers it may use (#34).
#[tokio::test]
async fn an_idle_task_driver_holds_one_poll() {
    let engine = Engine::default();
    let parts = scaled_task_driver(&engine).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    wait_for(|| engine.script().polls_started >= 4).await;
    assert_eq!(
        pollers_seen(&engine, 0),
        std::collections::BTreeSet::from(["0".to_string()]),
        "only the first poller polls while there is no work"
    );
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Polls that bring work let more pollers poll, and once the work stops
/// they step back down to one (#34).
#[tokio::test]
async fn task_pollers_scale_up_with_work_and_back_down_without_it() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        for i in 0..12 {
            script
                .tasks
                .push_back(task(&format!("t-{i}"), &format!("tok-{i}")));
        }
    }
    let mut parts = scaled_task_driver(&engine).await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    for _ in 0..12 {
        let work = next_work(&mut parts.work_rx).await;
        parts.result_tx.send(succeeded(&work)).await.unwrap();
    }
    assert!(
        pollers_seen(&engine, 0).len() > 1,
        "work let more pollers poll: {:?}",
        pollers_seen(&engine, 0)
    );

    // Empty polls retire the extra pollers, highest first, down to one.
    let settled = engine.script().polls_started;
    wait_for(|| engine.script().polls_started >= settled + 12).await;
    let quiet = engine.script().polls_started;
    wait_for(|| engine.script().polls_started >= quiet + 4).await;
    assert_eq!(
        pollers_seen(&engine, quiet),
        std::collections::BTreeSet::from(["0".to_string()]),
        "back to one poller once the work stopped"
    );
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// How many of the scripted tasks the engine has handed out.
fn claimed(engine: &Engine, scripted: usize) -> usize {
    scripted - engine.script().tasks.len()
}

/// A driver claims only the tasks it has room to run: with every one it can
/// run handed over and unanswered, its pollers wait rather than claim more
/// for a buffer, where they would sit claimed while other workers idle.
/// Each answer makes room for one more.
#[tokio::test]
async fn a_busy_driver_claims_no_more_tasks_than_it_can_run() {
    let engine = Engine::default();
    for n in 0..6 {
        engine
            .script()
            .tasks
            .push_back(task(&format!("t-{n}"), &format!("tok-{n}")));
    }
    // Four pollers for two places, so it is not the poller count that holds
    // the claims down.
    let addr = serve(engine.clone()).await;
    let (driver, mut work_rx, result_tx, _sessions) = TaskDriver::new(TaskDriverConfig {
        server_url: format!("http://{addr}"),
        max_concurrent_executions: 2,
        poller_count: 4,
        poll_timeout: Duration::from_secs(1),
        ..TaskDriverConfig::default()
    })
    .await
    .unwrap();
    let mut driver = driver.with_completion_retry(quick());
    let handle = driver.shutdown_handle();
    let running = tokio::spawn(async move { driver.run().await });

    let first = next_work(&mut work_rx).await;
    let _second = next_work(&mut work_rx).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(claimed(&engine, 6), 2, "claimed beyond what it can run");

    result_tx.send(succeeded(&first)).await.unwrap();
    let _third = next_work(&mut work_rx).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(claimed(&engine, 6), 3, "one answer, one more claim");

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A task the language SDK never answers holds its place only as long as
/// the engine holds its claim: once its start-to-close timeout has passed,
/// the engine has given it to someone else, and the driver claims another.
#[tokio::test]
async fn a_task_never_answered_gives_its_place_back_when_its_claim_lapses() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.tasks.push_back(PollTaskExecutionResponse {
            start_to_close_timeout: Some(crate::proto::prost_types::Duration {
                seconds: 1,
                nanos: 0,
            }),
            ..task("t-lost", "tok-lost")
        });
        script.tasks.push_back(task("t-next", "tok-next"));
    }
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 1,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let lost = next_work(&mut parts.work_rx).await;
    assert_eq!(lost.task.task_id, "t-lost");
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        claimed(&engine, 2),
        1,
        "claimed while the first still held its place"
    );

    let next = next_work(&mut parts.work_rx).await;
    assert_eq!(next.task.task_id, "t-next");
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Of an engine that hands out several tasks to a poll, a driver asks for as
/// many as it has room for, in one poll, and takes no more than that.
#[tokio::test]
async fn a_driver_asks_for_as_many_tasks_as_it_has_room_for_in_one_poll() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_batches = true;
        for n in 0..6 {
            script
                .tasks
                .push_back(task(&format!("t-{n}"), &format!("tok-{n}")));
        }
    }
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 4,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let mut handed = Vec::new();
    for _ in 0..4 {
        handed.push(next_work(&mut parts.work_rx).await.task.task_id);
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(handed, ["t-0", "t-1", "t-2", "t-3"]);
    assert_eq!(claimed(&engine, 6), 4, "claimed beyond what it can run");
    assert_eq!(
        engine.script().batches_asked.first(),
        Some(&4),
        "the first poll did not ask for every place free"
    );

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Of a batch a poll brings, the higher-priority tasks are handed over
/// first, and those of one priority in the engine's order (sdk-core#40).
#[tokio::test]
async fn a_batchs_higher_priority_tasks_are_handed_over_first() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_batches = true;
        for (n, priority) in [0, 5, 0, 5].into_iter().enumerate() {
            script.tasks.push_back(PollTaskExecutionResponse {
                priority,
                ..task(&format!("t-{n}"), &format!("tok-{n}"))
            });
        }
    }
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 4,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let mut handed = Vec::new();
    for _ in 0..4 {
        let work = next_work(&mut parts.work_rx).await;
        handed.push((work.task.task_id, work.task.priority));
    }
    assert_eq!(
        handed,
        [
            ("t-1".to_string(), 5),
            ("t-3".to_string(), 5),
            ("t-0".to_string(), 0),
            ("t-2".to_string(), 0)
        ]
    );

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A driver that shares the worker's budget claims no more than its share
/// allows, though its own limit would let it run more.
#[tokio::test]
async fn a_driver_sharing_a_budget_claims_no_more_than_the_budget_allows() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.serves_batches = true;
        for n in 0..6 {
            script
                .tasks
                .push_back(task(&format!("t-{n}"), &format!("tok-{n}")));
        }
    }
    // Four units, and each task takes two: room for two tasks, of the four
    // the driver's own limit allows.
    let budget = crate::worker::governor::SharedBudget::new(4);
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 4,
            budget_share: Some(budget.share(2)),
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let first = next_work(&mut parts.work_rx).await;
    let second = next_work(&mut parts.work_rx).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!([first.task.task_id, second.task.task_id], ["t-0", "t-1"]);
    assert_eq!(claimed(&engine, 6), 2, "claimed beyond the budget");
    assert_eq!(budget.available(), 0);

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// A driver that shares the worker's budget and has had no work asks for one
/// task at a time, so its waiting poll holds one task's units of the budget
/// and not a batch's.
#[tokio::test]
async fn an_idle_driver_sharing_a_budget_asks_for_one_task() {
    let engine = Engine::default();
    engine.script().serves_batches = true;
    let budget = crate::worker::governor::SharedBudget::new(8);
    let parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 8,
            budget_share: Some(budget.share(1)),
            // One poller, so the poll that brings work is the next to poll.
            poller_count: 1,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        engine.script().batches_asked.is_empty(),
        "an idle driver asked for a batch: {:?}",
        engine.script().batches_asked
    );

    // Work comes: once a poll brings some, it asks for as many as it has
    // room for again.
    {
        let mut script = engine.script();
        for n in 0..4 {
            script
                .tasks
                .push_back(task(&format!("t-{n}"), &format!("tok-{n}")));
        }
    }
    let mut work_rx = parts.work_rx;
    for _ in 0..4 {
        next_work(&mut work_rx).await;
    }
    assert!(
        !engine.script().batches_asked.is_empty(),
        "a driver with work never asked for a batch"
    );

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Of an engine that hands out one task per poll, a driver polls for one at
/// a time, and still takes every task.
#[tokio::test]
async fn a_driver_polls_for_one_task_at_a_time_of_an_engine_that_hands_out_one() {
    let engine = Engine::default();
    for n in 0..3 {
        engine
            .script()
            .tasks
            .push_back(task(&format!("t-{n}"), &format!("tok-{n}")));
    }
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 4,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    for n in 0..3 {
        assert_eq!(
            next_work(&mut parts.work_rx).await.task.task_id,
            format!("t-{n}")
        );
    }
    assert!(engine.script().batches_asked.is_empty());

    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Of an engine that takes several heartbeats in one call, the heartbeats of
/// tasks running together go together, each task still at its own pace; and
/// an answer asking a task to stop reaches each task it names.
#[tokio::test]
async fn heartbeats_due_together_go_in_one_call() {
    let engine = Engine::default();
    {
        let mut script = engine.script();
        script.takes_heartbeat_batches = true;
        for n in 0..4 {
            script.tasks.push_back(heartbeating_task(
                &format!("t-{n}"),
                &format!("tok-{n}"),
                900,
            ));
        }
    }
    let mut parts = task_driver(
        &engine,
        TaskDriverConfig {
            max_concurrent_executions: 4,
            ..TaskDriverConfig::default()
        },
    )
    .await;
    let handle = parts.driver.shutdown_handle();
    let mut driver = parts.driver;
    let running = tokio::spawn(async move { driver.run().await });

    let mut work = Vec::new();
    for _ in 0..4 {
        work.push(next_work(&mut parts.work_rx).await);
    }
    let handed_at = Instant::now();
    tokio::time::sleep(Duration::from_millis(1800)).await;

    let batches = engine.script().heartbeat_batches.clone();
    assert!(
        batches.iter().any(|&size| size > 1),
        "no call carried more than one heartbeat: {batches:?}"
    );
    for n in 0..4 {
        let beats = engine.heartbeats(&format!("tok-{n}"));
        assert!(
            beats.len() >= 4,
            "task {n} was heartbeated {} times",
            beats.len()
        );
        let mut previous = handed_at;
        for (at, _) in &beats {
            assert!(
                at.duration_since(previous) < Duration::from_millis(600),
                "two heartbeats of task {n} {:?} apart, with a 900ms heartbeat timeout",
                at.duration_since(previous)
            );
            previous = *at;
        }
    }

    engine.script().cancel_requested = true;
    for task in &work {
        tokio::time::timeout(
            Duration::from_secs(2),
            task.heartbeat.cancellation_token().cancelled(),
        )
        .await
        .expect("a task named in a batch answer was not told to stop");
    }

    for task in &work {
        parts.result_tx.send(succeeded(task)).await.unwrap();
    }
    handle.shutdown();
    stops_within(running, GRACE + MARGIN).await;
}

/// Drivers given a payload seal: tasks and actor operations reach the
/// language SDK opened, results and heartbeat details reach the engine
/// sealed, once however often they are sent, and work this worker cannot
/// open is refused with the reason instead of being run.
mod sealed {
    use super::*;
    use crate::payload::codec::{CodecChain, EncryptionPayloadCodec};
    use crate::payload::PayloadSeal;

    const INPUT: &[u8] = br#"{"card":"4242-secret-in"}"#;
    const RESULT: &[u8] = br#"{"receipt":"secret-out"}"#;
    const PROGRESS: &[u8] = br#"{"page":"secret-progress"}"#;

    fn seal(key: u8) -> PayloadSeal {
        PayloadSeal::new(CodecChain::new().with_codec(EncryptionPayloadCodec::new(&[key; 32])))
    }

    fn sealed_task(task_id: &str, token: &str, key: u8) -> PollTaskExecutionResponse {
        PollTaskExecutionResponse {
            input: seal(key).seal(INPUT).unwrap(),
            ..heartbeating_task(task_id, token, 1500)
        }
    }

    #[tokio::test]
    async fn a_task_driver_opens_what_it_polls_and_seals_what_it_reports() {
        let engine = Engine::default();
        {
            let mut script = engine.script();
            script.tasks.push_back(sealed_task("t-1", "tok-1", 1));
            script.answers = VecDeque::from([Code::Unavailable]);
        }
        let mut parts = task_driver(
            &engine,
            TaskDriverConfig {
                payload_seal: Some(seal(1)),
                ..TaskDriverConfig::default()
            },
        )
        .await;
        let handle = parts.driver.shutdown_handle();
        let mut driver = parts.driver;
        let running = tokio::spawn(async move { driver.run().await });

        let work = next_work(&mut parts.work_rx).await;
        assert_eq!(work.task.input, INPUT);

        work.heartbeat.record(Some(PROGRESS.to_vec()));
        let with_details = || {
            engine
                .heartbeats("tok-1")
                .into_iter()
                .map(|(_, details)| details)
                .find(|details| !details.is_empty())
        };
        wait_for(|| with_details().is_some()).await;
        let details = with_details().unwrap();
        assert_ne!(details, PROGRESS);
        assert_eq!(seal(1).open(&details).unwrap().as_deref(), Some(PROGRESS));

        parts
            .result_tx
            .send(TaskWorkResult {
                rate_limit: Default::default(),
                usage: Default::default(),
                task_token: work.task.task_token.clone(),
                result: Ok(RESULT.to_vec()),
            })
            .await
            .unwrap();
        wait_for(|| engine.completes().len() >= 2).await;
        let results = engine.script().results.clone();
        assert_eq!(results.len(), 2, "refused once, then taken");
        assert_eq!(results[0], results[1], "sealed again for the retry");
        assert_ne!(results[0], RESULT);
        assert_eq!(seal(1).open(&results[0]).unwrap().as_deref(), Some(RESULT));

        handle.shutdown();
        stops_within(running, GRACE + MARGIN).await;
    }

    /// Polled one at a time or several, a task whose input this worker
    /// cannot open is failed with the reason, retryably, and the tasks after
    /// it are run.
    #[tokio::test]
    async fn a_task_the_worker_cannot_open_is_failed_and_not_run() {
        for (workers, batches, says) in [
            (Some(seal(2)), false, "decryption failed"),
            (Some(seal(2)), true, "decryption failed"),
            (None, false, "no payload codec is configured"),
        ] {
            let engine = Engine::default();
            {
                let mut script = engine.script();
                script.serves_batches = batches;
                script
                    .tasks
                    .push_back(sealed_task("t-locked", "tok-locked", 1));
                script.tasks.push_back(task("t-plain", "tok-plain"));
            }
            let mut parts = task_driver(
                &engine,
                TaskDriverConfig {
                    payload_seal: workers,
                    ..TaskDriverConfig::default()
                },
            )
            .await;
            let handle = parts.driver.shutdown_handle();
            let mut driver = parts.driver;
            let running = tokio::spawn(async move { driver.run().await });

            let work = next_work(&mut parts.work_rx).await;
            assert_eq!(work.task.task_id, "t-plain");
            wait_for(|| !engine.fails().is_empty()).await;
            assert_eq!(engine.fails(), vec![b"tok-locked".to_vec()]);
            let [failure] = engine.failures().try_into().unwrap();
            assert_eq!(failure.failure_type, "PayloadCodecError");
            assert!(!failure.non_retryable);
            assert!(
                failure.message.contains("could not be opened") && failure.message.contains(says),
                "{}",
                failure.message
            );

            parts.result_tx.send(succeeded(&work)).await.unwrap();
            wait_for(|| engine.completes().len() == 1).await;
            handle.shutdown();
            stops_within(running, GRACE + MARGIN).await;
        }
    }

    /// A task handed over with a workflow completion is opened like a polled
    /// one, and one that cannot be opened is failed the same way.
    #[tokio::test]
    async fn tasks_handed_over_with_a_completion_are_opened_or_failed() {
        let engine = Engine::default();
        engine.script().workflow_eager = Some(vec![
            sealed_task("t-e1", "tok-e1", 1),
            sealed_task("t-e2", "tok-e2", 2),
        ]);
        let addr = serve(engine.clone()).await;
        let (sender, mut work) = mpsc::channel::<TaskWork>(4);
        let (_shutdown, shutdown_rx) = tokio::sync::watch::channel(false);
        let completer = Completer {
            caller: Arc::new(Caller::from(&WorkflowDriverConfig {
                payload_seal: Some(seal(1)),
                ..WorkflowDriverConfig::default()
            })),
            channel_manager: Arc::new(ChannelManager::new(format!("http://{addr}"))),
            retry: quick(),
            shutdown: shutdown_rx,
            eager_task_injector: Some(EagerTasks {
                sender,
                heartbeats: None,
                credits: None,
                default_queue: "default".into(),
                handed: None,
            }),
            heartbeats: None,
            session: None,
        };

        completer
            .send(Report::Complete {
                workflow_id: "wf-1".into(),
                run_id: "run-1".into(),
                token: b"activation".to_vec(),
                stream_entry_id: String::new(),
                commands: vec![],
                query_results: vec![],
                update_results: vec![],
            })
            .await;

        let handed = work.try_recv().expect("the task it can open");
        assert_eq!(handed.task.task_id, "t-e1");
        assert_eq!(handed.task.input, INPUT);
        assert!(work.try_recv().is_err(), "the other was handed over");
        assert_eq!(engine.fails(), vec![b"tok-e2".to_vec()]);
        assert_eq!(engine.failures()[0].failure_type, "PayloadCodecError");
    }

    #[tokio::test]
    async fn an_actor_driver_opens_seals_and_refuses_what_it_cannot_open() {
        let engine = Engine::default();
        engine.script().operations = vec![
            ActorOperation {
                payload: seal(2).seal(INPUT).unwrap(),
                ..actor_operation("op-locked")
            },
            ActorOperation {
                payload: seal(1).seal(INPUT).unwrap(),
                ..actor_operation("op-1")
            },
        ];
        let (mut driver, mut work_rx, result_tx) = actor_driver(
            &engine,
            ActorDriverConfig {
                enable_heartbeat: false,
                payload_seal: Some(seal(1)),
                ..ActorDriverConfig::default()
            },
        )
        .await;
        let running = tokio::spawn(async move { driver.run().await });

        let work = tokio::time::timeout(Duration::from_secs(5), work_rx.recv())
            .await
            .expect("an operation handed over")
            .unwrap();
        assert_eq!(work.operation.operation_id, "op-1");
        assert_eq!(work.operation.payload, INPUT);
        result_tx
            .send(ActorWorkResult {
                operation_id: work.operation.operation_id.clone(),
                execution_id: work.operation.execution_id.clone(),
                result: Ok(RESULT.to_vec()),
            })
            .await
            .unwrap();
        wait_for(|| engine.actor_calls("op-1") >= 1 && engine.actor_calls("op-locked") >= 1).await;

        let completions = engine.script().actor_completions.clone();
        let of = |id: &str| {
            completions
                .iter()
                .find(|completion| completion.operation_id == id)
                .unwrap()
        };
        assert_eq!(of("op-locked").status, ExecutionStatus::Error as i32);
        assert_eq!(of("op-locked").error_code, "PayloadCodecError");
        assert!(
            of("op-locked")
                .error_message
                .contains("could not be opened"),
            "{}",
            of("op-locked").error_message
        );
        assert_eq!(of("op-1").status, ExecutionStatus::Success as i32);
        assert_ne!(of("op-1").result, RESULT);
        assert_eq!(
            seal(1).open(&of("op-1").result).unwrap().as_deref(),
            Some(RESULT)
        );

        drop(result_tx);
        drop(work_rx);
        stops_within(running, MARGIN).await;
    }
}
