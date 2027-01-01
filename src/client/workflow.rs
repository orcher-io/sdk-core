//! Client for starting, querying, and managing workflow executions and for
//! sending them events.
//!
//! ## Terminology
//!
//! - **Worker**: a process that polls for and executes workflows and tasks.
//! - **Task**: a unit of work a workflow schedules.
//! - **Event**: an external message delivered to a running workflow.

use std::time::Duration;

use crate::client::connection::{ClientChannel, Connection};
use crate::error::{Error, Result};
use crate::log_text::LogText;
use crate::payload::seal::{open, seal};
use crate::types::{
    ListWorkflowsOptions, SearchWorkflowsOptions, TaskExecutionInfo, WorkflowExecution,
    WorkflowExecutionDescription, WorkflowIdReusePolicy, WorkflowListPage, WorkflowRetryPolicy,
    WorkflowStatus,
};
use orcher_proto::orcher::v1::{
    query_service_client::QueryServiceClient, update_workflow_response,
    workflow_service_client::WorkflowServiceClient, CancelWorkflowRequest,
    DescribeWorkflowExecutionRequest, GetTaskExecutionsRequest, GetWorkflowResultRequest,
    GetWorkflowStatusRequest, ListWorkflowsRequest, QueryWorkflowRequest, ReadRunStreamRequest,
    ResetWorkflowRequest, SearchWorkflowsRequest, SendEventRequest, StartWorkflowRequest,
    TerminateWorkflowRequest, UpdateWorkflowRequest,
};
use tracing::debug;

/// How long the server is asked to hold each result long-poll.
///
/// Waiting for a result is a loop of short polls rather than one long request.
/// The server bounds its own wait anyway, and intermediaries (proxies, load
/// balancers, conntrack) drop idle streams. Short polls let a wait of any
/// length avoid pinning a server-side waiter task or tripping an idle timeout,
/// at the cost of one cheap round-trip per window.
const RESULT_POLL_WINDOW: Duration = Duration::from_secs(20);

/// How much longer than the window a result call may take: the engine's
/// answer, and the trip back.
const RESULT_CALL_MARGIN: Duration = Duration::from_secs(10);

/// Options for starting a workflow with extended configuration.
///
/// The struct is `#[non_exhaustive]` so that adding an option is not a
/// breaking change. Build one with [`StartWorkflowOpts::new`] and the `with_*`
/// methods.
#[derive(Default)]
#[non_exhaustive]
pub struct StartWorkflowOpts {
    pub workflow_id: String,
    pub workflow_type: String,
    pub task_queue: String,
    pub input_bytes: Vec<u8>,
    pub cron_schedule: Option<String>,
    /// Workflow-level retry policy, off by default.
    ///
    /// `None` means a failed workflow is not retried. A policy with
    /// `maximum_attempts > 0` retries it as a fresh run.
    pub retry_policy: Option<WorkflowRetryPolicy>,
    /// Maximum time for the entire workflow execution.
    pub execution_timeout: Option<Duration>,
    /// Maximum time for a single run of the workflow.
    pub run_timeout: Option<Duration>,
    /// Maximum time for an individual workflow task.
    pub task_timeout: Option<Duration>,
    /// What to do when `workflow_id` is already in use in the namespace.
    ///
    /// `None` leaves it to the server, which allows another run once the
    /// previous one has closed. An id whose run is still open is refused with
    /// [`Error::WorkflowAlreadyExists`] under every policy except
    /// `TerminateIfRunning`.
    pub id_reuse_policy: Option<WorkflowIdReusePolicy>,
    /// Dispatch priority of the run, 0 (the default, the lowest) to 100;
    /// higher first. Its activations are handed out ahead of lower-priority
    /// ones on its queue, and its tasks and child workflows take it unless
    /// they set their own. An engine that does not order by priority
    /// ignores it.
    pub priority: u32,
    /// The key the run's work is shared out by among keys competing for the
    /// same workers; empty for the run's organization. While keys compete,
    /// each gets work handed out within the caps its namespace sets, scaled
    /// by its weight. Its tasks and child workflows take it unless they set
    /// their own. At most 255 bytes.
    pub fairness_key: String,
    /// The key's weight, above 0 and at most 1000; 0 for 1.
    pub fairness_weight: f32,
}

impl StartWorkflowOpts {
    /// Creates options to start `workflow_type` as `workflow_id` on
    /// `task_queue`.
    ///
    /// `input_bytes` must already be encoded. Every other option is unset.
    pub fn new(
        workflow_id: impl Into<String>,
        workflow_type: impl Into<String>,
        task_queue: impl Into<String>,
        input_bytes: impl Into<Vec<u8>>,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            workflow_type: workflow_type.into(),
            task_queue: task_queue.into(),
            input_bytes: input_bytes.into(),
            ..Default::default()
        }
    }

    /// Runs the workflow on a cron schedule.
    pub fn with_cron_schedule(mut self, cron_schedule: impl Into<String>) -> Self {
        self.cron_schedule = Some(cron_schedule.into());
        self
    }

    /// Retries a failed workflow as a fresh run under this policy.
    pub fn with_retry_policy(mut self, retry_policy: WorkflowRetryPolicy) -> Self {
        self.retry_policy = Some(retry_policy);
        self
    }

    /// Bounds the whole workflow execution.
    pub fn with_execution_timeout(mut self, timeout: Duration) -> Self {
        self.execution_timeout = Some(timeout);
        self
    }

    /// Bounds a single run of the workflow.
    pub fn with_run_timeout(mut self, timeout: Duration) -> Self {
        self.run_timeout = Some(timeout);
        self
    }

    /// Bounds an individual workflow task.
    pub fn with_task_timeout(mut self, timeout: Duration) -> Self {
        self.task_timeout = Some(timeout);
        self
    }

    /// Sets what to do when `workflow_id` is already in use.
    pub fn with_id_reuse_policy(mut self, policy: WorkflowIdReusePolicy) -> Self {
        self.id_reuse_policy = Some(policy);
        self
    }

    /// Sets the run's dispatch priority; higher first.
    pub fn with_priority(mut self, priority: u32) -> Self {
        self.priority = priority;
        self
    }

    /// Sets the key the run's work is shared out by, and its weight.
    pub fn with_fairness(mut self, key: impl Into<String>, weight: f32) -> Self {
        self.fairness_key = key.into();
        self.fairness_weight = weight;
        self
    }
}

/// Options for cancelling a workflow.
///
/// The struct is `#[non_exhaustive]` so that adding an option is not a
/// breaking change. Start from [`CancelWorkflowOpts::default`] and the
/// `with_*` methods.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct CancelWorkflowOpts {
    /// How long the workflow may spend cleaning up after it observes the
    /// cancellation, after which the engine terminates it.
    ///
    /// `None` sets no limit; terminating the workflow stops it at any time.
    /// An engine that does not deliver cancellation to workflow code ignores
    /// it and ends the run at once.
    pub cleanup_timeout: Option<Duration>,
}

impl CancelWorkflowOpts {
    /// Terminates the workflow if its cleanup takes longer than `timeout`.
    pub fn with_cleanup_timeout(mut self, timeout: Duration) -> Self {
        self.cleanup_timeout = Some(timeout);
        self
    }
}

/// Options for [`WorkflowClient::update_workflow_with`].
///
/// The struct is `#[non_exhaustive]` so that adding an option is not a
/// breaking change. Start from [`UpdateWorkflowOpts::default`] and the
/// `with_*` methods.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct UpdateWorkflowOpts {
    /// The id the update is known by. `None` or empty: an id is chosen for
    /// the call. Every attempt of the call is sent under the id either way.
    /// A call under an id whose update is still waiting for its answer on
    /// the engine joins that update. The engine does not look up an update
    /// already answered, or whose caller left: asking again under its id
    /// then can run the update again.
    pub update_id: Option<String>,
}

impl UpdateWorkflowOpts {
    /// Sends the update under `update_id`.
    pub fn with_update_id(mut self, update_id: impl Into<String>) -> Self {
        self.update_id = Some(update_id.into());
        self
    }
}

/// The request cancelling `workflow_id` in `namespace` with `opts`.
fn cancel_request(
    namespace: &str,
    workflow_id: &str,
    run_id: Option<String>,
    opts: CancelWorkflowOpts,
) -> CancelWorkflowRequest {
    CancelWorkflowRequest {
        workflow_id: workflow_id.to_string(),
        execution_id: run_id.unwrap_or_default(),
        namespace: namespace.to_string(),
        reason: String::new(),
        request_id: uuid::Uuid::new_v4().to_string(),
        cleanup_timeout: opts.cleanup_timeout.map(to_proto_duration),
        ..Default::default()
    }
}

/// Maps a refused start to an error.
///
/// ALREADY_EXISTS is the one refusal a start can attribute to its workflow: it
/// names the id in use and the execution holding it. Any other code stays an
/// opaque status. A NOT_FOUND here is about the namespace, not the workflow,
/// and reporting it as a missing workflow would mislead.
fn start_error(status: tonic::Status, workflow_id: &str) -> Error {
    if status.code() == tonic::Code::AlreadyExists {
        crate::wire::status::for_workflow(status, workflow_id)
    } else {
        crate::wire::status::error(status)
    }
}

/// Converts a std `Duration` to the proto `Duration` used in workflow requests.
fn to_proto_duration(d: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: d.as_secs() as i64,
        nanos: d.subsec_nanos() as i32,
    }
}

/// Client for starting and managing ORCHER workflows.
///
/// Taken from a [`Connection`]. Cloning is cheap: clones share the
/// connection.
///
/// # Examples
///
/// ```no_run
/// use orcher_sdk_core::{ConnectOptions, Connection};
///
/// #[tokio::main]
/// async fn main() -> Result<(), Box<dyn std::error::Error>> {
///     // Connect to ORCHER server
///     let connection = Connection::connect(ConnectOptions::new("http://localhost:50051")).await?;
///     let client = connection.workflow_client();
///
///     // Start a workflow
///     let handle = client.start_workflow(
///         "order-123",
///         "OrderProcessingWorkflow",
///         "order-queue",
///         serde_json::json!({"order_id": 123}),
///     ).await?;
///
///     // Wait for result
///     let result: serde_json::Value = handle.result().await?;
///     println!("Workflow result: {:?}", result);
///
///     Ok(())
/// }
/// ```
#[derive(Clone)]
pub struct WorkflowClient {
    client: WorkflowServiceClient<ClientChannel>,
    /// Shares the channel with `client`.
    query_client: QueryServiceClient<ClientChannel>,
    /// Namespace every operation targets.
    namespace: String,
    timeout: Duration,
    /// Applied to what is sent and removed from what is received.
    seal: Option<crate::payload::PayloadSeal>,
    /// Whether a worker polls a started workflow's queue.
    queue_check: std::sync::Arc<super::queue_check::QueueCheck>,
}

impl WorkflowClient {
    /// A client on `connection`, in its namespace.
    pub(crate) fn new(connection: &Connection) -> Self {
        let max_message_bytes = connection.options().max_message_bytes;
        Self {
            client: crate::transport::limits::sized!(
                WorkflowServiceClient::new(connection.authenticated()),
                max_message_bytes
            ),
            query_client: crate::transport::limits::sized!(
                QueryServiceClient::new(connection.authenticated()),
                max_message_bytes
            ),
            seal: connection.options().payload_seal.clone(),
            namespace: connection.options().namespace.clone(),
            timeout: Duration::from_secs(180),
            queue_check: connection.queue_check(),
        }
    }

    /// Sets the namespace every operation from this client targets.
    pub fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.namespace = namespace.into();
        self
    }

    /// Sets how long each call may take before it fails with
    /// [`Error::Timeout`]: 180 seconds unless set.
    ///
    /// A wait for a workflow's result is made of calls the engine holds for
    /// up to 20 seconds each, so each of those may take that long whatever
    /// this says; the wait itself is bounded by its own deadline.
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// `body` as a call with the client's timeout as its deadline.
    fn call<T>(&self, body: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(body);
        request.set_timeout(self.timeout);
        request
    }

    /// Sends `body` with `send`, and again while the engine answers that it
    /// took the call back before any worker had it: UNAVAILABLE marked
    /// `x-orcher-retry: not-delivered`. An engine that is stopping answers so for a query
    /// or update no worker was handed yet, and another engine takes it. The
    /// pause between attempts starts at 100 ms and doubles up to 2 s, as a
    /// result wait's does, all within the client's timeout.
    ///
    /// An UNAVAILABLE without the mark is returned at once: a relay that
    /// timed out, a connection that broke after sending, an engine that is
    /// down or older. The call may have reached a worker then, and sending
    /// an update again could run it twice.
    async fn sent_until_available<T: Clone, R, Fut>(
        &self,
        body: T,
        mut send: impl FnMut(tonic::Request<T>) -> Fut,
    ) -> std::result::Result<tonic::Response<R>, tonic::Status>
    where
        Fut: std::future::Future<Output = std::result::Result<tonic::Response<R>, tonic::Status>>,
    {
        let deadline = tokio::time::Instant::now() + self.timeout;
        let mut pause = Duration::from_millis(100);
        loop {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            let mut request = tonic::Request::new(body.clone());
            request.set_timeout(left.max(Duration::from_millis(1)));
            match send(request).await {
                Err(status) if not_delivered(&status) => {
                    let left = deadline.saturating_duration_since(tokio::time::Instant::now());
                    if left <= pause {
                        return Err(status);
                    }
                    debug!(
                        message = %LogText(&status.message()),
                        pause_ms = pause.as_millis(),
                        "The engine cannot take the call now; sending it again"
                    );
                    tokio::time::sleep(pause).await;
                    pause = (pause * 2).min(Duration::from_secs(2));
                }
                answer => return answer,
            }
        }
    }

    /// Waits for a workflow's result, without a deadline, and returns its raw
    /// bytes.
    ///
    /// Use this to get a result without a [`WorkflowHandle`]. It is
    /// [`WorkflowClient::get_workflow_result_until`] with no deadline.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow
    /// * `run_id` - Run ID of the execution
    ///
    /// # Returns
    ///
    /// The workflow's serialized result.
    ///
    /// # Errors
    ///
    /// Returns [`Error::WorkflowExecutionFailed`] if the workflow failed.
    pub async fn get_workflow_result_raw(
        &self,
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
    ) -> Result<Vec<u8>> {
        self.get_workflow_result_until(workflow_id, run_id, None)
            .await
    }

    /// Waits for a workflow's terminal result, re-issuing the server long-poll
    /// until `deadline`, or for as long as the workflow runs when it is `None`.
    ///
    /// Each request asks the server to wait at most 20 seconds. A
    /// timeout, whether from the server's own bound or from a transport or
    /// proxy idle timeout, just means "not finished yet, ask again". Short
    /// polls let a caller await a workflow that runs for hours or days without
    /// pinning a server-side waiter task or tripping an intermediary.
    ///
    /// A lost connection is not treated as an answer: the wait continues,
    /// with backoff, until the deadline.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Timeout`] when `deadline` passes,
    /// [`Error::WorkflowExecutionFailed`] if the workflow failed, and the
    /// server's status for errors that are real answers (not found, invalid
    /// argument, permission denied).
    pub async fn get_workflow_result_until(
        &self,
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        deadline: Option<tokio::time::Instant>,
    ) -> Result<Vec<u8>> {
        let workflow_id = workflow_id.into();
        let run_id = run_id.into();
        // Backoff for a connection that has gone away, so a server coming back
        // up is not met with a tight retry loop from every waiting caller.
        let mut reconnect_backoff = Duration::from_millis(100);
        loop {
            let window = match deadline {
                Some(d) => {
                    let remaining = d.saturating_duration_since(tokio::time::Instant::now());
                    if remaining.is_zero() {
                        return Err(Error::Timeout {
                            operation: format!("waiting for result of workflow '{}'", workflow_id),
                        });
                    }
                    remaining.min(RESULT_POLL_WINDOW)
                }
                None => RESULT_POLL_WINDOW,
            };

            let request = GetWorkflowResultRequest {
                workflow_id: workflow_id.clone(),
                execution_id: run_id.clone(),
                namespace: self.namespace.clone(),
                timeout: Some(prost_types::Duration {
                    seconds: window.as_secs() as i64,
                    nanos: 0,
                }),
                ..Default::default()
            };

            // The engine holds the call for up to the window, so the call's
            // deadline covers it whatever the client's timeout.
            let mut request = self.call(request);
            request.set_timeout(self.timeout.max(window + RESULT_CALL_MARGIN));
            let inner = match self.client.clone().get_workflow_result(request).await {
                Ok(r) => r.into_inner(),
                Err(status) => {
                    // NOT_FOUND names this workflow (or its run): a missing
                    // workflow, as every other call about one reports it.
                    let err = if status.code() == tonic::Code::NotFound {
                        crate::wire::status::for_workflow(status, &workflow_id)
                    } else {
                        crate::wire::status::error(status)
                    };
                    // `is_normal_timeout` covers the server's DeadlineExceeded, a
                    // transport or proxy DeadlineExceeded, and Cancelled("Timeout
                    // expired"). The short sleep stops a server that returns
                    // instantly from turning this into a busy loop.
                    if err.is_normal_timeout() {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                        continue;
                    }

                    // A dropped connection is not an answer about the workflow.
                    // A server restarting mid-wait surfaces here as a transport
                    // error while the workflow keeps running and may well
                    // complete. Returning that error would tell the caller the
                    // work failed, and a caller that then retries could repeat
                    // something that already succeeded.
                    //
                    // So wait again, within whatever deadline the caller set.
                    // Errors that are answers (not found, invalid, denied)
                    // still return immediately.
                    if err.is_retryable() {
                        let remaining = deadline
                            .map(|d| d.saturating_duration_since(tokio::time::Instant::now()));
                        if remaining == Some(Duration::ZERO) {
                            return Err(Error::Timeout {
                                operation: format!(
                                    "waiting for result of workflow '{}'",
                                    workflow_id
                                ),
                            });
                        }
                        let pause = match remaining {
                            Some(left) => reconnect_backoff.min(left),
                            None => reconnect_backoff,
                        };
                        debug!(
                            workflow_id = %LogText(&workflow_id),
                            error = %LogText(&err),
                            pause_ms = pause.as_millis(),
                            "Lost the connection while waiting for a result; waiting again"
                        );
                        tokio::time::sleep(pause).await;
                        reconnect_backoff = (reconnect_backoff * 2).min(Duration::from_secs(2));
                        continue;
                    }

                    return Err(err);
                }
            };

            let mut result = result_from_answer(inner)?;
            open(self.seal.as_ref(), &mut result)?;
            return Ok(result);
        }
    }

    /// Starts a workflow execution with JSON-serialized input.
    ///
    /// # Errors
    ///
    /// Returns a serialization error if `input` cannot be encoded as JSON,
    /// and [`Error::WorkflowAlreadyExists`] if `workflow_id` is held by an open
    /// run.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - Unique identifier for this workflow execution
    /// * `workflow_type` - Type/name of the workflow to execute
    /// * `task_queue` - Task queue where the workflow will be executed
    /// * `input` - Input data for the workflow (JSON-serializable)
    ///
    /// # Returns
    ///
    /// A `WorkflowHandle` that can be used to interact with the running workflow
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use orcher_sdk_core::client::WorkflowClient;
    /// # async fn example(client: WorkflowClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let handle = client.start_workflow(
    ///     "order-123",
    ///     "OrderProcessingWorkflow",
    ///     "order-queue",
    ///     serde_json::json!({"order_id": 123, "amount": 99.99}),
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn start_workflow<T: serde::Serialize>(
        &self,
        workflow_id: impl Into<String>,
        workflow_type: impl Into<String>,
        task_queue: impl Into<String>,
        input: T,
    ) -> Result<WorkflowHandle> {
        let workflow_id = workflow_id.into();
        let workflow_type = workflow_type.into();
        let task_queue = task_queue.into();

        let input_bytes = serde_json::to_vec(&input)
            .map_err(|e| Error::serialization(format!("Failed to serialize input: {}", e)))?;

        self.start_workflow_raw(workflow_id, workflow_type, task_queue, input_bytes)
            .await
    }

    /// Starts a workflow execution with already-serialized input.
    ///
    /// Use this with a custom data converter or payload envelope.
    ///
    /// # Errors
    ///
    /// Returns [`Error::WorkflowAlreadyExists`] if `workflow_id` is held by an
    /// open run.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - Unique identifier for this workflow execution
    /// * `workflow_type` - Type/name of the workflow to execute
    /// * `task_queue` - Task queue where the workflow will be executed
    /// * `input_bytes` - Pre-serialized input bytes (JSON, Payload envelope, etc.)
    ///
    /// # Returns
    ///
    /// A `WorkflowHandle` that can be used to interact with the running workflow
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use orcher_sdk_core::client::WorkflowClient;
    /// # async fn example(client: WorkflowClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let input_bytes = serde_json::to_vec(&serde_json::json!({"order_id": 123}))?;
    /// let handle = client.start_workflow_raw(
    ///     "order-123",
    ///     "OrderProcessingWorkflow",
    ///     "order-queue",
    ///     input_bytes,
    /// ).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn start_workflow_raw(
        &self,
        workflow_id: impl Into<String>,
        workflow_type: impl Into<String>,
        task_queue: impl Into<String>,
        input_bytes: Vec<u8>,
    ) -> Result<WorkflowHandle> {
        self.start_workflow_with_options(StartWorkflowOpts::new(
            workflow_id,
            workflow_type,
            task_queue,
            input_bytes,
        ))
        .await
    }

    /// Starts one workflow through the single-start call, which, unlike the
    /// batch call, does not re-wrap the input. The handle carries the
    /// caller's `workflow_id`, or the server-assigned one when it is left
    /// empty.
    async fn start(&self, mut request: StartWorkflowRequest) -> Result<WorkflowHandle> {
        seal(self.seal.as_ref(), &mut request.input)?;
        let requested_id = request.workflow_id.clone();
        let queue = (request.namespace.clone(), request.task_queue.clone());
        let response = self
            .client
            .clone()
            .start_workflow(self.call(request))
            .await
            .map_err(|status| start_error(status, &requested_id))?;
        self.check_queue(&queue.0, &queue.1);
        let inner = response.into_inner();
        let workflow_id = if requested_id.is_empty() {
            inner.workflow_id
        } else {
            requested_id
        };
        Ok(WorkflowHandle {
            client: self.clone(),
            execution: WorkflowExecution::new(workflow_id, inner.execution_id),
        })
    }

    /// Asks the engine, beside the start just made, whether a workflow worker
    /// polls `task_queue`, once per namespace and queue (see
    /// [`ConnectOptions::task_queue_check`](super::connection::ConnectOptions::task_queue_check)).
    fn check_queue(&self, namespace: &str, task_queue: &str) {
        let namespace = if namespace.is_empty() {
            crate::DEFAULT_NAMESPACE
        } else {
            namespace
        };
        if !self.queue_check.begin(namespace, task_queue) {
            return;
        }
        let (namespace, task_queue) = (namespace.to_string(), task_queue.to_string());
        let mut request =
            tonic::Request::new(crate::wire::task_queue::describe(&namespace, &task_queue));
        request.set_timeout(super::queue_check::ASK_TIMEOUT.min(self.timeout));
        let mut client = self.client.clone();
        let check = std::sync::Arc::clone(&self.queue_check);
        tokio::spawn(async move {
            use super::queue_check::Found;
            let found = match client.describe_task_queue(request).await {
                Ok(answer) => match crate::wire::task_queue::served(answer.get_ref()) {
                    crate::wire::task_queue::Served::Yes => Found::Served,
                    crate::wire::task_queue::Served::No { within } => Found::Unserved { within },
                },
                Err(status) if status.code() == tonic::Code::Unimplemented => Found::NotAsked,
                Err(status) => {
                    tracing::debug!(
                        namespace = %LogText(&namespace),
                        task_queue = %LogText(&task_queue),
                        code = ?status.code(),
                        "Could not ask whether a worker polls the started workflow's queue"
                    );
                    Found::Failed
                }
            };
            check.settle(&namespace, &task_queue, found);
        });
    }

    /// Starts a workflow execution with the options in [`StartWorkflowOpts`].
    ///
    /// Use this for anything beyond the basic start: a cron schedule,
    /// timeouts, a retry policy, or an id reuse policy.
    ///
    /// # Errors
    ///
    /// A workflow id already in use fails with
    /// [`Error::WorkflowAlreadyExists`], whose `run_id` names the execution
    /// holding it. Any other refusal is returned as the server's status.
    pub async fn start_workflow_with_options(
        &self,
        opts: StartWorkflowOpts,
    ) -> Result<WorkflowHandle> {
        self.start(crate::wire::client::start_request(opts, &self.namespace))
            .await
    }

    /// Starts several workflows in a single batch transaction.
    ///
    /// Returns one handle per started workflow.
    ///
    /// # Errors
    ///
    /// Returns the server's status unchanged. A batch has no single workflow
    /// to attribute a refusal to.
    pub async fn batch_start_workflows(
        &self,
        workflows: Vec<StartWorkflowOpts>,
    ) -> Result<Vec<WorkflowHandle>> {
        use orcher_proto::orcher::v1::BatchStartWorkflowRequest;

        let queues: Vec<(String, String)> = workflows
            .iter()
            .map(|opts| (self.namespace.clone(), opts.task_queue.clone()))
            .collect();
        let batch_request = BatchStartWorkflowRequest {
            workflows: workflows
                .into_iter()
                .map(|opts| {
                    let mut request = crate::wire::client::start_request(opts, &self.namespace);
                    seal(self.seal.as_ref(), &mut request.input)?;
                    Ok(request)
                })
                .collect::<Result<_>>()?,
            ..Default::default()
        };

        let response = self
            .client
            .clone()
            .batch_start_workflow(self.call(batch_request))
            .await
            // No single workflow to attribute a NOT_FOUND to here, so the status
            // stays opaque rather than being misfiled against an arbitrary id.
            .map_err(crate::wire::status::error)?;
        for (namespace, task_queue) in &queues {
            self.check_queue(namespace, task_queue);
        }

        let executions = response.into_inner().executions;
        let handles = executions
            .into_iter()
            .map(|exec| WorkflowHandle {
                client: self.clone(),
                execution: WorkflowExecution::new(exec.workflow_id, exec.execution_id),
            })
            .collect();

        Ok(handles)
    }

    /// Sends an event with a JSON-serialized payload to a running workflow.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow to send event to
    /// * `run_id` - Run to target; `None` targets the latest run
    /// * `event_name` - Name of the event
    /// * `input` - Event payload
    pub async fn send_event<T: serde::Serialize>(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        event_name: impl Into<String>,
        input: T,
    ) -> Result<()> {
        let input_bytes = serde_json::to_vec(&input)
            .map_err(|e| Error::serialization(format!("Failed to serialize input: {}", e)))?;
        self.send_event_raw(workflow_id, run_id, event_name, input_bytes)
            .await
    }

    /// Sends an event whose payload is already encoded to a running workflow.
    pub async fn send_event_raw(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        event_name: impl Into<String>,
        input_bytes: Vec<u8>,
    ) -> Result<()> {
        let workflow_id: String = workflow_id.into();
        let mut input_bytes = input_bytes;
        seal(self.seal.as_ref(), &mut input_bytes)?;
        let request = SendEventRequest {
            workflow_id: workflow_id.clone(),
            execution_id: run_id.unwrap_or_default(),
            namespace: self.namespace.clone(),
            event_name: event_name.into(),
            payload: input_bytes,
            request_id: uuid::Uuid::new_v4().to_string(),
            ..Default::default()
        };

        self.client
            .clone()
            .send_event(self.call(request))
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?;

        Ok(())
    }

    /// Queries a running workflow.
    ///
    /// Arguments are sent as JSON and the result is decoded from JSON.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow to query
    /// * `run_id` - Optional run ID
    /// * `query_name` - Name of the query handler
    /// * `args` - Query arguments
    pub async fn query_workflow<T: serde::Serialize, R: for<'de> serde::Deserialize<'de>>(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        query_name: impl Into<String>,
        args: T,
    ) -> Result<R> {
        let args_bytes = serde_json::to_vec(&args)
            .map_err(|e| Error::serialization(format!("Failed to serialize args: {}", e)))?;
        let result_bytes = self
            .query_workflow_raw(workflow_id, run_id, query_name, args_bytes)
            .await?;
        serde_json::from_slice(&result_bytes).map_err(|e| {
            Error::deserialization(format!(
                "Failed to deserialize result: {}",
                crate::payload::read_failure::<R>(&e)
            ))
        })
    }

    /// Queries a running workflow with arguments already encoded, and returns
    /// the answer as it was encoded.
    ///
    /// A query an engine that is stopping took back undelivered is sent
    /// again within the client's timeout; any other failure is returned at
    /// once.
    pub async fn query_workflow_raw(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        query_name: impl Into<String>,
        args_bytes: Vec<u8>,
    ) -> Result<Vec<u8>> {
        let workflow_id: String = workflow_id.into();
        let mut args_bytes = args_bytes;
        seal(self.seal.as_ref(), &mut args_bytes)?;
        let request = QueryWorkflowRequest {
            workflow_id: workflow_id.clone(),
            execution_id: run_id.unwrap_or_default(),
            namespace: self.namespace.clone(),
            query_type: query_name.into(),
            query_args: args_bytes,
            ..Default::default()
        };

        // A query changes nothing, so it is safe to send again.
        let response = self
            .sent_until_available(request, |request| {
                let mut client = self.client.clone();
                async move { client.query_workflow(request).await }
            })
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?;

        let mut result = response.into_inner().result;
        open(self.seal.as_ref(), &mut result)?;
        Ok(result)
    }

    /// Reads a stream a workflow run's tasks write, from `opts.offset`.
    ///
    /// `run_id` `None` reads the workflow's latest run. To follow a stream
    /// live, read again from `next_offset` with a wait until the read comes
    /// back `closed`; then, when `successor_run_id` is set, go on with that
    /// run from offset 0.
    ///
    /// # Errors
    ///
    /// Returns [`Error::WorkflowNotFound`] when no workflow has that id, and
    /// a codec error when a chunk cannot be opened.
    pub async fn read_run_stream(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        opts: crate::client::StreamReadOpts,
    ) -> Result<crate::client::StreamRead> {
        use crate::client::stream;
        let workflow_id: String = workflow_id.into();
        let request = ReadRunStreamRequest {
            namespace: self.namespace.clone(),
            workflow_id: workflow_id.clone(),
            execution_id: run_id.unwrap_or_default(),
            stream: opts.stream,
            offset: opts.offset,
            max_chunks: opts.max_chunks,
            wait: crate::wire::stream::wait(opts.wait),
            ..Default::default()
        };
        let mut call = tonic::Request::new(request);
        call.set_timeout(stream::read_timeout(self.timeout, opts.wait));
        let read = self
            .client
            .clone()
            .read_run_stream(call)
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?
            .into_inner();
        Ok(crate::client::StreamRead {
            chunks: crate::wire::stream::chunks(self.seal.as_ref(), read.chunks)?,
            next_offset: read.next_offset,
            closed: read.closed,
            run_id: read.execution_id,
            successor_run_id: read.successor_execution_id,
            first_available_offset: 0,
        })
    }

    /// Sends an update to a running workflow and waits for its result.
    ///
    /// Updates are synchronous mutations: they can read and modify workflow
    /// state, and their results are journaled so replay reproduces them.
    ///
    /// # Errors
    ///
    /// Returns an internal error carrying the handler's message if the
    /// workflow rejects the update.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow to update
    /// * `run_id` - Optional run ID
    /// * `update_name` - Name of the update handler
    /// * `args` - Update arguments
    pub async fn update_workflow<T: serde::Serialize, R: for<'de> serde::Deserialize<'de>>(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        update_name: impl Into<String>,
        args: T,
    ) -> Result<R> {
        self.update_workflow_with(
            workflow_id,
            run_id,
            update_name,
            args,
            UpdateWorkflowOpts::default(),
        )
        .await
    }

    /// Sends an update with the options in [`UpdateWorkflowOpts`], such as
    /// the id it is known by, and waits for its result.
    ///
    /// # Errors
    ///
    /// Returns an internal error carrying the handler's message if the
    /// workflow rejects the update.
    pub async fn update_workflow_with<T: serde::Serialize, R: for<'de> serde::Deserialize<'de>>(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        update_name: impl Into<String>,
        args: T,
        opts: UpdateWorkflowOpts,
    ) -> Result<R> {
        let args_bytes = serde_json::to_vec(&args)
            .map_err(|e| Error::serialization(format!("Failed to serialize args: {}", e)))?;
        let result_bytes = self
            .update_workflow_raw_with(workflow_id, run_id, update_name, args_bytes, opts)
            .await?;
        serde_json::from_slice(&result_bytes).map_err(|e| {
            Error::deserialization(format!(
                "Failed to deserialize update result: {}",
                crate::payload::read_failure::<R>(&e)
            ))
        })
    }

    /// Sends an update with arguments already encoded to a running workflow,
    /// and returns its result as it was encoded.
    ///
    /// Each call is one update under an id of its own. An engine that is
    /// stopping takes back an update no worker was handed yet and says so;
    /// the update is then sent again under the same id, within the client's
    /// timeout. Any other failure is returned at once, never sent again.
    ///
    /// # Errors
    ///
    /// Returns an internal error carrying the handler's message if the
    /// workflow rejects the update.
    pub async fn update_workflow_raw(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        update_name: impl Into<String>,
        args_bytes: Vec<u8>,
    ) -> Result<Vec<u8>> {
        self.update_workflow_raw_with(
            workflow_id,
            run_id,
            update_name,
            args_bytes,
            UpdateWorkflowOpts::default(),
        )
        .await
    }

    /// Sends an update with arguments already encoded and the options in
    /// [`UpdateWorkflowOpts`], and returns its result as it was encoded.
    ///
    /// # Errors
    ///
    /// Returns an internal error carrying the handler's message if the
    /// workflow rejects the update.
    pub async fn update_workflow_raw_with(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        update_name: impl Into<String>,
        args_bytes: Vec<u8>,
        opts: UpdateWorkflowOpts,
    ) -> Result<Vec<u8>> {
        let workflow_id: String = workflow_id.into();
        let mut args_bytes = args_bytes;
        seal(self.seal.as_ref(), &mut args_bytes)?;
        let request = UpdateWorkflowRequest {
            workflow_id: workflow_id.clone(),
            execution_id: run_id.unwrap_or_default(),
            namespace: self.namespace.clone(),
            update_type: update_name.into(),
            args: args_bytes,
            // The caller's, or chosen here rather than by the engine, so
            // every attempt is the same update. It is sent again only when
            // the engine took it back with no worker holding it.
            update_id: opts
                .update_id
                .filter(|id| !id.is_empty())
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            ..Default::default()
        };

        let response = self
            .sent_until_available(request, |request| {
                let mut client = self.client.clone();
                async move { client.update_workflow(request).await }
            })
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?;

        let inner = response.into_inner();
        match inner.outcome {
            Some(update_workflow_response::Outcome::Result(mut result_bytes)) => {
                open(self.seal.as_ref(), &mut result_bytes)?;
                Ok(result_bytes)
            }
            // An engine from before `rejected` never sets it: every failed
            // update from one is reported as failed.
            Some(update_workflow_response::Outcome::Failure(failure)) => {
                let message = failure.message;
                let error_type = Some(failure.failure_type).filter(|kind| !kind.is_empty());
                Err(if inner.rejected {
                    Error::UpdateRejected {
                        message,
                        error_type,
                    }
                } else {
                    Error::UpdateFailed {
                        message,
                        error_type,
                    }
                })
            }
            None => Err(Error::internal("No outcome in update response")),
        }
    }

    /// Returns a workflow's current status.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow
    /// * `run_id` - Optional run ID
    pub async fn get_workflow_status(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
    ) -> Result<WorkflowStatus> {
        let workflow_id: String = workflow_id.into();
        let request = GetWorkflowStatusRequest {
            workflow_id: workflow_id.clone(),
            execution_id: run_id.unwrap_or_default(),
            namespace: self.namespace.clone(),
            ..Default::default()
        };

        let response = self
            .client
            .clone()
            .get_workflow_status(self.call(request))
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?;

        Ok(crate::wire::client::status(response.into_inner().status))
    }

    /// Requests cancellation of a workflow execution.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow to cancel
    /// * `run_id` - Optional run ID
    pub async fn cancel_workflow(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
    ) -> Result<()> {
        self.cancel_workflow_with(workflow_id, run_id, CancelWorkflowOpts::default())
            .await
    }

    /// Requests cancellation of a workflow execution with the options in
    /// [`CancelWorkflowOpts`].
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow to cancel
    /// * `run_id` - Optional run ID
    /// * `opts` - How the cancellation is carried out
    pub async fn cancel_workflow_with(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        opts: CancelWorkflowOpts,
    ) -> Result<()> {
        let workflow_id: String = workflow_id.into();
        let request = cancel_request(&self.namespace, &workflow_id, run_id, opts);

        self.client
            .clone()
            .cancel_workflow(self.call(request))
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?;

        Ok(())
    }

    /// Returns detailed metadata about a workflow execution.
    ///
    /// The description includes execution info, counts of pending tasks,
    /// timers, and events, and the execution's configuration.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow
    /// * `run_id` - Optional run ID
    pub async fn describe_workflow(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
    ) -> Result<WorkflowExecutionDescription> {
        let workflow_id: String = workflow_id.into();
        let request = DescribeWorkflowExecutionRequest {
            workflow_id: workflow_id.clone(),
            execution_id: run_id.unwrap_or_default(),
            namespace: self.namespace.clone(),
            ..Default::default()
        };

        let response = self
            .query_client
            .clone()
            .describe_workflow_execution(self.call(request))
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?;

        WorkflowExecutionDescription::from_proto(response.into_inner())
    }

    /// Returns every attempt of every task the workflow scheduled, as the
    /// engine records them: status, attempt, error, and the details of the
    /// last heartbeat each attempt's code sent.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow
    /// * `run_id` - Optional run ID
    pub async fn task_executions(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
    ) -> Result<Vec<TaskExecutionInfo>> {
        let workflow_id: String = workflow_id.into();
        let execution_id = run_id.unwrap_or_default();
        let mut tasks = Vec::new();
        let mut next_page_token = Vec::new();
        loop {
            let request = GetTaskExecutionsRequest {
                namespace: self.namespace.clone(),
                workflow_id: workflow_id.clone(),
                execution_id: execution_id.clone(),
                next_page_token,
                ..Default::default()
            };
            let response = self
                .query_client
                .clone()
                .get_task_executions(self.call(request))
                .await
                .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?
                .into_inner();
            tasks.extend(
                response
                    .tasks
                    .into_iter()
                    .map(TaskExecutionInfo::from_proto),
            );
            if response.next_page_token.is_empty() {
                return Ok(tasks);
            }
            next_page_token = response.next_page_token;
        }
    }

    /// Lists workflow executions, optionally filtered.
    ///
    /// Returns one page of workflow summaries; pass the page's
    /// `next_page_token` back to fetch the following page. A page size of 0
    /// requests 100 results.
    ///
    /// # Arguments
    ///
    /// * `options` - Filter, sort, and pagination options
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use orcher_sdk_core::client::WorkflowClient;
    /// # use orcher_sdk_core::types::ListWorkflowsOptions;
    /// # async fn example(client: WorkflowClient) -> Result<(), Box<dyn std::error::Error>> {
    /// // List OrderProcessing workflows, 50 per page
    /// let page = client
    ///     .list_workflows(
    ///         ListWorkflowsOptions::default()
    ///             .with_workflow_type("OrderProcessing")
    ///             .with_page_size(50),
    ///     )
    ///     .await?;
    ///
    /// for exec in &page.executions {
    ///     println!("{}: {:?}", exec.workflow_id, exec.status);
    /// }
    ///
    /// // Fetch the following page, if there is one
    /// if page.has_more() {
    ///     let next = client
    ///         .list_workflows(ListWorkflowsOptions::default().with_next_page_token(page.next_page_token))
    ///         .await?;
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn list_workflows(&self, options: ListWorkflowsOptions) -> Result<WorkflowListPage> {
        // No run is listed as unknown: that is only how a status this
        // version doesn't know reads. A filter of nothing else matches none.
        let asked = !options.status_filter.is_empty();
        let status_filter: Vec<i32> = options
            .status_filter
            .into_iter()
            .filter(|status| *status != WorkflowStatus::Unknown)
            .map(crate::wire::client::status_number)
            .collect();
        if asked && status_filter.is_empty() {
            return Ok(WorkflowListPage {
                executions: Vec::new(),
                next_page_token: Vec::new(),
            });
        }

        let request = ListWorkflowsRequest {
            namespace: self.namespace.clone(),
            page_size: if options.page_size > 0 {
                options.page_size
            } else {
                100
            },
            next_page_token: options.next_page_token,
            workflow_type: options.workflow_type.unwrap_or_default(),
            task_queue: options.task_queue.unwrap_or_default(),
            status_filter,
            start_time_begin: None,
            start_time_end: None,
            sort_order: options
                .sort_order
                .map(crate::wire::client::sort_order)
                .unwrap_or(0),
            ..Default::default()
        };

        let response = self
            .query_client
            .clone()
            .list_workflows(self.call(request))
            .await
            // No single workflow to attribute a NOT_FOUND to here, so the status
            // stays opaque rather than being misfiled against an arbitrary id.
            .map_err(crate::wire::status::error)?;

        Ok(WorkflowListPage::from_list_response(response.into_inner()))
    }

    /// Searches workflow executions with a SQL-like query string.
    ///
    /// The query can filter on workflow attributes, including custom labels.
    /// A page size of 0 requests 100 results.
    ///
    /// # Arguments
    ///
    /// * `query` - SQL-like query string
    /// * `options` - Pagination options
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use orcher_sdk_core::client::WorkflowClient;
    /// # use orcher_sdk_core::types::SearchWorkflowsOptions;
    /// # async fn example(client: WorkflowClient) -> Result<(), Box<dyn std::error::Error>> {
    /// let page = client.search_workflows(
    ///     "WorkflowType = 'OrderProcessing' AND Status = 'Running'",
    ///     SearchWorkflowsOptions::default(),
    /// ).await?;
    ///
    /// println!("Found {} workflows", page.executions.len());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn search_workflows(
        &self,
        query: impl Into<String>,
        options: SearchWorkflowsOptions,
    ) -> Result<WorkflowListPage> {
        let request = SearchWorkflowsRequest {
            namespace: self.namespace.clone(),
            page_size: if options.page_size > 0 {
                options.page_size
            } else {
                100
            },
            next_page_token: options.next_page_token,
            query: query.into(),
            sort_fields: vec![],
            ..Default::default()
        };

        let response = self
            .query_client
            .clone()
            .search_workflows(self.call(request))
            .await
            // No single workflow to attribute a NOT_FOUND to here, so the status
            // stays opaque rather than being misfiled against an arbitrary id.
            .map_err(crate::wire::status::error)?;

        Ok(WorkflowListPage::from_search_response(
            response.into_inner(),
        ))
    }

    /// Terminates a workflow execution.
    ///
    /// # Arguments
    ///
    /// * `workflow_id` - ID of the workflow to terminate
    /// * `run_id` - Optional run ID
    /// * `reason` - Reason for termination
    pub async fn terminate_workflow(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        reason: impl Into<String>,
    ) -> Result<()> {
        let workflow_id: String = workflow_id.into();
        let request = TerminateWorkflowRequest {
            workflow_id: workflow_id.clone(),
            execution_id: run_id.unwrap_or_default(),
            namespace: self.namespace.clone(),
            reason: reason.into(),
            details: vec![],
            ..Default::default()
        };

        self.client
            .clone()
            .terminate_workflow(self.call(request))
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?;

        Ok(())
    }

    /// Resets a workflow to a journal point and re-executes it from there.
    ///
    /// Returns the execution id of the run the reset creates.
    pub async fn reset_workflow(
        &self,
        workflow_id: impl Into<String>,
        run_id: Option<String>,
        target_event_id: i64,
        reason: impl Into<String>,
    ) -> Result<String> {
        let workflow_id: String = workflow_id.into();
        let request = ResetWorkflowRequest {
            workflow_id: workflow_id.clone(),
            execution_id: run_id.unwrap_or_default(),
            namespace: self.namespace.clone(),
            target_event_id,
            reason: reason.into(),
            ..Default::default()
        };

        let response = self
            .client
            .clone()
            .reset_workflow(self.call(request))
            .await
            .map_err(|s| crate::wire::status::for_workflow(s, &workflow_id))?;

        Ok(response.into_inner().new_execution_id)
    }
}

/// Handle to one workflow execution.
///
/// Every method targets this specific run.
#[derive(Clone)]
pub struct WorkflowHandle {
    client: WorkflowClient,
    execution: WorkflowExecution,
}

impl WorkflowHandle {
    /// Creates a handle for an execution that already exists.
    ///
    /// Use this when you have a workflow id and run id and want to interact
    /// with that run without starting one.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use orcher_sdk_core::client::WorkflowHandle;
    /// # use orcher_sdk_core::types::WorkflowExecution;
    /// # use orcher_sdk_core::{ConnectOptions, Connection};
    /// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
    /// let client = Connection::lazy(ConnectOptions::new("http://localhost:50051"))?.workflow_client();
    /// let execution = WorkflowExecution::new("workflow-123", "run-456");
    /// let handle = WorkflowHandle::new(client, execution);
    /// # Ok(())
    /// # }
    /// ```
    pub fn new(client: WorkflowClient, execution: WorkflowExecution) -> Self {
        Self { client, execution }
    }

    /// Returns the execution identifier.
    pub fn execution(&self) -> &WorkflowExecution {
        &self.execution
    }

    /// Returns the workflow id.
    pub fn workflow_id(&self) -> &str {
        &self.execution.workflow_id
    }

    /// Returns the run id.
    pub fn run_id(&self) -> &str {
        &self.execution.run_id
    }

    /// Waits for the workflow to finish and returns its JSON-decoded result.
    ///
    /// The wait has no deadline: it lasts as long as the workflow runs, and
    /// survives lost connections. Use
    /// [`result_with_timeout`](Self::result_with_timeout) to bound it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::WorkflowExecutionFailed`] if the workflow failed, and
    /// a deserialization error if the result does not decode as `T`.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use orcher_sdk_core::client::WorkflowHandle;
    /// # async fn example(handle: WorkflowHandle) -> Result<(), Box<dyn std::error::Error>> {
    /// let result: serde_json::Value = handle.result().await?;
    /// println!("Workflow completed with result: {:?}", result);
    /// # Ok(())
    /// # }
    /// ```
    pub async fn result<T: for<'de> serde::Deserialize<'de>>(&self) -> Result<T> {
        let bytes = self.result_bytes_until(None).await?;
        serde_json::from_slice(&bytes).map_err(|e| {
            Error::deserialization(format!(
                "Failed to deserialize result: {}",
                crate::payload::read_failure::<T>(&e)
            ))
        })
    }

    /// Waits for the workflow's result, giving up after `timeout`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Timeout`] if the workflow has not reached a terminal
    /// state in time, and otherwise the same errors as
    /// [`result`](Self::result).
    pub async fn result_with_timeout<T: for<'de> serde::Deserialize<'de>>(
        &self,
        timeout: std::time::Duration,
    ) -> Result<T> {
        let bytes = self
            .result_bytes_until(Some(tokio::time::Instant::now() + timeout))
            .await?;
        serde_json::from_slice(&bytes).map_err(|e| {
            Error::deserialization(format!(
                "Failed to deserialize result: {}",
                crate::payload::read_failure::<T>(&e)
            ))
        })
    }

    /// Waits for a terminal result using the client's polling loop in
    /// [`WorkflowClient::get_workflow_result_until`].
    async fn result_bytes_until(&self, deadline: Option<tokio::time::Instant>) -> Result<Vec<u8>> {
        self.client
            .get_workflow_result_until(
                self.execution.workflow_id.clone(),
                self.execution.run_id.clone(),
                deadline,
            )
            .await
    }

    /// Returns the workflow's current status.
    pub async fn status(&self) -> Result<WorkflowStatus> {
        self.client
            .get_workflow_status(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
            )
            .await
    }

    /// Sends an event to this workflow.
    pub async fn send_event<T: serde::Serialize>(
        &self,
        event_name: impl Into<String>,
        input: T,
    ) -> Result<()> {
        self.client
            .send_event(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
                event_name,
                input,
            )
            .await
    }

    /// Queries this workflow.
    pub async fn query<T: serde::Serialize, R: for<'de> serde::Deserialize<'de>>(
        &self,
        query_name: impl Into<String>,
        args: T,
    ) -> Result<R> {
        self.client
            .query_workflow(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
                query_name,
                args,
            )
            .await
    }

    /// Sends an update to this workflow and waits for its result.
    pub async fn update<T: serde::Serialize, R: for<'de> serde::Deserialize<'de>>(
        &self,
        update_name: impl Into<String>,
        args: T,
    ) -> Result<R> {
        self.client
            .update_workflow(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
                update_name,
                args,
            )
            .await
    }

    /// Requests cancellation of this workflow.
    pub async fn cancel(&self) -> Result<()> {
        self.cancel_with(CancelWorkflowOpts::default()).await
    }

    /// Requests cancellation of this workflow with the options in
    /// [`CancelWorkflowOpts`].
    pub async fn cancel_with(&self, opts: CancelWorkflowOpts) -> Result<()> {
        self.client
            .cancel_workflow_with(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
                opts,
            )
            .await
    }

    /// Returns detailed metadata about this execution.
    ///
    /// The description includes status, timing, configuration, and counts of
    /// pending tasks, timers, and events.
    pub async fn describe(&self) -> Result<WorkflowExecutionDescription> {
        self.client
            .describe_workflow(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
            )
            .await
    }

    /// Returns every attempt of every task this execution scheduled; see
    /// [`WorkflowClient::task_executions`].
    pub async fn task_executions(&self) -> Result<Vec<TaskExecutionInfo>> {
        self.client
            .task_executions(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
            )
            .await
    }

    /// Terminates this workflow.
    pub async fn terminate(&self, reason: impl Into<String>) -> Result<()> {
        self.client
            .terminate_workflow(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
                reason,
            )
            .await
    }

    /// Resets this workflow to a journal point and re-executes it from there.
    ///
    /// The journal is replayed up to and including `target_event_id`, then
    /// fresh decisions are made from that point. The current execution ends
    /// with terminal status `reset`.
    ///
    /// Returns the execution id of the run the reset creates.
    pub async fn reset(&self, target_event_id: i64, reason: impl Into<String>) -> Result<String> {
        self.client
            .reset_workflow(
                &self.execution.workflow_id,
                Some(self.execution.run_id.clone()),
                target_event_id,
                reason,
            )
            .await
    }
}

/// The caller's answer from the engine's final word on a workflow: its
/// result, or an error saying how it ended without one.
///
/// The engine sends the run's status with every answer. It used to be
/// dropped, so a cancelled, terminated or timed-out run all read as "failed"
/// unless the caller asked for the status again. A timed-out run comes with
/// no outcome at all, which read as an internal error.
fn result_from_answer(
    answer: orcher_proto::orcher::v1::GetWorkflowResultResponse,
) -> Result<Vec<u8>> {
    use orcher_proto::orcher::v1::get_workflow_result_response::Outcome;
    let reported = crate::wire::client::status(answer.status);
    match answer.outcome {
        Some(Outcome::Result(result)) => Ok(result),
        // An engine that sends no status (or a non-final one) with an error
        // has still reported a failure.
        Some(Outcome::Error(message)) => {
            let status = if reported.is_terminal() {
                reported
            } else {
                WorkflowStatus::Failed
            };
            Err(Error::workflow_ended(status, message))
        }
        None if reported.is_terminal() && reported != WorkflowStatus::Completed => Err(
            Error::workflow_ended(reported, ended_without_message(reported)),
        ),
        None => Err(Error::internal("Workflow result missing outcome")),
    }
}

/// What to say about a run that ended without a result and without a reason.
fn ended_without_message(status: WorkflowStatus) -> &'static str {
    match status {
        WorkflowStatus::Cancelled => "Workflow was canceled",
        WorkflowStatus::Terminated => "Workflow was terminated",
        WorkflowStatus::TimedOut => "Workflow timed out",
        _ => "Workflow ended without a result",
    }
}

/// The metadata an engine sets on an UNAVAILABLE answer to say it took the
/// call back with no worker holding it, so sending it again is safe.
const RETRY_METADATA: &str = "x-orcher-retry";
/// Its value for a call no worker was handed.
const NOT_DELIVERED: &str = "not-delivered";

/// Whether `status` is an engine saying it took the call back undelivered.
fn not_delivered(status: &tonic::Status) -> bool {
    status.code() == tonic::Code::Unavailable
        && status
            .metadata()
            .get(RETRY_METADATA)
            .and_then(|value| value.to_str().ok())
            == Some(NOT_DELIVERED)
}

#[cfg(test)]
mod tests {
    mod result_from_answer {
        use super::super::result_from_answer;
        use crate::error::Error;
        use crate::types::WorkflowStatus;
        use orcher_proto::orcher::v1::{
            get_workflow_result_response::Outcome, GetWorkflowResultResponse,
            WorkflowStatus as Wire,
        };

        fn answer(status: Wire, outcome: Option<Outcome>) -> GetWorkflowResultResponse {
            GetWorkflowResultResponse {
                status: status as i32,
                outcome,
                ..Default::default()
            }
        }

        fn ended(result: crate::error::Result<Vec<u8>>) -> (WorkflowStatus, String) {
            match result {
                Err(Error::WorkflowExecutionFailed {
                    status, message, ..
                }) => (status, message),
                other => panic!("expected the run's end, got {other:?}"),
            }
        }

        #[test]
        fn a_result_is_returned() {
            let result = result_from_answer(answer(
                Wire::Completed,
                Some(Outcome::Result(b"7".to_vec())),
            ));
            assert_eq!(result.unwrap(), b"7");
        }

        #[test]
        fn each_way_of_ending_is_reported_as_itself() {
            for (wire, expected) in [
                (Wire::Failed, WorkflowStatus::Failed),
                (Wire::Canceled, WorkflowStatus::Cancelled),
                (Wire::Terminated, WorkflowStatus::Terminated),
                (Wire::TimedOut, WorkflowStatus::TimedOut),
            ] {
                let (status, message) = ended(result_from_answer(answer(
                    wire,
                    Some(Outcome::Error("why".into())),
                )));
                assert_eq!(status, expected);
                assert_eq!(message, "why");
            }
        }

        /// The engine sends a timed-out run's status with no outcome.
        #[test]
        fn a_timed_out_run_without_an_outcome_is_a_timeout_not_an_internal_error() {
            let error = result_from_answer(answer(Wire::TimedOut, None)).unwrap_err();
            assert_eq!(error.workflow_status(), Some(WorkflowStatus::TimedOut));
            assert!(error.to_string().contains("timed out"), "{error}");
        }

        /// An engine that sends no status still reported a failure.
        #[test]
        fn an_error_without_a_status_is_a_failure() {
            let (status, _) = ended(result_from_answer(answer(
                Wire::Unspecified,
                Some(Outcome::Error("boom".into())),
            )));
            assert_eq!(status, WorkflowStatus::Failed);
        }

        #[test]
        fn no_outcome_for_a_completed_or_running_run_is_still_an_internal_error() {
            for wire in [Wire::Completed, Wire::Running, Wire::Unspecified] {
                let error = result_from_answer(answer(wire, None)).unwrap_err();
                assert_eq!(error.workflow_status(), None, "{wire:?}");
            }
        }
    }

    use super::*;

    #[test]
    fn a_cancellation_sets_no_cleanup_limit_by_default() {
        let request = cancel_request("ns", "order-1", None, CancelWorkflowOpts::default());
        assert_eq!(request.workflow_id, "order-1");
        assert_eq!(request.namespace, "ns");
        assert_eq!(request.execution_id, "");
        assert_eq!(request.cleanup_timeout, None);
        assert!(!request.request_id.is_empty());
    }

    #[test]
    fn a_cancellation_carries_its_cleanup_limit() {
        let request = cancel_request(
            "ns",
            "order-1",
            Some("run-1".into()),
            CancelWorkflowOpts::default().with_cleanup_timeout(Duration::from_millis(90_500)),
        );
        assert_eq!(request.execution_id, "run-1");
        assert_eq!(
            request.cleanup_timeout,
            Some(prost_types::Duration {
                seconds: 90,
                nanos: 500_000_000,
            })
        );
    }

    #[test]
    fn test_workflow_execution_display() {
        let execution = WorkflowExecution::new("test-workflow", "test-run");
        assert_eq!(execution.workflow_id, "test-workflow");
        assert_eq!(execution.run_id, "test-run");
    }

    /// A start refused because its id is in use says so and names the run
    /// holding the id, so a caller that means to start the workflow once can
    /// tell it apart from a failure.
    #[test]
    fn a_refused_start_names_the_run_in_the_way() {
        let mut metadata = tonic::metadata::MetadataMap::new();
        metadata.insert(
            crate::error::EXECUTION_ID_METADATA_KEY,
            "run-1".parse().unwrap(),
        );
        let err = start_error(
            tonic::Status::with_metadata(tonic::Code::AlreadyExists, "running", metadata),
            "order-1",
        );
        match err {
            Error::WorkflowAlreadyExists {
                workflow_id,
                run_id,
            } => {
                assert_eq!(workflow_id, "order-1");
                assert_eq!(run_id.as_deref(), Some("run-1"));
            }
            other => panic!("expected WorkflowAlreadyExists, got {other:?}"),
        }
    }

    /// Any other refusal of a start is about the request or its namespace,
    /// not a workflow, and stays an opaque status.
    #[test]
    fn other_start_refusals_stay_opaque() {
        let err = start_error(tonic::Status::not_found("namespace"), "order-1");
        assert!(matches!(err, Error::Status(ref s) if s.code() == crate::error::Code::NotFound));
    }

    /// A call the engine does not answer in the client's timeout fails at
    /// the timeout, as a timeout, not when the connection's own limit runs
    /// out.
    #[tokio::test]
    async fn a_call_ends_at_the_clients_timeout() {
        // Accepts connections and never answers.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let client = crate::client::Connection::lazy(crate::client::ConnectOptions::new(format!(
            "http://{addr}"
        )))
        .unwrap()
        .workflow_client()
        .with_timeout(Duration::from_millis(300));

        let started = std::time::Instant::now();
        let error = tokio::time::timeout(
            Duration::from_secs(10),
            client.get_workflow_status("wf", None),
        )
        .await
        .expect("the call outlived its timeout")
        .unwrap_err();
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(matches!(error, Error::Timeout { .. }), "{error:?}");
        assert!(error.is_retryable());
    }
}
