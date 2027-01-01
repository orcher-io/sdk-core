//! Responses that language SDKs send back to ORCHER Core after processing an
//! `ExecutionRequest`.
//!
//! ## Flow
//!
//! ```text
//! Language SDK processes ExecutionRequest
//!        ↓
//! Creates ExecutionResult with Commands
//!        ↓
//! Returns to ORCHER Core
//!        ↓
//! Core sends Commands to Server
//! ```

use crate::types::Payload;
pub use crate::types::WorkflowRetryPolicy;
use serde::{Deserialize, Serialize};
use std::time::Duration;

/// The language SDK's response to an `ExecutionRequest`.
///
/// Carries the outcome of running the workflow code and the commands the workflow wants
/// performed, such as scheduling tasks or starting timers.
///
/// Built with [`ExecutionResult::success`] or [`ExecutionResult::failed`], or deserialized
/// from what a language SDK sends.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ExecutionResult {
    /// Run ID of the request this result answers.
    pub run_id: String,

    /// Whether the workflow code ran without error.
    pub successful: bool,

    /// Commands to send to the server, in order.
    pub commands: Vec<Command>,

    /// Responses to the queries in the request, if any.
    pub query_responses: Vec<QueryResponse>,

    /// Results of the updates in the request, if any. Defaults to empty when absent on
    /// the wire.
    #[serde(default)]
    pub update_results: Vec<UpdateResponse>,

    /// The error, if execution failed.
    pub error: Option<ExecutionError>,

    /// Set when the workflow wants to restart as a fresh run.
    pub restart_fresh: Option<RestartFreshRequest>,

    /// The id of every step the workflow code reached in this activation, in the order it
    /// reached them: each task, timer and child workflow it called for, whether the journal
    /// already held the step's outcome or the step is issued in `commands`. A wait for an
    /// event with a deadline reached its deadline timer whichever of the two came first.
    ///
    /// The driver checks it against the steps the journal recorded: a recorded step the
    /// code did not reach, in an activation that issues new work or ends the workflow, means
    /// the code no longer does what it did when the journal was written. `None` (absent on
    /// the wire) when the SDK does not report it, and then only the commands are checked.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reached_steps: Option<Vec<String>>,

    /// What the workflow code said of each call the journal already answered: the work it
    /// called for there, to compare with the work the journal recorded. Filled by the
    /// kernel from the language SDK's answer and never sent on.
    #[serde(skip)]
    pub(crate) answered_calls: Vec<AnsweredCall>,
}

/// A call the workflow code made that the journal already answered, as far as the language
/// SDK said what the call was for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AnsweredCall {
    /// The kind of step called for.
    pub(crate) kind: AnsweredKind,
    /// The step's id: a task's or timer's step id, a child's workflow id.
    pub(crate) step_id: String,
    /// The task type or child workflow type called for, when the SDK said.
    pub(crate) work_type: Option<String>,
    /// The timer's length, when the SDK said.
    pub(crate) duration: Option<Duration>,
}

/// The kind of step an [`AnsweredCall`] called for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AnsweredKind {
    /// A task.
    Task,
    /// A timer.
    Timer,
    /// A child workflow.
    Child,
}

impl ExecutionResult {
    /// Creates a successful result carrying the given commands.
    pub fn success(run_id: String, commands: Vec<Command>) -> Self {
        Self {
            run_id,
            successful: true,
            commands,
            query_responses: Vec::new(),
            update_results: Vec::new(),
            error: None,
            restart_fresh: None,
            reached_steps: None,
            answered_calls: Vec::new(),
        }
    }

    /// Creates a failed result carrying the given error and no commands.
    pub fn failed(run_id: String, error: ExecutionError) -> Self {
        Self {
            run_id,
            successful: false,
            commands: Vec::new(),
            query_responses: Vec::new(),
            update_results: Vec::new(),
            error: Some(error),
            restart_fresh: None,
            reached_steps: None,
            answered_calls: Vec::new(),
        }
    }

    /// Reports the steps the workflow code reached; see
    /// [`reached_steps`](Self::reached_steps).
    pub fn set_reached_steps(&mut self, steps: Vec<String>) {
        self.reached_steps = Some(steps);
    }

    /// Appends a command.
    pub fn add_command(&mut self, command: Command) {
        self.commands.push(command);
    }

    /// Appends a query response.
    pub fn add_query_response(&mut self, response: QueryResponse) {
        self.query_responses.push(response);
    }

    /// Asks for the workflow to restart as a fresh run.
    pub fn set_restart_fresh(&mut self, request: RestartFreshRequest) {
        self.restart_fresh = Some(request);
    }

    /// Returns `true` if the result has at least one command.
    pub fn has_commands(&self) -> bool {
        !self.commands.is_empty()
    }

    /// Appends an update response.
    pub fn add_update_response(&mut self, response: UpdateResponse) {
        self.update_results.push(response);
    }

    /// Returns `true` if the result has at least one query response.
    pub fn has_query_responses(&self) -> bool {
        !self.query_responses.is_empty()
    }

    /// Returns `true` if the result has at least one update result.
    pub fn has_update_results(&self) -> bool {
        !self.update_results.is_empty()
    }
}

/// An instruction from workflow code to the server.
///
/// Commands carry the workflow's orchestration decisions and side effects.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Command {
    /// Schedule a task.
    ScheduleTask(ScheduleTaskCommand),

    /// Start a timer.
    StartTimer(StartTimerCommand),

    /// Cancel a timer.
    CancelTimer(CancelTimerCommand),

    /// Send an event to another workflow.
    SendEvent(SendEventCommand),

    /// Complete the workflow successfully. Terminal.
    CompleteWorkflow(CompleteWorkflowCommand),

    /// Fail the workflow. Terminal.
    FailWorkflow(FailWorkflowCommand),

    /// Cancel the workflow.
    CancelWorkflowExecution(CancelWorkflowCommand),

    /// Start a child workflow.
    StartChildWorkflow(StartChildWorkflowCommand),

    /// Cancel a child workflow.
    CancelChildWorkflow(CancelChildWorkflowCommand),

    /// Request graceful cancellation of the workflow.
    RequestCancellation(RequestCancellationCommand),

    /// Restart the workflow as a fresh run. Terminal.
    RestartFresh(RestartFreshCommand),

    /// Query a child workflow.
    QueryChildWorkflow(QueryChildWorkflowCommand),

    /// Record a step's result so replay can reuse it.
    RecordStepResult(RecordStepResultCommand),

    /// Park the workflow until an external event arrives. Has no server-side command.
    WaitForEvent(WaitForEventCommand),

    /// Record a patch marker: the run took the new path of `patched(id)`.
    /// Not a step: it moves no step's position.
    RecordPatch(RecordPatchCommand),
}

impl Command {
    /// Returns the command's type name, for logging.
    pub fn command_type(&self) -> &str {
        match self {
            Command::ScheduleTask(_) => "ScheduleTask",
            Command::StartTimer(_) => "StartTimer",
            Command::CancelTimer(_) => "CancelTimer",
            Command::SendEvent(_) => "SendEvent",
            Command::CompleteWorkflow(_) => "CompleteWorkflow",
            Command::FailWorkflow(_) => "FailWorkflow",
            Command::CancelWorkflowExecution(_) => "CancelWorkflowExecution",
            Command::StartChildWorkflow(_) => "StartChildWorkflow",
            Command::CancelChildWorkflow(_) => "CancelChildWorkflow",
            Command::RequestCancellation(_) => "RequestCancellation",
            Command::RestartFresh(_) => "RestartFresh",
            Command::QueryChildWorkflow(_) => "QueryChildWorkflow",
            Command::RecordStepResult(_) => "RecordStepResult",
            Command::RecordPatch(_) => "RecordPatch",
            Command::WaitForEvent(_) => "WaitForEvent",
        }
    }

    /// Returns `true` if this command ends the current run: complete, fail or restart fresh.
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            Command::CompleteWorkflow(_) | Command::FailWorkflow(_) | Command::RestartFresh(_)
        )
    }
}

/// Schedules a task.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ScheduleTaskCommand {
    /// Task sequence number, checked on replay for determinism.
    pub sequence: u32,

    /// Task ID.
    pub task_id: String,

    /// Task type name.
    pub task_type: String,

    /// Task queue to schedule the task on.
    pub task_queue: String,

    /// Task input arguments.
    pub input: Vec<Payload>,

    /// How long the task may run once a worker starts it.
    ///
    /// This limits running time only; time spent waiting in the queue is governed by
    /// `queue_timeout`. Keeping the two separate means a task given 60s runs for at most
    /// 60s, and a caller can ask for a task that starts promptly but runs long.
    pub timeout: Duration,

    /// How long the task may sit in its queue before a worker picks it up.
    ///
    /// `None` means no queue limit: a caller who says nothing about queueing has not
    /// asked for the task to be killed for waiting. Defaults to `None` when absent on
    /// the wire.
    #[serde(default)]
    pub queue_timeout: Option<Duration>,

    /// Maximum time between heartbeats before the task is considered failed.
    ///
    /// `None` leaves heartbeat enforcement off for this task. A value set here is passed
    /// to the server, which fails the task when heartbeats stop arriving in time.
    ///
    /// `serde(default)` lets a command from an SDK that does not emit this field still
    /// deserialize instead of failing the whole schedule. Serde does not default a missing
    /// `Option` to `None` on its own.
    #[serde(default)]
    pub heartbeat_timeout: Option<Duration>,

    /// Retry policy for the task, if any.
    pub retry_policy: Option<TaskRetryPolicy>,

    /// Task headers (metadata).
    pub headers: Vec<(String, Payload)>,

    /// Dispatch priority among the queue's waiting tasks; higher first, 0
    /// the default. An engine that does not order by it ignores it.
    #[serde(default)]
    pub priority: u32,

    /// The provider rate limit the task counts against. `None`: none.
    #[serde(default)]
    pub rate_limit: Option<TaskRateLimit>,
}

/// The provider rate limit a task counts against: a namespace limits its key
/// in requests, tokens and tasks running at once, and the engine hands the
/// task out only while the key has room.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TaskRateLimit {
    /// The limit's key, such as `openai/gpt-4o`.
    pub key: String,
    /// The tokens the task is expected to use; 0 when not known. What it
    /// reports using corrects the count.
    #[serde(default)]
    pub cost: u64,
}

impl TaskRateLimit {
    /// A task counting against `key`, expected to use `cost` tokens.
    pub fn new(key: impl Into<String>, cost: u64) -> Self {
        Self {
            key: key.into(),
            cost,
        }
    }
}

/// Retry policy for a task.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct TaskRetryPolicy {
    /// Maximum number of attempts.
    pub max_attempts: u32,

    /// Delay before the first retry.
    pub initial_interval: Duration,

    /// Upper bound on the delay between retries.
    pub max_interval: Duration,

    /// Multiplier applied to the delay after each retry (exponential backoff).
    pub backoff_coefficient: f64,

    /// Error types that are never retried.
    pub non_retryable_errors: Vec<String>,
}

/// The attempts a task gets when its policy leaves the count out, the first
/// included: the SDKs' documented default.
pub const DEFAULT_TASK_MAX_ATTEMPTS: u32 = 3;

impl Default for TaskRetryPolicy {
    /// The policy a task gets when it names none of its fields: the documented
    /// attempts and the kernel's default delays, so building one with
    /// `..Default::default()` asks for the defaults rather than for no delay.
    fn default() -> Self {
        Self {
            max_attempts: DEFAULT_TASK_MAX_ATTEMPTS,
            initial_interval: crate::kernel::completion::DEFAULT_RETRY_FIRST_DELAY,
            max_interval: crate::kernel::completion::DEFAULT_RETRY_MAX_DELAY,
            backoff_coefficient: crate::kernel::completion::DEFAULT_RETRY_MULTIPLIER,
            non_retryable_errors: Vec::new(),
        }
    }
}

/// Starts a timer.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct StartTimerCommand {
    /// Timer sequence number, checked on replay for determinism.
    pub sequence: u32,

    /// Timer ID. The matching fire job carries the same ID.
    pub timer_id: String,

    /// How long until the timer fires.
    pub duration: Duration,
}

/// Cancels a timer.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CancelTimerCommand {
    /// Timer sequence number, checked on replay for determinism.
    pub sequence: u32,

    /// ID of the timer to cancel.
    pub timer_id: String,
}

/// Sends an event to another workflow.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SendEventCommand {
    /// Target workflow ID.
    pub workflow_id: String,

    /// Target run ID, when a specific run is targeted.
    pub run_id: Option<String>,

    /// Event name.
    pub event_name: String,

    /// Event payload.
    pub payload: Payload,

    /// Event headers (metadata).
    pub headers: Vec<(String, Payload)>,

    /// The send's step id (`send-{seq}`), by which the engine delivers it
    /// once however often its completion is repeated. `None`: an older
    /// caller; the event is still delivered, but a repeat is not recognised.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_id: Option<String>,
}

/// Completes the workflow successfully.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CompleteWorkflowCommand {
    /// Workflow output.
    pub result: Payload,
}

/// Fails the workflow.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct FailWorkflowCommand {
    /// Failure message.
    pub message: String,

    /// Failure details.
    pub details: Option<Payload>,

    /// Error type.
    pub error_type: String,
}

/// Cancels the workflow execution.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CancelWorkflowCommand {
    /// Cancellation details.
    pub details: Option<Payload>,
}

/// Starts a child workflow.
///
/// Build it with [`new`](Self::new) and its `with_*` setters: the struct is
/// `#[non_exhaustive]`, so a field added later is not a breaking change.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct StartChildWorkflowCommand {
    /// Sequence number, checked on replay for determinism.
    pub sequence: u32,

    /// Child workflow ID.
    pub workflow_id: String,

    /// Child workflow type.
    pub workflow_type: String,

    /// Task queue the child runs on.
    pub task_queue: String,

    /// Input arguments.
    pub input: Vec<Payload>,

    /// Child workflow timeout, if any.
    pub timeout: Option<Duration>,

    /// What happens to the child when the parent closes.
    pub orphan_policy: OrphanPolicy,

    /// How the child is retried when it fails. `None`: it is not retried.
    #[serde(default)]
    pub retry_policy: Option<WorkflowRetryPolicy>,

    /// Dispatch priority of the child run; higher first. 0, the default:
    /// its parent's.
    #[serde(default)]
    pub priority: u32,

    /// The key the child's work is shared out by among keys competing for
    /// the same workers. Empty, the default: its parent's.
    #[serde(default)]
    pub fairness_key: String,

    /// The key's weight, above 0 and at most 1000. 0, the default: its
    /// parent's.
    #[serde(default)]
    pub fairness_weight: f32,
}

/// What happens to a child workflow when its parent closes.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq)]
#[non_exhaustive]
pub enum OrphanPolicy {
    /// Terminate the child immediately.
    Terminate,

    /// Request graceful cancellation of the child, the kernel's default.
    #[default]
    Cancel,

    /// Leave the child running.
    Abandon,
}

/// Cancels a child workflow.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct CancelChildWorkflowCommand {
    /// Child workflow ID.
    pub workflow_id: String,

    /// Child run ID.
    pub run_id: String,
}

/// Requests graceful cancellation of the workflow.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RequestCancellationCommand {
    /// Why cancellation is requested.
    pub reason: String,
}

/// Restarts the workflow as a fresh run with clean state.
///
/// Build it with [`new`](Self::new) and its `with_*` setters: the struct is
/// `#[non_exhaustive]`, so a field added later is not a breaking change.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RestartFreshCommand {
    /// Workflow type for the fresh run; may differ from the current one.
    pub workflow_type: String,

    /// Input for the fresh run.
    pub input: Vec<Payload>,

    /// Task queue for the fresh run, if set.
    pub task_queue: Option<String>,

    /// Timeout for the fresh run, if set.
    pub timeout: Option<Duration>,

    /// How the fresh run is retried. `None`: it keeps the retry policy of
    /// the run it replaces, as the engine reads an unset policy.
    #[serde(default)]
    pub retry_policy: Option<WorkflowRetryPolicy>,
}

/// Queries a child workflow.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct QueryChildWorkflowCommand {
    /// Child workflow ID.
    pub workflow_id: String,

    /// Child run ID.
    pub run_id: String,

    /// Query name.
    pub query_type: String,

    /// Query arguments.
    pub arguments: Vec<Payload>,
}

/// Records that the run reached `patched(patch_id)` on code with the patch.
///
/// The engine journals it with the activation's other commands, so every
/// later replay of the run answers the call true, and indexes the run under
/// the label `orcher.patch.<patch_id>`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RecordPatchCommand {
    /// The patch's id, unique per workflow type.
    pub patch_id: String,
}

/// Records the result of a step so it is not executed again on replay.
///
/// The SDK sends this after a step (closure, task, child workflow or side effect) finishes.
/// The server stores the result, and later replays receive it as a `CompleteStep` job
/// instead of running the step again.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RecordStepResultCommand {
    /// Unique step name, for example `"fetch_user_1"`.
    pub step_name: String,

    /// Kind of step (task, closure, child workflow or side effect), as the wire enum value.
    pub step_type: i32,

    /// Serialized result, if the step succeeded.
    pub result: Vec<u8>,

    /// Failure details, if the step failed.
    pub failure: Option<StepFailure>,

    /// Attempt number that produced this outcome, for retry tracking.
    pub execution_attempt: i32,
}

/// Suspend the workflow until a named external event arrives.
///
/// This produces no server-side proto command. The engine keeps the workflow
/// claimed while it waits; when `SendEvent` delivers an `EventReceived` journal
/// entry, the claim is released and the workflow is dispatched again.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct WaitForEventCommand {
    /// Deterministic step ID, for example `"event_approve_1"`.
    ///
    /// Optional on the wire, defaulting to an empty string. Core never reads it, since the
    /// command produces no proto; requiring it would turn a missing field into a JSON parse
    /// error that fails the whole workflow task instead of parking the workflow.
    #[serde(default)]
    pub step_id: String,

    /// Name of the event to wait for, for example `"approve"`.
    pub event_name: String,

    /// How long to wait, in milliseconds, if the wait is bounded.
    pub timeout_ms: Option<i64>,
}

/// Details of a failed step.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[non_exhaustive]
pub struct StepFailure {
    /// Error message.
    pub message: String,

    /// Stack trace, or empty if none is available.
    pub stack_trace: String,

    /// Where the error came from, for example `"StepExecution"`.
    pub source: String,

    /// Application-specific failure type.
    pub failure_type: String,
}

/// The workflow's answer to a query.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct QueryResponse {
    /// ID of the query being answered.
    pub query_id: String,

    /// Query outcome.
    pub result: QueryResult,
}

/// Outcome of a query.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub enum QueryResult {
    /// The query succeeded.
    Success {
        /// Query output.
        output: Payload,
    },

    /// The query failed.
    Failed {
        /// Error message.
        message: String,

        /// Error details.
        details: Option<Payload>,
    },
}

/// The workflow's response to an update.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct UpdateResponse {
    /// ID of the update being answered.
    pub update_id: String,

    /// Update outcome.
    pub result: UpdateResult,
}

/// Outcome of an update.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub enum UpdateResult {
    /// The update was applied.
    Completed {
        /// Update output.
        output: Payload,
    },

    /// The workflow rejected the update.
    Rejected {
        /// Why the update was rejected.
        message: String,

        /// The type of error the workflow raised, when it named one.
        #[serde(default)]
        error_type: Option<String>,
    },

    /// The update failed while being applied.
    Failed {
        /// Error message.
        message: String,

        /// The type of error the handler raised, when it named one.
        #[serde(default)]
        error_type: Option<String>,

        /// Error details.
        details: Option<Payload>,
    },
}

/// An error raised while running workflow code.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct ExecutionError {
    /// Error message.
    pub message: String,

    /// Error category.
    pub error_type: ExecutionErrorType,

    /// Stack trace or other details.
    pub details: Option<String>,

    /// Whether the error is retryable.
    pub retryable: bool,
}

impl ExecutionError {
    /// Creates a non-determinism error. Never retryable: replaying the same code against
    /// the same history fails the same way.
    pub fn non_determinism(message: String, details: Option<String>) -> Self {
        Self {
            message,
            error_type: ExecutionErrorType::NonDeterminism,
            details,
            retryable: false,
        }
    }

    /// Creates an error raised by workflow code.
    pub fn workflow_error(message: String, retryable: bool) -> Self {
        Self {
            message,
            error_type: ExecutionErrorType::WorkflowCode,
            details: None,
            retryable,
        }
    }

    /// Creates a timeout error. Not retryable.
    pub fn timeout(message: String) -> Self {
        Self {
            message,
            error_type: ExecutionErrorType::Timeout,
            details: None,
            retryable: false,
        }
    }
}

/// Category of an [`ExecutionError`].
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExecutionErrorType {
    /// Workflow code diverged from its recorded history.
    NonDeterminism,

    /// Workflow code raised an error.
    WorkflowCode,

    /// Execution timed out.
    Timeout,

    /// A task failed.
    TaskFailed,

    /// The workflow was cancelled.
    Cancelled,

    /// An internal SDK error.
    InternalError,
}

/// A request to restart the workflow as a fresh run.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[non_exhaustive]
pub struct RestartFreshRequest {
    /// Workflow type for the fresh run.
    pub workflow_type: String,

    /// Input for the fresh run.
    pub input: Vec<Payload>,

    /// Task queue for the fresh run, if set.
    pub task_queue: Option<String>,

    /// Timeout for the fresh run, if set.
    pub timeout: Option<Duration>,
}

// Constructors and setters.
//
// Every struct here is `#[non_exhaustive]`, so a field added to one later is
// not a breaking change (sdk-core#232). Outside this crate they are built with
// `new`, which takes the fields that say what the struct is, and `with_*`
// setters for the rest, which otherwise keep their defaults.

/// Generates a `with_<field>` setter for each listed field. A field listed
/// with `Some` is an `Option` the setter fills.
macro_rules! setters {
    ($ty:ident { $($setter:ident($field:ident: $fty:ty) $($some:ident)?;)* }) => {
        impl $ty {
            $(
                #[doc = concat!("Sets [`", stringify!($field), "`](Self::", stringify!($field), ").")]
                #[must_use]
                pub fn $setter(mut self, $field: $fty) -> Self {
                    self.$field = setters!(@wrap $($some)? $field);
                    self
                }
            )*
        }
    };
    (@wrap Some $value:ident) => { Some($value) };
    (@wrap $value:ident) => { $value };
}

impl ScheduleTaskCommand {
    /// A task of `task_type` on `task_queue`, as step `task_id` at `sequence`,
    /// with no input, no running-time limit, no queue limit, no heartbeat
    /// limit, no retry policy, no headers and priority 0.
    pub fn new(
        sequence: u32,
        task_id: impl Into<String>,
        task_type: impl Into<String>,
        task_queue: impl Into<String>,
    ) -> Self {
        Self {
            sequence,
            task_id: task_id.into(),
            task_type: task_type.into(),
            task_queue: task_queue.into(),
            ..Self::default()
        }
    }
}

setters!(ScheduleTaskCommand {
    with_input(input: Vec<Payload>);
    with_timeout(timeout: Duration);
    with_queue_timeout(queue_timeout: Duration) Some;
    with_heartbeat_timeout(heartbeat_timeout: Duration) Some;
    with_retry_policy(retry_policy: TaskRetryPolicy) Some;
    with_headers(headers: Vec<(String, Payload)>);
    with_priority(priority: u32);
    with_rate_limit(rate_limit: TaskRateLimit) Some;
});

impl TaskRetryPolicy {
    /// The default policy: [`DEFAULT_TASK_MAX_ATTEMPTS`] attempts and the
    /// kernel's default delays.
    pub fn new() -> Self {
        Self::default()
    }
}

setters!(TaskRetryPolicy {
    with_max_attempts(max_attempts: u32);
    with_initial_interval(initial_interval: Duration);
    with_max_interval(max_interval: Duration);
    with_backoff_coefficient(backoff_coefficient: f64);
    with_non_retryable_errors(non_retryable_errors: Vec<String>);
});

impl StartTimerCommand {
    /// Timer `timer_id` at `sequence`, firing after `duration`.
    pub fn new(sequence: u32, timer_id: impl Into<String>, duration: Duration) -> Self {
        Self {
            sequence,
            timer_id: timer_id.into(),
            duration,
        }
    }
}

impl CancelTimerCommand {
    /// Cancels timer `timer_id`, started at `sequence`.
    pub fn new(sequence: u32, timer_id: impl Into<String>) -> Self {
        Self {
            sequence,
            timer_id: timer_id.into(),
        }
    }
}

impl SendEventCommand {
    /// Sends `event_name` with `payload` to workflow `workflow_id`'s current
    /// run, with no headers.
    pub fn new(
        workflow_id: impl Into<String>,
        event_name: impl Into<String>,
        payload: Payload,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            event_name: event_name.into(),
            payload,
            ..Self::default()
        }
    }
}

setters!(SendEventCommand {
    with_run_id(run_id: String) Some;
    with_headers(headers: Vec<(String, Payload)>);
    with_step_id(step_id: String) Some;
});

impl CompleteWorkflowCommand {
    /// Completes the workflow with `result`.
    pub fn new(result: Payload) -> Self {
        Self { result }
    }
}

impl FailWorkflowCommand {
    /// Fails the workflow with `message`, as an error of `error_type`, with
    /// no details.
    pub fn new(message: impl Into<String>, error_type: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            details: None,
            error_type: error_type.into(),
        }
    }
}

setters!(FailWorkflowCommand {
    with_details(details: Payload) Some;
});

impl CancelWorkflowCommand {
    /// Cancels the workflow, with no details.
    pub fn new() -> Self {
        Self::default()
    }
}

setters!(CancelWorkflowCommand {
    with_details(details: Payload) Some;
});

impl StartChildWorkflowCommand {
    /// Starts child `workflow_id` of `workflow_type` on `task_queue`, at
    /// `sequence`, with no input, no timeout, the default orphan policy, no
    /// retry policy and its parent's priority.
    pub fn new(
        sequence: u32,
        workflow_id: impl Into<String>,
        workflow_type: impl Into<String>,
        task_queue: impl Into<String>,
    ) -> Self {
        Self {
            sequence,
            workflow_id: workflow_id.into(),
            workflow_type: workflow_type.into(),
            task_queue: task_queue.into(),
            ..Self::default()
        }
    }
}

setters!(StartChildWorkflowCommand {
    with_input(input: Vec<Payload>);
    with_timeout(timeout: Duration) Some;
    with_orphan_policy(orphan_policy: OrphanPolicy);
    with_retry_policy(retry_policy: WorkflowRetryPolicy) Some;
    with_priority(priority: u32);
});

impl CancelChildWorkflowCommand {
    /// Cancels run `run_id` of child `workflow_id`.
    pub fn new(workflow_id: impl Into<String>, run_id: impl Into<String>) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
        }
    }
}

impl RequestCancellationCommand {
    /// Requests cancellation of the workflow, for `reason`.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }
}

impl RestartFreshCommand {
    /// Restarts as a fresh run of `workflow_type` with `input`, on the same
    /// task queue, timeout and retry policy.
    pub fn new(workflow_type: impl Into<String>, input: Vec<Payload>) -> Self {
        Self {
            workflow_type: workflow_type.into(),
            input,
            ..Self::default()
        }
    }
}

setters!(RestartFreshCommand {
    with_task_queue(task_queue: String) Some;
    with_timeout(timeout: Duration) Some;
    with_retry_policy(retry_policy: WorkflowRetryPolicy) Some;
});

impl QueryChildWorkflowCommand {
    /// Queries run `run_id` of child `workflow_id` with `query_type`, with no
    /// arguments.
    pub fn new(
        workflow_id: impl Into<String>,
        run_id: impl Into<String>,
        query_type: impl Into<String>,
    ) -> Self {
        Self {
            workflow_id: workflow_id.into(),
            run_id: run_id.into(),
            query_type: query_type.into(),
            arguments: Vec::new(),
        }
    }
}

setters!(QueryChildWorkflowCommand {
    with_arguments(arguments: Vec<Payload>);
});

impl RecordPatchCommand {
    /// Records that the run took the new path of `patched(patch_id)`.
    pub fn new(patch_id: impl Into<String>) -> Self {
        Self {
            patch_id: patch_id.into(),
        }
    }
}

impl RecordStepResultCommand {
    /// Records the outcome of step `step_name` of kind `step_type` (the wire
    /// enum value), from attempt `execution_attempt`, with no result and no
    /// failure.
    pub fn new(step_name: impl Into<String>, step_type: i32, execution_attempt: i32) -> Self {
        Self {
            step_name: step_name.into(),
            step_type,
            execution_attempt,
            ..Self::default()
        }
    }
}

setters!(RecordStepResultCommand {
    with_result(result: Vec<u8>);
    with_failure(failure: StepFailure) Some;
});

impl WaitForEventCommand {
    /// Waits, as step `step_id`, for `event_name`, with no time limit.
    pub fn new(step_id: impl Into<String>, event_name: impl Into<String>) -> Self {
        Self {
            step_id: step_id.into(),
            event_name: event_name.into(),
            timeout_ms: None,
        }
    }
}

setters!(WaitForEventCommand {
    with_timeout_ms(timeout_ms: i64) Some;
});

impl StepFailure {
    /// A failure with `message`, and no stack trace, source or type.
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            ..Self::default()
        }
    }
}

setters!(StepFailure {
    with_stack_trace(stack_trace: String);
    with_source(source: String);
    with_failure_type(failure_type: String);
});

impl QueryResponse {
    /// The answer `result` to query `query_id`.
    pub fn new(query_id: impl Into<String>, result: QueryResult) -> Self {
        Self {
            query_id: query_id.into(),
            result,
        }
    }
}

impl UpdateResponse {
    /// The outcome `result` of update `update_id`.
    pub fn new(update_id: impl Into<String>, result: UpdateResult) -> Self {
        Self {
            update_id: update_id.into(),
            result,
        }
    }
}

impl ExecutionError {
    /// An error of `error_type` with `message`, no details, not retryable.
    pub fn new(message: impl Into<String>, error_type: ExecutionErrorType) -> Self {
        Self {
            message: message.into(),
            error_type,
            details: None,
            retryable: false,
        }
    }
}

setters!(ExecutionError {
    with_details(details: String) Some;
    with_retryable(retryable: bool);
});

impl RestartFreshRequest {
    /// A fresh run of `workflow_type` with `input`, on the same task queue
    /// and timeout.
    pub fn new(workflow_type: impl Into<String>, input: Vec<Payload>) -> Self {
        Self {
            workflow_type: workflow_type.into(),
            input,
            task_queue: None,
            timeout: None,
        }
    }
}

setters!(RestartFreshRequest {
    with_task_queue(task_queue: String) Some;
    with_timeout(timeout: Duration) Some;
});

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_execution_result_success() {
        let result = ExecutionResult::success("run-123".to_string(), vec![]);

        assert!(result.successful);
        assert!(result.error.is_none());
        assert_eq!(result.run_id, "run-123");
    }

    #[test]
    fn test_execution_result_failed() {
        let error = ExecutionError::workflow_error("Workflow failed".to_string(), true);

        let result = ExecutionResult::failed("run-123".to_string(), error);

        assert!(!result.successful);
        assert!(result.error.is_some());
    }

    #[test]
    fn test_add_command() {
        let mut result = ExecutionResult::success("run-123".to_string(), vec![]);

        assert!(!result.has_commands());

        let command = Command::StartTimer(StartTimerCommand {
            sequence: 1,
            timer_id: "timer-1".to_string(),
            duration: Duration::from_secs(60),
        });

        result.add_command(command);

        assert!(result.has_commands());
        assert_eq!(result.commands.len(), 1);
    }

    #[test]
    fn test_terminal_commands() {
        let complete = Command::CompleteWorkflow(CompleteWorkflowCommand {
            result: Payload::from_json(&serde_json::json!({})).unwrap(),
        });

        let fail = Command::FailWorkflow(FailWorkflowCommand {
            message: "Failed".to_string(),
            details: None,
            error_type: "TestError".to_string(),
        });

        let timer = Command::StartTimer(StartTimerCommand {
            sequence: 1,
            timer_id: "timer-1".to_string(),
            duration: Duration::from_secs(60),
        });

        assert!(complete.is_terminal());
        assert!(fail.is_terminal());
        assert!(!timer.is_terminal());
    }

    #[test]
    fn test_command_type_names() {
        let timer = Command::StartTimer(StartTimerCommand {
            sequence: 1,
            timer_id: "timer-1".to_string(),
            duration: Duration::from_secs(60),
        });

        assert_eq!(timer.command_type(), "StartTimer");
    }

    #[test]
    fn test_execution_error_types() {
        let non_det = ExecutionError::non_determinism("Non-determinism detected".to_string(), None);
        assert_eq!(non_det.error_type, ExecutionErrorType::NonDeterminism);
        assert!(!non_det.retryable);

        let workflow_err = ExecutionError::workflow_error("Code failed".to_string(), true);
        assert_eq!(workflow_err.error_type, ExecutionErrorType::WorkflowCode);
        assert!(workflow_err.retryable);

        let timeout = ExecutionError::timeout("Timed out".to_string());
        assert_eq!(timeout.error_type, ExecutionErrorType::Timeout);
        assert!(!timeout.retryable);
    }

    #[test]
    fn test_orphan_policy() {
        let policy = OrphanPolicy::Terminate;
        assert_eq!(policy, OrphanPolicy::Terminate);

        let serialized = serde_json::to_string(&policy).unwrap();
        let deserialized: OrphanPolicy = serde_json::from_str(&serialized).unwrap();
        assert_eq!(policy, deserialized);
    }

    #[test]
    fn test_query_response() {
        let response = QueryResponse {
            query_id: "query-1".to_string(),
            result: QueryResult::Success {
                output: Payload::from_json(&serde_json::json!({"count": 42})).unwrap(),
            },
        };

        let serialized = serde_json::to_string(&response).unwrap();
        assert!(serialized.contains("query-1"));
    }

    /// A WaitForEvent command from an SDK that sends no step id must still parse.
    /// Failing with "missing field `step_id`" would fail the whole workflow task and
    /// report the workflow as failed instead of parking it for the event.
    #[test]
    fn wait_for_event_parses_without_a_step_id() {
        let json = r#"{"WaitForEvent":{"event_name":"order_shipped","timeout_ms":900000}}"#;
        let command: Command = serde_json::from_str(json).unwrap();
        match command {
            Command::WaitForEvent(cmd) => {
                assert_eq!(cmd.event_name, "order_shipped");
                assert_eq!(cmd.timeout_ms, Some(900_000));
                assert_eq!(cmd.step_id, "");
            }
            other => panic!("expected WaitForEvent, got {:?}", other),
        }
    }

    #[test]
    fn wait_for_event_keeps_a_step_id_when_given() {
        let json = r#"{"WaitForEvent":{"step_id":"event_approve_3","event_name":"approve","timeout_ms":null}}"#;
        let command: Command = serde_json::from_str(json).unwrap();
        match command {
            Command::WaitForEvent(cmd) => {
                assert_eq!(cmd.step_id, "event_approve_3");
                assert_eq!(cmd.timeout_ms, None);
            }
            other => panic!("expected WaitForEvent, got {:?}", other),
        }
    }
}

#[cfg(test)]
mod bridge_command_defaults {
    use super::*;

    /// Every bridge command is built with its constructor and setters, which
    /// is how code outside this crate builds them: each struct is
    /// `#[non_exhaustive]`, so a field added to one later is not a breaking
    /// change for the SDKs (sdk-core#232).
    #[test]
    fn every_bridge_command_has_a_constructor() {
        let payload = Payload::from_json(&serde_json::json!({})).unwrap();
        let commands = [
            Command::ScheduleTask(ScheduleTaskCommand::new(0, "task-0", "t", "q")),
            Command::StartTimer(StartTimerCommand::new(1, "timer-1", Duration::from_secs(1))),
            Command::CancelTimer(CancelTimerCommand::new(1, "timer-1")),
            Command::SendEvent(SendEventCommand::new("w", "e", payload.clone())),
            Command::CompleteWorkflow(CompleteWorkflowCommand::new(payload.clone())),
            Command::FailWorkflow(FailWorkflowCommand::new("m", "E")),
            Command::CancelWorkflowExecution(CancelWorkflowCommand::new()),
            Command::StartChildWorkflow(StartChildWorkflowCommand::new(2, "c", "w", "q")),
            Command::CancelChildWorkflow(CancelChildWorkflowCommand::new("c", "r")),
            Command::RequestCancellation(RequestCancellationCommand::new("r")),
            Command::RestartFresh(RestartFreshCommand::new("w", vec![])),
            Command::QueryChildWorkflow(QueryChildWorkflowCommand::new("c", "r", "q")),
            Command::RecordStepResult(RecordStepResultCommand::new("s", 1, 1)),
            Command::WaitForEvent(WaitForEventCommand::new("event_e_1", "e")),
            Command::RecordPatch(RecordPatchCommand::new("p")),
        ];
        assert_eq!(commands.len(), 15);
    }

    /// A constructor leaves every other field at its default, and each setter
    /// sets its own field.
    #[test]
    fn constructors_default_the_rest_and_setters_set_their_field() {
        let task = ScheduleTaskCommand::new(3, "task-3", "charge", "payments");
        assert_eq!(task.sequence, 3);
        assert_eq!(task.task_id, "task-3");
        assert_eq!(task.task_type, "charge");
        assert_eq!(task.task_queue, "payments");
        assert!(task.input.is_empty());
        assert_eq!(task.queue_timeout, None);
        assert!(task.retry_policy.is_none());
        assert_eq!(task.priority, 0);

        let task = task
            .with_timeout(Duration::from_secs(30))
            .with_queue_timeout(Duration::from_secs(5))
            .with_retry_policy(TaskRetryPolicy::new().with_max_attempts(7))
            .with_priority(9);
        assert_eq!(task.timeout, Duration::from_secs(30));
        assert_eq!(task.queue_timeout, Some(Duration::from_secs(5)));
        assert_eq!(task.retry_policy.unwrap().max_attempts, 7);
        assert_eq!(task.priority, 9);

        let child = StartChildWorkflowCommand::new(4, "child", "ship", "orders")
            .with_orphan_policy(OrphanPolicy::Abandon)
            .with_priority(2);
        assert_eq!(child.orphan_policy, OrphanPolicy::Abandon);
        assert_eq!(child.timeout, None);
        assert_eq!(child.priority, 2);

        let error = ExecutionError::new("boom", ExecutionErrorType::InternalError)
            .with_details("trace".into())
            .with_retryable(true);
        assert_eq!(error.details.as_deref(), Some("trace"));
        assert!(error.retryable);

        let failure = StepFailure::new("m").with_failure_type("Declined".into());
        assert_eq!(failure.failure_type, "Declined");
        assert_eq!(failure.stack_trace, "");
    }

    /// A task policy built from its defaults asks for the documented attempts
    /// and the kernel's delays, not for none.
    #[test]
    fn a_default_task_retry_policy_is_the_documented_one() {
        let policy = TaskRetryPolicy::default();
        assert_eq!(policy.max_attempts, DEFAULT_TASK_MAX_ATTEMPTS);
        assert_eq!(policy.max_attempts, 3);
        assert_eq!(policy.initial_interval, Duration::from_secs(1));
        assert_eq!(policy.max_interval, Duration::from_secs(60));
        assert_eq!(policy.backoff_coefficient, 2.0);
        assert!(policy.non_retryable_errors.is_empty());
    }
}
