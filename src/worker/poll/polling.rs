//! Pollers that long-poll the server for work.
//!
//! There is one poller for each kind of work:
//! - Workflow execution steps
//! - Task executions
//! - Actor operations
//!
//! ## Terminology
//!
//! - **Worker**: a process that polls for and executes workflows and tasks.
//! - **Task**: a unit of work that a workflow schedules.
//! - **Execution step**: a point where the workflow's code runs to decide what happens next.

use crate::wire::history::Joined;
use crate::worker::governor::{Credit, Credits};
use crate::worker::poll::scaler::PollerScaler;

/// How long the engine holds an activation claimed by a worker before giving
/// it to another: its default claim timeout. What a credit spent on an
/// activation lapses after when the engine sends no claim term with it.
const ACTIVATION_CLAIM: Duration = Duration::from_secs(300);

/// How long the credit spent on an activation lasts unless its claim is
/// renewed: the claim's term, when the engine sends one, and otherwise the
/// engine's default claim timeout.
fn activation_lapse(claim_term: Option<Duration>) -> Duration {
    claim_term.unwrap_or(ACTIVATION_CLAIM)
}

/// An activation a poll brought, with the term of its claim when the engine
/// sent one (see [`crate::worker::claim_renewal`]), and whether the engine
/// records the step results a renewal carries.
type Polled = (WorkflowExecutionTask, Option<Duration>, bool);

/// How long the engine waits for an actor operation's result before it
/// fails the call: it waits from when it queued the operation, so by this
/// long after the claim the engine has given up on the operation.
const ACTOR_OPERATION_CLAIM: Duration = Duration::from_secs(300);

/// The most items one poll asks for, however many credits are free: the
/// engine caps a poll at this too.
const MAX_ITEMS_PER_POLL: usize = 16;

/// How many credits a poll is made with, at most.
///
/// Up to [`MAX_ITEMS_PER_POLL`] when the engine serves several items to a
/// poll, otherwise one. A driver that shares the worker's budget asks for
/// several only when its last poll brought work: a poll holds its credits,
/// and their units of the shared budget, for as long as it waits, so an idle
/// driver's poll holds one credit's units rather than a batch's that the
/// other drivers could be running work with.
fn batch_size(batch_polls: bool, credits: &Credits, last_poll_worked: bool) -> usize {
    if !batch_polls || (credits.is_shared() && !last_poll_worked) {
        1
    } else {
        MAX_ITEMS_PER_POLL
    }
}

/// How many credits the worker session may hold for the engine at once:
/// every one free, since the engine serves them with several claims of its
/// own. Like a poll, just one while a budget shared with other drivers
/// brings no work.
fn stream_batch(credits: &Credits, last_round_worked: bool) -> usize {
    if credits.is_shared() && !last_round_worked {
        1
    } else {
        usize::MAX
    }
}

/// What one round of taking work from the worker session came to.
enum Round<T> {
    /// Work arrived, each item with the credit it used.
    Items(Vec<T>, Vec<Option<Credit>>),
    /// Nothing arrived: take another round.
    Nothing,
    /// The driver stopped taking work.
    Stop,
}

/// How long one round of taking work from the worker session waits for it:
/// the poll's own wait.
fn stream_wait(poll_timeout_seconds: i64) -> Duration {
    Duration::from_secs(poll_timeout_seconds.max(1) as u64)
}

/// How long an activation whose payloads this worker cannot open is held
/// before it is handed back. Handed back at once, it would be offered to the
/// next poll straight away and refused the same way, as fast as the worker
/// could poll.
const UNREADABLE_ACTIVATION_HOLD: Duration = Duration::from_secs(10);

/// How long one page of an activation's journal may take to arrive.
const READ_JOURNAL_TIMEOUT: Duration = Duration::from_secs(60);

/// Why the rest of an activation's journal was not read.
#[derive(Debug)]
enum ReadRest {
    /// The engine refused or failed the read.
    Refused(tonic::Status),
    /// A page did not join on to the journal.
    Broken(crate::wire::journal_parts::Broken),
    /// A page holds a payload this worker cannot open.
    Unreadable(Error),
}

impl std::fmt::Display for ReadRest {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(status) => write!(f, "{}: {}", status.code(), status.message()),
            Self::Broken(broken) => write!(f, "the parts do not join: {broken}"),
            Self::Unreadable(error) => error.fmt(f),
        }
    }
}

/// How long the one call that refuses a task or actor operation this worker
/// cannot open may take.
const REFUSAL_TIMEOUT: Duration = Duration::from_secs(5);
use std::sync::Arc;
use std::time::Duration;

/// How long a poller waits before retrying after an error it has no specific
/// handling for.
///
/// Doubles from two seconds and settles at thirty. A proxy between the worker
/// and a restarting engine can answer with a non-gRPC error (an HTML 502 shows
/// up as `Internal` "protocol error") for a minute or more, so the first few
/// retries are quick and later ones stop hammering. There is deliberately no
/// ceiling on the count: a poller never gives up.
pub(crate) fn unexpected_poll_error_backoff(consecutive_errors: u32) -> Duration {
    const FIRST: u64 = 2_000;
    const CAP: u64 = 30_000;
    let doublings = consecutive_errors.saturating_sub(1).min(4);
    Duration::from_millis((FIRST << doublings).min(CAP))
}
use tokio::sync::mpsc;

/// Logs a failed poll, unless it is a refused credential, which the poll
/// loop reports once ([`CredentialRefusals`]).
fn log_poll_error(e: &tonic::Status, poller: &str) {
    if matches!(
        e.code(),
        tonic::Code::Unauthenticated | tonic::Code::PermissionDenied
    ) {
        tracing::debug!(
            error = %LogText(e),
            code = ?e.code(),
            "{poller} poll refused the credential"
        );
    } else {
        tracing::warn!(
            error = %LogText(e),
            code = ?e.code(),
            "{poller} poll gRPC error"
        );
    }
}

/// Up to a second at random, so pollers refused at once do not retry in
/// step.
fn poll_jitter() -> Duration {
    use rand::Rng;
    Duration::from_millis(rand::thread_rng().gen_range(0..1_000))
}

/// How a poller answers the engine refusing the worker's credential
/// (UNAUTHENTICATED or PERMISSION_DENIED): one warning naming the engine's
/// reason, then polls that wait from two seconds, doubling to a minute, with
/// only debug lines while refused, and one info line once a poll is
/// answered again. A renewed token is on the next poll: the channel puts the
/// current one on each call, and renews it when a call is refused.
#[derive(Debug, Default)]
pub(crate) struct CredentialRefusals {
    in_a_row: u32,
}

impl CredentialRefusals {
    const FIRST_WAIT: Duration = Duration::from_secs(2);
    const LAST_WAIT: Duration = Duration::from_secs(60);

    /// The wait before the next poll, if `error` is a refused credential.
    pub(crate) fn refused(&mut self, error: &Error, poller: &str) -> Option<Duration> {
        let Error::Status(status) = error else {
            return None;
        };
        let code = status.code();
        if !matches!(
            code,
            crate::error::Code::Unauthenticated | crate::error::Code::PermissionDenied
        ) {
            return None;
        }
        self.in_a_row = self.in_a_row.saturating_add(1);
        let doublings = self.in_a_row.saturating_sub(1).min(5);
        let wait = Self::FIRST_WAIT
            .saturating_mul(1 << doublings)
            .min(Self::LAST_WAIT);
        let reason = crate::log_text::one_line(status.message()).into_owned();
        if self.in_a_row == 1 {
            tracing::warn!(
                code = ?code,
                "The engine refused the worker's credential: {reason}. {poller} polls wait \
                 and retry with a growing interval"
            );
        } else {
            tracing::debug!(
                code = ?code,
                refusals = self.in_a_row,
                retry_in_ms = wait.as_millis(),
                "{poller} poll refused the credential again: {reason}"
            );
        }
        Some(wait)
    }

    /// A poll was answered: the credential is good again, if it was not.
    pub(crate) fn accepted(&mut self, poller: &str) {
        if self.in_a_row > 0 {
            tracing::info!(
                refusals = self.in_a_row,
                "The engine accepts the worker's credential again; {poller} polls go on"
            );
            self.in_a_row = 0;
        }
    }
}

use crate::error::{Error, Result};
use crate::log_text::LogText;
use crate::types::WorkflowExecution;
use orcher_proto::orcher::v1::{
    actor_service_client::ActorServiceClient, execution_service_client::ExecutionServiceClient,
    ActorOperation, HeldRuns, JournalEntry, PollActorOperationRequest, PollTaskExecutionRequest,
    PollTaskExecutionsRequest, PollWorkflowExecutionRequest, PollWorkflowExecutionsRequest,
    QueryRequest, UpdateRequest,
};

/// Completion retry settings shared between a driver and its pollers, so a
/// change the driver takes after its pollers started reaches them too.
#[derive(Debug, Clone, Default)]
pub(crate) struct SharedRetry(
    Arc<std::sync::RwLock<crate::worker::poll::completion::CompletionRetryConfig>>,
);

impl SharedRetry {
    /// The settings now.
    pub(crate) fn get(&self) -> crate::worker::poll::completion::CompletionRetryConfig {
        self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
    }

    /// Replace the settings.
    pub(crate) fn set(&self, retry: crate::worker::poll::completion::CompletionRetryConfig) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = retry;
    }
}

/// Configuration for a poller.
#[derive(Clone)]
#[non_exhaustive]
pub struct PollerConfig {
    /// Namespace to poll from.
    pub namespace: String,

    /// Task queue to poll from.
    pub task_queue: String,

    /// How long the server may hold a poll open, in seconds.
    pub poll_timeout_seconds: i64,

    /// Maximum concurrent polls.
    #[allow(dead_code)]
    pub max_concurrent_polls: usize,

    /// Identity this poller reports to the server.
    pub identity: String,

    /// Organization ID, for a multi-tenant server.
    ///
    /// When set, the poller sends it in the `x-organization-id` header of
    /// every request.
    pub organization_id: Option<String>,

    /// API key for server authentication.
    ///
    /// When set, the poller sends an `authorization: Bearer <key>` header in
    /// every gRPC request.
    pub api_key: Option<crate::Credentials>,

    /// TLS for the poller's own connection.
    ///
    /// The driver that owns this poller connects with the same setting. A
    /// poller connecting without it would dial a TLS server in plaintext and
    /// fail at the handshake, while the driver reports itself connected.
    pub tls_config: Option<crate::transport::TlsConfig>,

    /// How long a connect may take.
    pub connect_timeout: std::time::Duration,

    /// The code release this worker is running, if declared.
    ///
    /// An opaque label — a git sha, an image digest, a release tag. The server
    /// never parses or orders it; it records the value on a workflow execution
    /// the first time this worker claims it, so the execution keeps running
    /// against the code it started on.
    ///
    /// Normally comes from the build rather than being written by hand, so
    /// [`PollerConfig::from_env`] reads `ORCHER_VERSION_ID`. Leave unset and
    /// nothing is declared, which is the default and changes no behavior.
    pub version_id: Option<String>,

    /// Every step-id scheme the language SDK can replay, sent on every
    /// workflow poll: the engine hands this worker only runs bound to one of
    /// them, and binds the runs it activates first. Empty reports none, and
    /// the worker gets only runs no scheme is bound to.
    pub supported_step_ids: Vec<crate::types::StepIdScheme>,

    /// Ask for verify activations on every workflow poll: the language SDK
    /// runs them (see
    /// [`HostConfig::verify_activations`](crate::HostConfig::verify_activations)).
    /// Sent only with a [`version_id`](Self::version_id), the release they
    /// check. Default: `false`.
    pub verify_activations: bool,

    /// Ask for candidate activations on every workflow poll: runs bound to
    /// an older release of the queue, offered to this release, the queue's
    /// current one, to move to. The worker takes a run whose history its
    /// code replays and refuses one it does not, which then stays with its
    /// own release. Sent only with a [`version_id`](Self::version_id).
    /// Default: `true`.
    pub candidate_activations: bool,

    /// Whether to tell the engine that this poller's tasks are heartbeated automatically.
    ///
    /// When set, each task poll tells the engine that the tasks it brings back
    /// are heartbeated on a timer until their results are sent. The
    /// [`TaskDriver`](crate::worker::TaskDriver) does that when its own
    /// `auto_heartbeat` is on, and sets this to match. The engine then holds a
    /// task that sets no heartbeat timeout to a default one, so a poller used
    /// on its own must leave this off (the default) unless whatever runs its
    /// tasks heartbeats them.
    pub auto_heartbeat: bool,

    /// The largest message the poller receives, and tells the engine it can
    /// receive. [`crate::transport::limits::default_max_message_bytes`] unless set.
    pub max_message_bytes: usize,

    /// How much of the journals of the runs it activates the process keeps;
    /// see `WorkflowDriverConfig::history_cache_bytes`. Read by workflow
    /// pollers only.
    pub history_cache_bytes: usize,

    /// Opens every payload the poller receives; see
    /// [`ConnectOptions::payload_seal`](crate::ConnectOptions::payload_seal).
    /// `None` (the default) hands payloads on as they arrive.
    pub payload_seal: Option<crate::payload::PayloadSeal>,
    /// Where this poller's calls are recorded: the worker's wire
    /// measurements, shared with its other connections.
    pub wire: Arc<crate::observability::WireMetrics>,
}

// Written by hand so the secret is never printed; destructured so that a new
// field must be added here to compile.
impl std::fmt::Debug for PollerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            namespace,
            task_queue,
            poll_timeout_seconds,
            max_concurrent_polls,
            identity,
            organization_id,
            api_key,
            tls_config,
            connect_timeout,
            version_id,
            supported_step_ids,
            verify_activations,
            candidate_activations,
            auto_heartbeat,
            max_message_bytes,
            history_cache_bytes,
            payload_seal,
            wire: _,
        } = self;
        f.debug_struct("PollerConfig")
            .field("namespace", namespace)
            .field("task_queue", task_queue)
            .field("poll_timeout_seconds", poll_timeout_seconds)
            .field("max_concurrent_polls", max_concurrent_polls)
            .field("identity", identity)
            .field("organization_id", organization_id)
            .field("api_key", &crate::transport::credentials::redacted(api_key))
            .field("tls_config", tls_config)
            .field("connect_timeout", connect_timeout)
            .field("version_id", version_id)
            .field("supported_step_ids", supported_step_ids)
            .field("verify_activations", verify_activations)
            .field("candidate_activations", candidate_activations)
            .field("auto_heartbeat", auto_heartbeat)
            .field("max_message_bytes", max_message_bytes)
            .field("history_cache_bytes", history_cache_bytes)
            .field("payload_seal", payload_seal)
            .finish()
    }
}

impl Default for PollerConfig {
    fn default() -> Self {
        Self {
            namespace: "default".to_string(),
            task_queue: "default".to_string(),
            // The server holds an idle poll for up to 30 seconds; 35 adds a
            // buffer. The other language SDKs use the same value, so all
            // workers behave alike. Shorter timeouts wake up more often and
            // raise idle CPU usage.
            poll_timeout_seconds: 35,
            max_concurrent_polls: 5,
            identity: format!("rust-sdk-{}", uuid::Uuid::new_v4()),
            organization_id: None,
            api_key: None,
            version_id: None,
            supported_step_ids: Vec::new(),
            verify_activations: false,
            candidate_activations: true,
            tls_config: None,
            connect_timeout: crate::client::connection::DEFAULT_CONNECT_TIMEOUT,
            auto_heartbeat: false,
            max_message_bytes: crate::transport::limits::default_max_message_bytes(),
            history_cache_bytes: crate::wire::history::DEFAULT_HISTORY_CACHE_BYTES,
            payload_seal: None,
            wire: crate::observability::WireMetrics::new(),
        }
    }
}

/// A workflow execution step polled from the server, waiting to be processed.
#[derive(Debug, Clone)]
pub struct WorkflowExecutionTask {
    /// Workflow execution identifier, as the engine knows the run: its
    /// `workflow_id` is the engine's own id for the run, which every report
    /// about the activation sends back.
    pub execution: WorkflowExecution,

    /// The workflow id the run's users know it by: the one it was started
    /// with, or the one its start answered with. What the run's code is told
    /// and what logs and errors name it by. From an engine that does not
    /// report it, the engine's own id.
    pub client_workflow_id: String,

    /// Workflow type.
    pub workflow_type: String,

    /// Task queue the step was polled from.
    #[allow(dead_code)]
    pub task_queue: String,

    /// Workflow input parameters.
    pub input: serde_json::Value,

    /// Execution journal entries. Shared with the process's store of run
    /// journals ([`crate::wire::history::RunHistories`]), which extends it in
    /// place for the run's next activation instead of copying it.
    pub journal: std::sync::Arc<Vec<JournalEntry>>,

    /// The activation token to report this activation's outcome with.
    ///
    /// The same bytes as `stream_entry_id`; empty from an engine that issues
    /// no activation tokens.
    pub task_token: Vec<u8>,

    /// Started event ID.
    #[allow(dead_code)]
    pub started_event_id: i64,

    /// Previous started event ID.
    #[allow(dead_code)]
    pub previous_started_event_id: i64,

    /// Attempt number.
    pub attempt: i32,

    /// The activation token, as the engine returned it on the poll.
    ///
    /// Passed back in `CompleteWorkflowExecutionRequest` so the engine applies
    /// the completion once and only for this activation.
    pub stream_entry_id: Option<String>,

    /// Pending queries to answer during this execution step.
    pub queries: Vec<QueryRequest>,

    /// Pending updates to process during this execution step.
    pub updates: Vec<UpdateRequest>,

    /// The step-id scheme the engine bound the run to. `None` for a poll
    /// that reported no schemes, and from an engine that binds none.
    pub step_ids: Option<crate::types::StepIdScheme>,

    /// The run's history lineage, bound with the scheme: what its default
    /// child workflow ids and random seed derive from. Empty from an engine
    /// that binds none.
    pub history_lineage: String,

    /// The engine sent only the run's new journal entries, and this process
    /// joined them to the ones it held from the run's previous activation:
    /// that activation was this process's, and nothing of the run happened
    /// elsewhere since. `false` for a journal sent whole.
    pub journal_extended: bool,

    /// Set for a verify activation (a release check's): the token its
    /// verdict is reported with. Nothing of it is applied to the run, it
    /// holds no claim, and it is never released; see
    /// `docs/workflow-versioning.md`. `None`: an ordinary activation.
    pub verify_token: Option<String>,

    /// Set for a candidate activation: the release the run is bound to,
    /// which it moves from to this worker's if the activation is applied.
    /// The journal is whole. The code must replay it: an activation it does
    /// not replay is refused at once, and the run stays with that release.
    /// `None`: the run is this worker's release's already, or unbound.
    pub candidate_from: Option<String>,
}

/// A task execution polled from the server, waiting to be processed.
#[derive(Debug, Clone)]
pub struct TaskExecutionTask {
    /// The workflow execution that scheduled the task, as the engine knows
    /// it.
    pub execution: WorkflowExecution,

    /// The workflow id the run's users know it by, as
    /// [`WorkflowExecutionTask::client_workflow_id`].
    pub client_workflow_id: String,

    /// Task ID.
    pub task_id: String,
    /// Task type.
    pub task_type: String,

    /// Task queue the task was polled from.
    pub task_queue: String,

    /// Serialized task input.
    pub input: Vec<u8>,

    /// Task token that names this attempt; its outcome is reported with it.
    pub task_token: Vec<u8>,

    /// Attempt number.
    pub attempt: i32,

    /// Start-to-close timeout, if the task has one.
    #[allow(dead_code)]
    pub start_to_close_timeout: Option<Duration>,
    /// Heartbeat timeout, if the task has one.
    #[allow(dead_code)]
    pub heartbeat_timeout: Option<Duration>,

    /// The priority the task was scheduled with; higher first. 0 from an
    /// engine that does not report it.
    pub priority: u32,

    /// The provider rate limit the task counts against, as it was
    /// scheduled. `None`: none, or an engine that does not report it.
    pub rate_limit: Option<crate::protocol::TaskRateLimit>,

    /// The headers the workflow scheduled the task with, by name: each
    /// value's bytes, as the task's input is. Empty from an engine that does
    /// not report them.
    pub headers: std::collections::HashMap<String, Vec<u8>>,
}

/// Poller for workflow execution steps.
///
/// Long-polls the server for workflow execution work.
///
/// # Examples
///
/// ```rust,ignore
/// use orcher_sdk_core::worker::{WorkflowExecutionPoller, PollerConfig};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let config = PollerConfig::default();
/// let poller = WorkflowExecutionPoller::new(config, "http://localhost:50051").await?;
/// # Ok(())
/// # }
/// ```
pub struct WorkflowExecutionPoller {
    /// Poller configuration.
    config: Arc<PollerConfig>,

    /// gRPC client for `ExecutionService`.
    client: ExecutionServiceClient<crate::transport::instrument::WireChannel>,

    /// Shutdown signal.
    shutdown: tokio::sync::watch::Receiver<bool>,

    /// Channel the polled work is sent to.
    task_sender: mpsc::Sender<WorkflowExecutionTask>,

    /// Poll request built once and cloned for each poll.
    poll_request_template: PollWorkflowExecutionRequest,

    /// Shared with the driver's other pollers: whether this one may poll now.
    scaler: Option<Arc<PollerScaler>>,

    /// Shared with the driver: a credit is taken before each poll and spent
    /// on the work it brings.
    credits: Option<Arc<Credits>>,

    /// Shared with the driver: renews the claim of each activation this
    /// poller brings, from when it arrives until its report is sent.
    renewals: Option<crate::worker::claim_renewal::ClaimRenewals>,

    /// How a hand-back made while running is retried: the driver's
    /// completion retry settings, shared so a later change reaches this
    /// poller, or the defaults for a poller of its own.
    report_retry: SharedRetry,
    /// Shared with the workflow host: the runs a poll is restricted to while
    /// every live-run place is taken. `None`: every poll takes any run.
    scope: Option<Arc<crate::worker::poll::scope::PollScope>>,

    /// Whether to ask for several items in one poll. Cleared for good once
    /// the engine answers that it hands out only one.
    batch_polls: bool,

    /// The process's journals of the runs it activates, which an activation
    /// carrying only new entries is joined to. `None` when it keeps none.
    histories: Option<&'static crate::wire::history::RunHistories>,

    /// This poller's number among its driver's pollers, from 0.
    index: usize,

    /// Server address, used to reconnect after a cool-off.
    server_url: String,

    /// Consecutive polls that returned no work.
    consecutive_idle_polls: u32,
    /// Whether the last poll brought work; see [`batch_size`].
    last_poll_worked: bool,

    /// Consecutive polls that ended in a normal long-poll timeout.
    consecutive_timeouts: u32,

    /// End of the current cool-off; when set, the poller sleeps until then and reconnects.
    cooloff_until: Option<std::time::Instant>,

    /// The worker session, on [`Transport::Stream`](crate::worker::session::Transport):
    /// while it serves, the first poller takes the activations it pushes and
    /// the others wait. `None` once the worker polls.
    session: Option<Arc<crate::worker::session::Session>>,

    /// What the session pushes, for the first poller.
    stream: Option<
        crate::worker::session::StreamSource<
            orcher_proto::orcher::v1::PollWorkflowExecutionResponse,
        >,
    >,
}

impl WorkflowExecutionPoller {
    /// Connects to the server and creates a workflow execution poller.
    ///
    /// # Arguments
    ///
    /// * `config` - Poller configuration
    /// * `server_url` - Server address
    /// * `shutdown` - Shutdown signal sender; the poller subscribes to it
    /// * `task_sender` - Channel the polled execution steps are sent to
    ///
    /// # Errors
    ///
    /// Returns an error if the address or TLS settings are invalid, or the
    /// connection fails.
    pub async fn new(
        config: PollerConfig,
        server_url: impl Into<String>,
        shutdown: tokio::sync::watch::Sender<bool>,
        task_sender: mpsc::Sender<WorkflowExecutionTask>,
    ) -> Result<Self> {
        let address = server_url.into();
        tracing::debug!(
            server_url = %LogText(&address),
            task_queue = %LogText(&config.task_queue),
            namespace = %LogText(&config.namespace),
            "WorkflowPoller: Connecting to ORCHER server..."
        );

        crate::transport::plaintext::check_credential_transport(
            &address,
            config.api_key.is_some(),
        )?;
        // Through the same builder as the driver's channel manager, so this
        // connection carries the same TLS setting as the one that was just
        // reported connected.
        let channel = crate::transport::channel::connect_channel(
            &address,
            config.tls_config.as_ref(),
            config.connect_timeout,
            &config.wire,
            config.api_key.as_ref(),
        )
        .await?;

        tracing::debug!(
            server_url = %LogText(&address),
            "WorkflowPoller: Successfully connected to ORCHER server"
        );

        let shutdown_rx = shutdown.subscribe();

        // Built once; each poll clones it.
        let poll_request_template = PollWorkflowExecutionRequest {
            task_queue: config.task_queue.clone(),
            namespace: config.namespace.clone(),
            identity: config.identity.clone(),
            poll_timeout: Some(prost_types::Duration {
                seconds: config.poll_timeout_seconds,
                nanos: 0,
            }),
            // Sent on every poll so the server can bind an execution to this
            // release the first time this worker claims it. Empty means "not
            // declared".
            version_id: config.version_id.clone().unwrap_or_default(),
            // Which process this is, so a shutdown it announces stops its own
            // polls and not those of a later process reusing its identity.
            worker_instance_id: crate::worker::lifecycle::worker_instance_id().to_string(),
            // What the run's step ids may be; the engine routes and binds by it.
            supported_step_ids: config
                .supported_step_ids
                .iter()
                .map(|&scheme| i32::from(scheme))
                .collect(),
            // A release check hands a release's workers verify activations;
            // a worker that declares none checks none.
            verify_activations: config.verify_activations
                && config.version_id.as_deref().is_some_and(|v| !v.is_empty()),
            // Runs move to the queue's current release only through workers
            // that name a release; one that names none moves nothing.
            candidate_activations: config.candidate_activations
                && config.version_id.as_deref().is_some_and(|v| !v.is_empty()),
            // A journal too large for one message comes in parts, read
            // before the activation is run (`wire::journal_parts`).
            reads_journal_parts: true,
            ..Default::default()
        };
        let histories = (config.history_cache_bytes > 0)
            .then(|| crate::wire::history::RunHistories::of_process(config.history_cache_bytes))
            .filter(|histories| histories.keeps());
        // The engine sends only a run's new entries to a process that says
        // it keeps the rest.
        let mut poll_request_template = poll_request_template;
        poll_request_template.history_cached = histories.is_some();

        let poller = Self {
            client: crate::transport::limits::sized!(
                ExecutionServiceClient::new(channel),
                config.max_message_bytes
            ),
            config: Arc::new(config),
            shutdown: shutdown_rx,
            task_sender,
            poll_request_template,
            scaler: None,
            credits: None,
            renewals: None,
            report_retry: SharedRetry::default(),
            scope: None,
            batch_polls: true,
            histories,
            index: 0,
            server_url: address,
            consecutive_idle_polls: 0,
            last_poll_worked: false,
            consecutive_timeouts: 0,
            cooloff_until: None,
            session: None,
            stream: None,
        };

        Ok(poller)
    }

    /// Share a scaler with the driver's other pollers; this poller is number
    /// `index` among them. Without one it always polls.
    pub fn with_scaler(mut self, scaler: Arc<PollerScaler>, index: usize) -> Self {
        self.scaler = Some(scaler);
        self.index = index;
        self
    }

    /// Poll only with a credit from the driver's, spent on the activation the
    /// poll brings. Without credits it polls whatever the driver has in hand.
    pub(crate) fn with_credits(mut self, credits: Arc<Credits>) -> Self {
        self.credits = Some(credits);
        self
    }

    /// Take activations from the worker `session` while it serves: the
    /// first poller takes what it pushes, and the others wait until the
    /// worker polls instead. Call after [`with_renewals`](Self::with_renewals),
    /// so the session says what this poller's polls would.
    pub(crate) fn with_session(mut self, session: Arc<crate::worker::session::Session>) -> Self {
        if self.index == 0 && self.credits.is_some() {
            self.stream = session.activations(&self.poll_request_template, self.shutdown.clone());
        }
        self.session = Some(session);
        self
    }

    /// Have `renewals` renew the claim of each activation this poller brings
    /// with a claim term. Without them no claim is renewed.
    pub(crate) fn with_renewals(
        mut self,
        renewals: crate::worker::claim_renewal::ClaimRenewals,
    ) -> Self {
        self.renewals = Some(renewals);
        // The engine may then give the activations it hands out a short
        // claim term: one renewed every third of it, as `renewals` does, is
        // held for as long as it runs, and one whose worker stopped answering
        // goes back to its queue within the term rather than the engine's
        // default. A poller without renewals never says so.
        self.poll_request_template.renews_claims = true;
        self
    }

    /// Retry the hand-backs this poller makes while running as the driver
    /// retries its completions, with `retry`.
    pub(crate) fn with_report_retry(mut self, retry: SharedRetry) -> Self {
        self.report_retry = retry;
        self
    }

    /// Hand `leftover` back in the background, retried as a completion is:
    /// the poller goes on polling meanwhile, and a hand-back that does not
    /// land would leave its run idle until the engine's claim timeout.
    fn release_retried(&self, leftover: crate::worker::lifecycle::Leftover) {
        let client = self.client.clone();
        let config = Arc::clone(&self.config);
        let retry = self.report_retry.get();
        let shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            crate::worker::lifecycle::release_on(
                client,
                &config.namespace,
                &config.identity,
                config.organization_id.as_deref(),
                leftover,
                crate::worker::lifecycle::Persist::Retried {
                    retry: &retry,
                    shutdown,
                },
            )
            .await;
        });
    }

    /// Restrict each poll to the runs `scope` names while it names any.
    pub(crate) fn with_scope(mut self, scope: Arc<crate::worker::poll::scope::PollScope>) -> Self {
        self.scope = Some(scope);
        self
    }

    /// The request for a poll made now: the prebuilt one, restricted to the
    /// runs the worker holds, and those still cheap to replay, while every
    /// live-run place is taken, and then waiting no longer than the
    /// restriction lasts.
    fn poll_request(&self) -> PollWorkflowExecutionRequest {
        let mut request = self.poll_request_template.clone();
        if let Some(held) = self.scope.as_ref().and_then(|scope| scope.now()) {
            request.only_held_runs = Some(HeldRuns {
                execution_ids: held.runs,
                or_journal_up_to: held.up_to,
                ..Default::default()
            });
            let most = Duration::from_secs(self.config.poll_timeout_seconds.max(0) as u64);
            let wait = held.left.min(most);
            request.poll_timeout = Some(prost_types::Duration {
                seconds: wait.as_secs() as i64,
                nanos: wait.subsec_nanos() as i32,
            });
        }
        request
    }

    /// Polls for workflow execution steps until shutdown.
    ///
    /// Runs until shutdown is requested or the driver stops taking
    /// activations. Polled steps are sent through `task_sender`. Errors from
    /// the server are retried with backoff and never end the loop.
    ///
    /// # Errors
    ///
    /// Returns an error if reconnecting after a cool-off fails.
    pub async fn poll_loop(&mut self) -> Result<()> {
        tracing::debug!(
            task_queue = %LogText(&self.config.task_queue),
            namespace = %LogText(&self.config.namespace),
            "Starting workflow execution poller"
        );

        // Cool-off settings.
        //
        // Tuned for work that arrives in bursts with idle periods between
        // them. Entering cool-off too eagerly puts pollers to sleep between
        // bursts and delays new work by 30 seconds or more.
        //
        // With a 500ms sleep after each idle poll, 100 idle polls is about 50
        // seconds of idleness before cool-off, which leaves the engine time to
        // produce new work.
        //
        // Cool-off is meant for a server that is overloaded or failing
        // repeatedly, not for ordinary idle periods.
        const MAX_CONSECUTIVE_IDLE: u32 = 100;
        const MAX_CONSECUTIVE_TIMEOUTS: u32 = 20;
        const INITIAL_COOLOFF_MS: u64 = 500;
        const MAX_COOLOFF_MS: u64 = 5_000;

        fn calc_backoff(attempts: u32) -> Duration {
            let base = INITIAL_COOLOFF_MS;
            let max = MAX_COOLOFF_MS;
            // Doubles from 500ms and stops growing at 4s, under the 5s cap.
            let shift = attempts.saturating_sub(1).min(3);
            let ms = base.saturating_mul(1u64 << shift);
            Duration::from_millis(std::cmp::min(ms, max))
        }

        // Errors the status table does not know: counted so the retry backs
        // off, reset by the next successful poll.
        let mut consecutive_errors: u32 = 0;
        let mut refusals = CredentialRefusals::default();

        // Resolves once the driver has stopped taking activations.
        let driver_gone = self.task_sender.clone();

        loop {
            // Checked before each poll, never during one. Once shut down, no
            // new poll starts; one already out is left to finish, because by
            // the time it answers the engine may already have claimed the
            // activation it carries, and cancelling the call would not give
            // that back. What it brings is handed to the driver, which keeps
            // taking activations for its shutdown grace.
            if *self.shutdown.borrow() || self.task_sender.is_closed() {
                tracing::debug!("Workflow execution poller shutting down");
                break;
            }

            // In cool-off: sleep until it ends, then reconnect.
            if let Some(until) = self.cooloff_until {
                let now = std::time::Instant::now();
                if now < until {
                    let sleep_for = until.saturating_duration_since(now);
                    tracing::warn!(
                        sleep_ms = sleep_for.as_millis(),
                        "Workflow poller in cool-off"
                    );
                    self.pause(sleep_for).await;
                    if *self.shutdown.borrow() || self.task_sender.is_closed() {
                        continue;
                    }
                }

                // Recreate channel/client after cool-off
                let channel = crate::transport::channel::connect_channel(
                    &self.server_url,
                    self.config.tls_config.as_ref(),
                    self.config.connect_timeout,
                    &self.config.wire,
                    self.config.api_key.as_ref(),
                )
                .await
                .map_err(|e| {
                    Error::connection(format!("Failed to reconnect to {}: {}", self.server_url, e))
                })?;
                self.client = crate::transport::limits::sized!(
                    ExecutionServiceClient::new(channel),
                    self.config.max_message_bytes
                );
                self.cooloff_until = None;
                self.consecutive_idle_polls = 0;
                self.consecutive_timeouts = 0;
            }

            // On the worker stream, the first poller takes what the session
            // pushes and the others wait, until the worker polls instead.
            let on_stream = match self.session.clone() {
                Some(session) if session.has_fallen_back() => {
                    // Polling until the stream opens again: the credits
                    // held for it are this poller's to poll with.
                    if let Some(stream) = self.stream.as_mut() {
                        stream.release();
                    }
                    false
                }
                Some(_) if self.stream.is_some() => true,
                _ => false,
            };
            if let Some(session) = self.session.clone() {
                if !session.has_fallen_back() && self.stream.is_none() {
                    let driver_gone = self.task_sender.clone();
                    let shutdown = &mut self.shutdown;
                    tokio::select! {
                        _ = session.fell_back() => {}
                        _ = driver_gone.closed() => {}
                        _ = async {
                            if shutdown.wait_for(|stop| *stop).await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        } => {}
                    }
                    continue;
                }
            }

            // While the driver's polls bring no work for this poller to
            // share, it waits; a poll that brings work lets it in again.
            if let Some(scaler) = self.scaler.clone() {
                if !scaler.may_poll(self.index) {
                    self.park(&scaler).await;
                    continue;
                }
            }

            let (result, in_hand) = if let Some(mut stream) =
                on_stream.then(|| self.stream.take()).flatten()
            {
                let round = self.take_pushed(&mut stream).await;
                self.stream = Some(stream);
                match round {
                    Round::Items(tasks, credits) => (Ok(tasks), credits),
                    Round::Nothing => continue,
                    Round::Stop => break,
                }
            } else {
                // Only with room for what the poll brings: with every credit
                // spent on work not yet reported, it waits. Of an engine that
                // hands out several items to a poll, it asks for as many as it
                // has credits free.
                let mut in_hand: Vec<Credit> = Vec::new();
                if let Some(credits) = self.credits.clone() {
                    match self.wait_for_credit(&credits).await {
                        Some(credit) => in_hand.push(credit),
                        // Told to stop: the check above ends the loop.
                        None => continue,
                    }
                    let batch = batch_size(self.batch_polls, &credits, self.last_poll_worked);
                    while in_hand.len() < batch {
                        match credits.try_acquire_extra() {
                            Some(credit) => in_hand.push(credit),
                            None => break,
                        }
                    }
                }
                let max_items = in_hand.len().max(1);

                // Poll for work; this waits up to `poll_timeout_seconds`.
                //
                // Abandoned only when the driver has stopped taking activations:
                // its grace is over, or it is gone. Whatever the poll brought
                // could not be handed over then anyway. A poll that has already
                // answered wins over that, so an activation that has arrived is
                // always offered to the driver.
                let result = tokio::select! {
                    biased;
                    result = self.poll_inner(max_items) => result,
                    _ = driver_gone.closed() => {
                        tracing::info!(
                            task_queue = %LogText(&self.config.task_queue),
                            "Workflow driver stopped taking activations; abandoning the poll in flight"
                        );
                        break;
                    }
                };
                (result, in_hand.into_iter().map(Some).collect::<Vec<_>>())
            };

            match result {
                Ok(tasks) if !tasks.is_empty() => {
                    // Work arrived: reset the idle, timeout and error counts,
                    // and let one more poller poll.
                    if let Some(scaler) = &self.scaler {
                        scaler.worked();
                    }
                    self.consecutive_idle_polls = 0;
                    self.consecutive_timeouts = 0;
                    consecutive_errors = 0;
                    refusals.accepted("Workflow");
                    self.last_poll_worked = true;

                    // Each activation spends one of the credits the poll was
                    // made with; those left over go back when dropped.
                    let mut in_hand = in_hand.into_iter();
                    let mut tasks = tasks.into_iter();
                    let mut stopped = false;
                    while let Some((task, claim_term, takes_steps)) = tasks.next() {
                        tracing::debug!(
                            task_queue = %LogText(&self.config.task_queue),
                            workflow_id = %LogText(&task.client_workflow_id),
                            run_id = %LogText(&task.execution.run_id),
                            workflow_type = %LogText(&task.workflow_type),
                            "Received workflow execution task"
                        );
                        let token = crate::worker::poll::completion::activation_token(
                            task.task_token.clone(),
                            task.stream_entry_id.as_deref(),
                        );
                        if let (Some(credits), Some(credit)) =
                            (&self.credits, in_hand.next().flatten())
                        {
                            credits.spend(
                                credit,
                                token.clone(),
                                Some(activation_lapse(claim_term)),
                            );
                        }
                        if let (Some(renewals), Some(term)) = (&self.renewals, claim_term) {
                            renewals.hold(
                                token.clone(),
                                crate::worker::claim_renewal::Checkpoint {
                                    workflow_id: task.execution.workflow_id.clone(),
                                    run_id: task.execution.run_id.clone(),
                                    stream_entry_id: task
                                        .stream_entry_id
                                        .clone()
                                        .unwrap_or_default(),
                                    commands: Vec::new(),
                                },
                                term,
                                takes_steps,
                            );
                        }
                        if let Err(mpsc::error::SendError(task)) = self.task_sender.send(task).await
                        {
                            if let Some(credits) = &self.credits {
                                drop(credits.give_back(&token));
                            }
                            if let Some(renewals) = &self.renewals {
                                renewals.forget(&token);
                            }
                            // The engine counts these activations as claimed
                            // by this worker. Handed back, they go to the next
                            // poll immediately. An engine that cannot take
                            // them back holds them until their claim timeout,
                            // hence the warning.
                            for task in
                                std::iter::once(task).chain(tasks.by_ref().map(|(t, _, _)| t))
                            {
                                tracing::warn!(
                                    task_queue = %LogText(&self.config.task_queue),
                                    workflow_id = %LogText(&task.client_workflow_id),
                                    run_id = %LogText(&task.execution.run_id),
                                    "Workflow driver stopped before this activation could be \
                                     handed to it; handing it back to the engine"
                                );
                                self.release(task).await;
                            }
                            stopped = true;
                        }
                    }
                    if stopped {
                        break;
                    }
                }
                Ok(_) => {
                    drop(in_hand);
                    // No work available - server timed out after long-poll
                    tracing::trace!("No workflow execution work available (timeout)");
                    // An empty answer is still an answer: the path works again.
                    consecutive_errors = 0;
                    refusals.accepted("Workflow");
                    self.consecutive_idle_polls = self.consecutive_idle_polls.saturating_add(1);
                    self.last_poll_worked = false;
                    if let Some(scaler) = &self.scaler {
                        scaler.idle(self.index);
                    }

                    // Enter cool-off after too many idle polls
                    if self.consecutive_idle_polls >= MAX_CONSECUTIVE_IDLE {
                        let backoff = calc_backoff(self.consecutive_idle_polls);
                        // Jitter 0..250ms
                        let jitter = {
                            let now = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or(Duration::from_secs(0));
                            Duration::from_millis((now.as_nanos() % 250) as u64)
                        };
                        self.cooloff_until = Some(std::time::Instant::now() + backoff + jitter);
                        tracing::warn!(
                            idle_count = self.consecutive_idle_polls,
                            cooloff_ms = (backoff + jitter).as_millis(),
                            "Workflow poller entering cool-off due to idle polls"
                        );
                        continue;
                    }

                    // Sleep briefly so an idle loop does not spin the CPU.
                    self.pause(Duration::from_millis(500)).await;
                }
                Err(e) => {
                    drop(in_hand);
                    // Timeouts are normal during long polling; they are not warnings.
                    if e.is_normal_timeout() {
                        tracing::trace!(
                            task_queue = %LogText(&self.config.task_queue),
                            "Poll timeout (normal during long-polling)"
                        );
                        self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);
                        if let Some(scaler) = &self.scaler {
                            scaler.idle(self.index);
                        }

                        // Enter cool-off after too many timeouts
                        if self.consecutive_timeouts >= MAX_CONSECUTIVE_TIMEOUTS {
                            let backoff = calc_backoff(self.consecutive_timeouts);
                            // Jitter 0..250ms
                            let jitter = {
                                let now = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap_or(Duration::from_secs(0));
                                Duration::from_millis((now.as_nanos() % 250) as u64)
                            };
                            self.cooloff_until = Some(std::time::Instant::now() + backoff + jitter);
                            tracing::warn!(
                                timeout_count = self.consecutive_timeouts,
                                cooloff_ms = (backoff + jitter).as_millis(),
                                "Workflow poller entering cool-off due to timeouts"
                            );
                            continue;
                        }

                        // Sleep briefly so the loop does not spin the CPU.
                        self.pause(Duration::from_millis(500)).await;
                    } else if let Some(wait) = refusals.refused(&e, "Workflow") {
                        self.pause(wait + poll_jitter()).await;
                    } else if e.is_retryable() {
                        tracing::warn!(
                            error = %LogText(&e),
                            task_queue = %LogText(&self.config.task_queue),
                            "Workflow poll failed (retryable), backing off 2s"
                        );
                        // Jitter, so many pollers do not retry in lockstep.
                        let jitter_ms = (std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_millis()
                            % 1000) as u64;
                        self.pause(Duration::from_secs(2) + Duration::from_millis(jitter_ms))
                            .await;
                    } else {
                        // Never stop. A proxy in front of a restarting engine can
                        // answer with an HTML 502, which tonic reports as `Internal`
                        // "protocol error" and the status table does not treat as
                        // retryable. Returning here would end the poller for the
                        // life of the process while the task pollers, which never
                        // stop, recover. No error a poller can observe is worth
                        // going quiet forever, so back off and try again.
                        consecutive_errors = consecutive_errors.saturating_add(1);
                        let backoff = unexpected_poll_error_backoff(consecutive_errors);
                        tracing::error!(
                            error = %LogText(&e),
                            task_queue = %LogText(&self.config.task_queue),
                            consecutive_errors,
                            retry_in_ms = backoff.as_millis(),
                            "Workflow poll failed with an unexpected error, retrying"
                        );
                        self.pause(backoff).await;
                    }
                }
            }
        }

        tracing::debug!("Workflow execution poller stopped");
        Ok(())
    }

    /// Waits until this poller may poll again, or is told to stop.
    async fn park(&mut self, scaler: &PollerScaler) {
        let driver_gone = self.task_sender.clone();
        let shutdown = &mut self.shutdown;
        let index = self.index;
        tokio::select! {
            _ = scaler.turn(index) => {}
            _ = driver_gone.closed() => {}
            _ = async {
                if shutdown.wait_for(|stop| *stop).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }

    /// Waits for a credit to poll with; `None` if told to stop meanwhile.
    async fn wait_for_credit(&mut self, credits: &Credits) -> Option<Credit> {
        let driver_gone = self.task_sender.clone();
        let shutdown = &mut self.shutdown;
        tokio::select! {
            credit = credits.acquire() => Some(credit),
            _ = driver_gone.closed() => None,
            _ = async {
                if shutdown.wait_for(|stop| *stop).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => None,
        }
    }

    /// Waits `duration` between polls, or less if the poller is told to stop
    /// meanwhile, so a shutdown is not held up by a backoff of up to thirty
    /// seconds.
    async fn pause(&mut self, duration: Duration) {
        let driver_gone = self.task_sender.clone();
        let shutdown = &mut self.shutdown;
        tokio::select! {
            _ = tokio::time::sleep(duration) => {}
            _ = driver_gone.closed() => {}
            _ = async {
                // A dropped sender is not a request to stop: a poller built
                // outside a driver may have been handed one it does not keep.
                if shutdown.wait_for(|stop| *stop).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }

    /// Hand back an activation this poller received and could not pass on.
    ///
    /// The driver has stopped by then, so there is no grace left to spend:
    /// the release gets a short bound of its own, and the process may well
    /// exit before it is answered. That leaves the activation to its claim
    /// timeout, just as if no release had been sent.
    async fn release(&self, task: WorkflowExecutionTask) {
        let verify = task.verify_token.is_some();
        let token = crate::worker::poll::completion::activation_token(
            task.task_token,
            task.stream_entry_id.as_deref(),
        );
        crate::worker::lifecycle::release_on(
            self.client.clone(),
            &self.config.namespace,
            &self.config.identity,
            self.config.organization_id.as_deref(),
            crate::worker::lifecycle::Leftover {
                workflow_id: task.execution.workflow_id,
                run_id: task.execution.run_id,
                token,
                retried: false,
                history_missing: false,
                verify,
                refused: None,
            },
            crate::worker::lifecycle::Persist::Once(
                crate::worker::lifecycle::SHUTDOWN_NOTICE_TIMEOUT,
            ),
        )
        .await;
    }

    /// One round of taking activations from the worker session: hand it
    /// the credits for what it may push, and take what it pushes within a
    /// poll's wait, as a poll would bring them.
    async fn take_pushed(
        &mut self,
        stream: &mut crate::worker::session::StreamSource<
            orcher_proto::orcher::v1::PollWorkflowExecutionResponse,
        >,
    ) -> Round<Polled> {
        let Some(credits) = self.credits.clone() else {
            return Round::Nothing;
        };
        let mut in_hand = Vec::new();
        if stream.stashed() == 0 {
            match self.wait_for_credit(&credits).await {
                Some(credit) => in_hand.push(credit),
                None => return Round::Nothing,
            }
        }
        let batch = stream_batch(&credits, self.last_poll_worked);
        while stream.stashed() + in_hand.len() < batch {
            match credits.try_acquire_extra() {
                Some(credit) => in_hand.push(credit),
                None => break,
            }
        }
        let most = stream_wait(self.config.poll_timeout_seconds);
        let (wait, scope) = match self.scope.as_ref().and_then(|scope| scope.now()) {
            Some(held) => (
                held.left.min(most),
                crate::worker::session::Scope {
                    held_runs_only: true,
                    or_journal_up_to: held.up_to,
                    runs: held.runs,
                },
            ),
            None => (most, crate::worker::session::Scope::default()),
        };
        let driver_gone = self.task_sender.clone();
        let pushed = tokio::select! {
            biased;
            pushed = stream.next(in_hand, wait, scope) => pushed,
            _ = driver_gone.closed() => return Round::Stop,
        };
        let mut polled = Vec::new();
        let mut used = Vec::new();
        for (response, credit) in pushed {
            if response.workflow_id.is_empty() {
                continue;
            }
            if let Some(activation) = self.accept(response).await {
                polled.push(activation);
                used.push(credit);
            }
        }
        if polled.is_empty() {
            Round::Nothing
        } else {
            Round::Items(polled, used)
        }
    }

    /// Polls once for a workflow execution step.
    /// Polls once for up to `max_items` activations, asking for several
    /// only of an engine that hands them out.
    async fn poll_inner(&mut self, max_items: usize) -> Result<Vec<Polled>> {
        if max_items > 1 && self.batch_polls {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let mut request = tonic::Request::new(PollWorkflowExecutionsRequest {
                poll: Some(self.poll_request()),
                max_items: u32::try_from(max_items).unwrap_or(u32::MAX),
                ..Default::default()
            });
            request.set_timeout(Duration::from_secs(
                self.config.poll_timeout_seconds as u64 + 10,
            ));
            stamp_poll(&mut request, &self.config);
            match self.client.poll_workflow_executions(request).await {
                Ok(response) => {
                    let mut tasks = Vec::new();
                    for execution in response.into_inner().executions {
                        if execution.workflow_id.is_empty() {
                            continue;
                        }
                        tasks.extend(self.accept(execution).await);
                    }
                    return Ok(tasks);
                }
                Err(e) if e.code() == tonic::Code::Unimplemented => {
                    tracing::debug!(
                        task_queue = %LogText(&self.config.task_queue),
                        "The engine hands out one activation per poll; polling for one at a time"
                    );
                    self.batch_polls = false;
                }
                Err(e) if e.code() == tonic::Code::DeadlineExceeded => {
                    return Err(Error::timeout("poll workflow executions"));
                }
                Err(e) => {
                    let e = crate::transport::clarify(e);
                    log_poll_error(&e, "Workflow");
                    return Err(Error::Status(crate::wire::status::status(e)));
                }
            }
        }
        Ok(self.poll_once_inner().await?.into_iter().collect())
    }

    async fn poll_once_inner(&mut self) -> Result<Option<Polled>> {
        // A short sleep, so no failure mode can turn the poll loop into a busy spin.
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Clone the prebuilt request rather than building one for each poll.
        let request_body = self.poll_request();

        // Give the call 10 seconds more than the long poll, so the client does
        // not time out before the server answers.
        let grpc_deadline = Duration::from_secs(self.config.poll_timeout_seconds as u64 + 10);
        let mut request = tonic::Request::new(request_body);
        request.set_timeout(grpc_deadline);

        // Organization header, if configured.
        if let Some(ref org_id) = self.config.organization_id {
            if let Ok(value) = org_id.parse() {
                request.metadata_mut().insert("x-organization-id", value);
            }
        }

        // How much this poller can receive, so the engine fails what will
        // not fit rather than handing it out to be refused here.
        crate::transport::limits::state_receive_limit(&mut request, self.config.max_message_bytes);

        // This is the hot path: only work and errors are logged, not every poll.

        let start = std::time::Instant::now();
        let response = self.client.poll_workflow_execution(request).await;
        let elapsed = start.elapsed();

        let response = response.map_err(|e| {
            if e.code() == tonic::Code::DeadlineExceeded {
                // Expected during long polling; the loop treats it as a
                // normal timeout.
                tracing::trace!("Poll timeout (expected during long-poll)");
                return Error::timeout("poll workflow execution");
            }
            // A message over the size limit is said as such, not as tonic's
            // "decoded message length too large".
            let e = crate::transport::clarify(e);
            log_poll_error(&e, "Workflow");
            Error::Status(crate::wire::status::status(e))
        })?;

        let poll_response = response.into_inner();

        // An empty id means the poll brought no work.
        if poll_response.workflow_id.is_empty() {
            tracing::trace!(
                elapsed_ms = elapsed.as_millis(),
                "No workflow execution work available"
            );
            return Ok(None);
        }

        let Some(polled) = self.accept(poll_response).await else {
            return Ok(None);
        };

        tracing::debug!(
            workflow_id = %LogText(&polled.0.client_workflow_id),
            execution_id = %LogText(&polled.0.execution.run_id),
            workflow_type = %LogText(&polled.0.workflow_type),
            elapsed_ms = elapsed.as_millis(),
            "Polled workflow execution task"
        );

        Ok(Some(polled))
    }

    /// The activation `response` as the task the driver runs: its payloads
    /// opened, and carrying its run's whole journal, joined from the entries
    /// the process holds when it carries only the new ones. `None` when those
    /// are not held, after handing it back so the engine sends the whole
    /// journal next time, and `None` when a payload cannot be opened.
    async fn accept(
        &self,
        mut response: orcher_proto::orcher::v1::PollWorkflowExecutionResponse,
    ) -> Option<Polled> {
        // Opened before the join, so each entry is opened once: the entries
        // the process holds were opened when they arrived.
        if let Err(error) =
            crate::wire::seal::open_activation(self.config.payload_seal.as_ref(), &mut response)
        {
            self.hand_back_unreadable(response, &error);
            return None;
        }
        if crate::wire::journal_parts::in_parts(&response) {
            if let Err(error) = self.read_rest(&mut response).await {
                return self.hand_back_unread(response, &error);
            }
        }
        let joined = match self.histories {
            // A verify activation carries the whole journal, and is no
            // activation of the run here: nothing of it is kept.
            Some(_) if !response.verify_token.is_empty() => Ok(Joined::whole(&mut response)),
            Some(histories) => histories.join(&mut response),
            // Keeping nothing, this poller said so: every activation carries
            // the whole journal.
            None => Ok(Joined::whole(&mut response)),
        };
        let Ok(joined) = joined else {
            self.release_retried(crate::worker::lifecycle::Leftover {
                token: crate::worker::poll::completion::activation_token(
                    response.stream_entry_id.clone().into_bytes(),
                    Some(response.stream_entry_id.as_str()).filter(|t| !t.is_empty()),
                ),
                workflow_id: response.workflow_id,
                run_id: response.execution_id,
                retried: false,
                history_missing: true,
                verify: false,
                refused: None,
            });
            return None;
        };
        crate::worker::record::activation_with(&response, &joined.journal);
        let claim_term = crate::wire::checkpoint::claim_term(&response);
        let takes_steps = response.checkpoint_commands_accepted;
        let mut task = WorkflowExecutionTask::from(response);
        task.journal = joined.journal;
        task.journal_extended = joined.extended;
        Some((task, claim_term, takes_steps))
    }

    /// Read the rest of the journal `response` carries the first part of,
    /// and join it on, each part's payloads opened as it comes.
    async fn read_rest(
        &self,
        response: &mut orcher_proto::orcher::v1::PollWorkflowExecutionResponse,
    ) -> std::result::Result<(), ReadRest> {
        use crate::wire::journal_parts;
        // Half the message limit, so a page and what wraps it always fit.
        let max_bytes = (self.config.max_message_bytes / 2) as u64;
        while journal_parts::in_parts(response) {
            let request = journal_parts::next_page(
                response,
                &self.config.namespace,
                &self.config.identity,
                crate::worker::lifecycle::worker_instance_id(),
                max_bytes,
            );
            let mut page = self.read_page(request).await?;
            crate::wire::seal::open_journal_part(
                self.config.payload_seal.as_ref(),
                &mut page.entries,
            )
            .map_err(ReadRest::Unreadable)?;
            journal_parts::join(response, page).map_err(ReadRest::Broken)?;
        }
        Ok(())
    }

    /// One page of an activation's journal: on the worker session while it
    /// serves, otherwise as its own call.
    async fn read_page(
        &self,
        request: orcher_proto::orcher::v1::ReadActivationJournalRequest,
    ) -> std::result::Result<orcher_proto::orcher::v1::ReadActivationJournalResponse, ReadRest>
    {
        let timeout = READ_JOURNAL_TIMEOUT;
        if let Some(session) = &self.session {
            let on_session = request.clone();
            match session
                .call(
                    &self.config.namespace,
                    &self.config.identity,
                    move || on_session,
                    timeout,
                )
                .await
            {
                crate::worker::session::Sent::Answered(page) => return Ok(page),
                crate::worker::session::Sent::Failed(status) => {
                    return Err(ReadRest::Refused(status))
                }
                crate::worker::session::Sent::Unary => {}
            }
        }
        let mut call = tonic::Request::new(request);
        call.set_timeout(timeout);
        if let Some(ref org_id) = self.config.organization_id {
            if let Ok(value) = org_id.parse() {
                call.metadata_mut().insert("x-organization-id", value);
            }
        }
        crate::transport::limits::state_receive_limit(&mut call, self.config.max_message_bytes);
        self.client
            .clone()
            .read_activation_journal(call)
            .await
            .map(tonic::Response::into_inner)
            .map_err(|status| ReadRest::Refused(crate::transport::clarify(status)))
    }

    /// Leave unrun an activation whose journal could not be read whole:
    /// handed back, so the engine offers it again, unless the engine said
    /// it is no longer this worker's to run.
    fn hand_back_unread(
        &self,
        response: orcher_proto::orcher::v1::PollWorkflowExecutionResponse,
        error: &ReadRest,
    ) -> Option<Polled> {
        if let ReadRest::Unreadable(error) = error {
            self.hand_back_unreadable(response, error);
            return None;
        }
        let gone = matches!(
            error,
            ReadRest::Refused(status)
                if matches!(status.code(), tonic::Code::FailedPrecondition | tonic::Code::NotFound)
        );
        tracing::warn!(
            task_queue = %LogText(&self.config.task_queue),
            workflow_id = %LogText(&response.workflow_id),
            run_id = %LogText(&response.execution_id),
            error = %LogText(&error),
            "The rest of a workflow activation's journal could not be read, so it is not run{}",
            if gone {
                "; the engine no longer has it for this worker"
            } else {
                "; it is handed back to the engine to be offered again"
            }
        );
        if !gone {
            self.release_retried(crate::worker::lifecycle::Leftover {
                token: crate::worker::poll::completion::activation_token(
                    response.stream_entry_id.clone().into_bytes(),
                    Some(response.stream_entry_id.as_str()).filter(|t| !t.is_empty()),
                ),
                workflow_id: response.workflow_id,
                run_id: response.execution_id,
                retried: false,
                history_missing: false,
                verify: false,
                refused: None,
            });
        }
        None
    }

    /// Say that `response` carries a payload this worker cannot open, and
    /// hand it back to the engine after a pause, or at once when the worker
    /// stops.
    ///
    /// The activation is not run and nothing is recorded against the run: a
    /// worker with the right codec carries it on. Failing the run instead
    /// would let one worker with the wrong key end runs the others can read.
    fn hand_back_unreadable(
        &self,
        response: orcher_proto::orcher::v1::PollWorkflowExecutionResponse,
        error: &Error,
    ) {
        let named = match response.client_workflow_id.as_str() {
            "" => response.workflow_id.as_str(),
            id => id,
        };
        tracing::error!(
            task_queue = %LogText(&self.config.task_queue),
            workflow_id = %LogText(&named),
            run_id = %LogText(&response.execution_id),
            workflow_type = %LogText(&response.workflow_type),
            error = %LogText(&error),
            retry_in_ms = UNREADABLE_ACTIVATION_HOLD.as_millis() as u64,
            "Workflow activation carries a payload this worker cannot open, so it is not run; \
             the run stays open and the activation is handed back to the engine to be tried \
             again. Give this worker the payload codec and key the run's payloads were written \
             with"
        );
        let leftover = crate::worker::lifecycle::Leftover {
            token: crate::worker::poll::completion::activation_token(
                response.stream_entry_id.clone().into_bytes(),
                Some(response.stream_entry_id.as_str()).filter(|t| !t.is_empty()),
            ),
            workflow_id: response.workflow_id,
            run_id: response.execution_id,
            retried: true,
            history_missing: false,
            verify: !response.verify_token.is_empty(),
            refused: None,
        };
        let client = self.client.clone();
        let config = Arc::clone(&self.config);
        let retry = self.report_retry.get();
        let mut shutdown = self.shutdown.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = tokio::time::sleep(UNREADABLE_ACTIVATION_HOLD) => {}
                _ = async {
                    // A dropped sender is not a request to stop; see `pause`.
                    if shutdown.wait_for(|stop| *stop).await.is_err() {
                        std::future::pending::<()>().await;
                    }
                } => {}
            }
            crate::worker::lifecycle::release_on(
                client,
                &config.namespace,
                &config.identity,
                config.organization_id.as_deref(),
                leftover,
                crate::worker::lifecycle::Persist::Retried {
                    retry: &retry,
                    shutdown,
                },
            )
            .await;
        });
    }
}

/// Poller for task executions.
///
/// Long-polls the server for task execution work.
///
/// # Examples
///
/// ```rust,ignore
/// use orcher_sdk_core::worker::{TaskExecutionPoller, PollerConfig};
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let config = PollerConfig::default();
/// let poller = TaskExecutionPoller::new(config, "http://localhost:50051").await?;
/// # Ok(())
/// # }
/// ```
pub struct TaskExecutionPoller {
    /// Poller configuration.
    config: Arc<PollerConfig>,

    /// gRPC client for `ExecutionService`.
    client: ExecutionServiceClient<crate::transport::instrument::WireChannel>,

    /// Shutdown signal.
    shutdown: tokio::sync::watch::Receiver<bool>,

    /// Channel the polled work is sent to.
    task_sender: mpsc::Sender<TaskExecutionTask>,

    /// Poll request built once and cloned for each poll.
    poll_request_template: PollTaskExecutionRequest,

    /// Shared with the driver's other pollers: whether this one may poll now.
    scaler: Option<Arc<PollerScaler>>,

    /// Shared with the driver: a credit is taken before each poll and spent
    /// on the work it brings.
    credits: Option<Arc<Credits>>,

    /// Whether to ask for several items in one poll. Cleared for good once
    /// the engine answers that it hands out only one.
    batch_polls: bool,

    /// Whether the last poll brought work; see [`batch_size`].
    last_poll_worked: bool,

    /// This poller's number among its driver's pollers, from 0.
    index: usize,

    /// See the workflow poller's.
    session: Option<Arc<crate::worker::session::Session>>,

    /// What the session pushes, for the first poller.
    stream: Option<
        crate::worker::session::StreamSource<orcher_proto::orcher::v1::PollTaskExecutionResponse>,
    >,
}

impl TaskExecutionPoller {
    /// Connects to the server and creates a task execution poller.
    ///
    /// # Arguments
    ///
    /// * `config` - Poller configuration
    /// * `server_url` - Server address
    /// * `shutdown` - Shutdown signal sender; the poller subscribes to it
    /// * `task_sender` - Channel the polled tasks are sent to
    ///
    /// # Errors
    ///
    /// Returns an error if the address or TLS settings are invalid, or the
    /// connection fails.
    pub async fn new(
        config: PollerConfig,
        server_url: impl Into<String>,
        shutdown: tokio::sync::watch::Sender<bool>,
        task_sender: mpsc::Sender<TaskExecutionTask>,
    ) -> Result<Self> {
        let address = server_url.into();
        tracing::debug!(
            server_url = %LogText(&address),
            task_queue = %LogText(&config.task_queue),
            namespace = %LogText(&config.namespace),
            "TaskPoller: Connecting to ORCHER server..."
        );

        crate::transport::plaintext::check_credential_transport(
            &address,
            config.api_key.is_some(),
        )?;
        // Through the same builder as the driver's channel manager, so this
        // connection carries the same TLS setting as the one that was just
        // reported connected.
        let channel = crate::transport::channel::connect_channel(
            &address,
            config.tls_config.as_ref(),
            config.connect_timeout,
            &config.wire,
            config.api_key.as_ref(),
        )
        .await?;

        tracing::debug!(
            server_url = %LogText(&address),
            "TaskPoller: Successfully connected to ORCHER server"
        );

        let shutdown_rx = shutdown.subscribe();

        // Built once; each poll clones it.
        let poll_request_template = PollTaskExecutionRequest {
            task_queue: config.task_queue.clone(),
            namespace: config.namespace.clone(),
            identity: config.identity.clone(),
            poll_timeout: Some(prost_types::Duration {
                seconds: config.poll_timeout_seconds,
                nanos: 0,
            }),
            task_queue_metadata: std::collections::HashMap::new(),
            // See the workflow poller.
            worker_instance_id: crate::worker::lifecycle::worker_instance_id().to_string(),
            task_capabilities: config.auto_heartbeat.then_some(
                orcher_proto::orcher::v1::TaskCapabilities {
                    auto_heartbeat: true,
                    ..Default::default()
                },
            ),
            ..Default::default()
        };

        let poller = Self {
            client: crate::transport::limits::sized!(
                ExecutionServiceClient::new(channel),
                config.max_message_bytes
            ),
            config: Arc::new(config),
            shutdown: shutdown_rx,
            task_sender,
            poll_request_template,
            scaler: None,
            credits: None,
            batch_polls: true,
            last_poll_worked: false,
            index: 0,
            session: None,
            stream: None,
        };

        Ok(poller)
    }

    /// Share a scaler with the driver's other pollers; this poller is number
    /// `index` among them. Without one it always polls.
    pub fn with_scaler(mut self, scaler: Arc<PollerScaler>, index: usize) -> Self {
        self.scaler = Some(scaler);
        self.index = index;
        self
    }

    /// Poll only with a credit from the driver's, spent on the task the poll
    /// brings. Without credits it polls whatever the driver has in hand.
    pub(crate) fn with_credits(mut self, credits: Arc<Credits>) -> Self {
        self.credits = Some(credits);
        self
    }

    /// Take tasks from the worker `session` while it serves; see the
    /// workflow poller's.
    pub(crate) fn with_session(mut self, session: Arc<crate::worker::session::Session>) -> Self {
        if self.index == 0 && self.credits.is_some() {
            self.stream = session.tasks(&self.poll_request_template, self.shutdown.clone());
        }
        self.session = Some(session);
        self
    }

    /// Polls for task executions until shutdown.
    ///
    /// Runs until shutdown is requested or the driver stops taking tasks.
    /// Polled tasks are sent through `task_sender`. Errors from the server are
    /// retried after a pause and never end the loop, so this always returns
    /// `Ok`.
    pub async fn poll_loop(&mut self) -> Result<()> {
        tracing::debug!(
            task_queue = %LogText(&self.config.task_queue),
            namespace = %LogText(&self.config.namespace),
            "Starting task execution poller"
        );

        tracing::debug!("Task poller: Entering main poll loop");

        // Cool-off settings.
        //
        // Tuned for work that arrives in bursts with idle periods between
        // them. Entering cool-off too eagerly puts pollers to sleep between
        // bursts and delays new work by 30 seconds or more.
        //
        // With a 500ms sleep after each idle poll, 100 idle polls is about 50
        // seconds of idleness before cool-off, which leaves the engine time to
        // produce new work.
        //
        // Cool-off is meant for a server that is overloaded or failing
        // repeatedly, not for ordinary idle periods.
        const MAX_CONSECUTIVE_IDLE: u32 = 100;
        const MAX_CONSECUTIVE_TIMEOUTS: u32 = 20;
        const INITIAL_COOLOFF_MS: u64 = 500;
        const MAX_COOLOFF_MS: u64 = 5_000;

        fn calc_backoff(attempts: u32) -> Duration {
            let base = INITIAL_COOLOFF_MS;
            let max = MAX_COOLOFF_MS;
            // Doubles from 500ms and stops growing at 4s, under the 5s cap.
            let shift = attempts.saturating_sub(1).min(3);
            let ms = base.saturating_mul(1u64 << shift);
            Duration::from_millis(std::cmp::min(ms, max))
        }

        // Idle and timeout tracking for cool-off.
        let mut consecutive_idle_polls: u32 = 0;
        let mut consecutive_timeouts: u32 = 0;
        let mut cooloff_until: Option<std::time::Instant> = None;
        let mut iteration_count: u64 = 0;
        let mut refusals = CredentialRefusals::default();

        // Resolves once the driver has stopped taking tasks.
        let driver_gone = self.task_sender.clone();

        loop {
            iteration_count += 1;

            // Checked before each poll, never during one. Once shut down, no
            // new poll starts; one already out is left to finish, because by
            // the time it answers the engine may already have started the
            // task it carries, and cancelling the call would not give that
            // back. What it brings is handed to the driver, which keeps
            // taking tasks for its shutdown grace.
            tracing::trace!(iteration = iteration_count, "Checking shutdown flag");
            if *self.shutdown.borrow() || self.task_sender.is_closed() {
                tracing::debug!("Task execution poller shutting down");
                break;
            }

            // In cool-off: sleep until it ends, then reset the counters.
            if let Some(until) = cooloff_until {
                let now = std::time::Instant::now();
                if now < until {
                    let sleep_for = until.saturating_duration_since(now);
                    tracing::warn!(sleep_ms = sleep_for.as_millis(), "Task poller in cool-off");
                    self.pause(sleep_for).await;
                }
                // Leave cool-off.
                cooloff_until = None;
                consecutive_idle_polls = 0;
                consecutive_timeouts = 0;
                if *self.shutdown.borrow() || self.task_sender.is_closed() {
                    continue;
                }
            }

            // On the worker stream, the first poller takes what the session
            // pushes and the others wait, until the worker polls instead.
            let on_stream = match self.session.clone() {
                Some(session) if session.has_fallen_back() => {
                    // Polling until the stream opens again: the credits
                    // held for it are this poller's to poll with.
                    if let Some(stream) = self.stream.as_mut() {
                        stream.release();
                    }
                    false
                }
                Some(_) if self.stream.is_some() => true,
                _ => false,
            };
            if let Some(session) = self.session.clone() {
                if !session.has_fallen_back() && self.stream.is_none() {
                    let driver_gone = self.task_sender.clone();
                    let shutdown = &mut self.shutdown;
                    tokio::select! {
                        _ = session.fell_back() => {}
                        _ = driver_gone.closed() => {}
                        _ = async {
                            if shutdown.wait_for(|stop| *stop).await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        } => {}
                    }
                    continue;
                }
            }

            // While the driver's polls bring no work for this poller to
            // share, it waits; a poll that brings work lets it in again.
            if let Some(scaler) = self.scaler.clone() {
                if !scaler.may_poll(self.index) {
                    self.park(&scaler).await;
                    continue;
                }
            }

            let (result, in_hand) =
                if let Some(mut stream) = on_stream.then(|| self.stream.take()).flatten() {
                    let round = self.take_pushed(&mut stream).await;
                    self.stream = Some(stream);
                    match round {
                        Round::Items(tasks, credits) => (Ok(tasks), credits),
                        Round::Nothing => continue,
                        Round::Stop => break,
                    }
                } else {
                    // Only with room for what the poll brings: with every credit
                    // spent on work not yet reported, it waits. Of an engine that
                    // hands out several items to a poll, it asks for as many as it
                    // has credits free.
                    let mut in_hand: Vec<Credit> = Vec::new();
                    if let Some(credits) = self.credits.clone() {
                        match self.wait_for_credit(&credits).await {
                            Some(credit) => in_hand.push(credit),
                            // Told to stop: the check above ends the loop.
                            None => continue,
                        }
                        let batch = batch_size(self.batch_polls, &credits, self.last_poll_worked);
                        while in_hand.len() < batch {
                            match credits.try_acquire_extra() {
                                Some(credit) => in_hand.push(credit),
                                None => break,
                            }
                        }
                    }
                    let max_items = in_hand.len().max(1);

                    // Poll for work; this waits up to `poll_timeout_seconds`.
                    //
                    // Abandoned only when the driver has stopped taking tasks: its
                    // grace is over, or it is gone. A poll that has already answered
                    // wins over that, so a task that has arrived is always offered
                    // to the driver.
                    let result = tokio::select! {
                        biased;
                        result = self.poll_inner(max_items) => result,
                        _ = driver_gone.closed() => {
                            tracing::info!(
                                task_queue = %LogText(&self.config.task_queue),
                                "Task driver stopped taking tasks; abandoning the poll in flight"
                            );
                            break;
                        }
                    };
                    (result, in_hand.into_iter().map(Some).collect::<Vec<_>>())
                };

            match result {
                Ok(tasks) if !tasks.is_empty() => {
                    // Work arrived: reset the idle and timeout counts, and let
                    // one more poller poll.
                    if let Some(scaler) = &self.scaler {
                        scaler.worked();
                    }
                    consecutive_idle_polls = 0;
                    consecutive_timeouts = 0;
                    refusals.accepted("Task");
                    self.last_poll_worked = true;

                    // Each task spends one of the credits the poll was made
                    // with; those left over go back when dropped.
                    let mut in_hand = in_hand.into_iter();
                    let mut tasks = tasks.into_iter();
                    let mut stopped = false;
                    while let Some(task) = tasks.next() {
                        tracing::info!(
                            task_queue = %LogText(&self.config.task_queue),
                            workflow_id = %LogText(&task.client_workflow_id),
                            run_id = %LogText(&task.execution.run_id),
                            task_id = %LogText(&task.task_id),
                            task_type = %LogText(&task.task_type),
                            "Received task execution task"
                        );
                        let token = task.task_token.clone();
                        if let (Some(credits), Some(credit)) =
                            (&self.credits, in_hand.next().flatten())
                        {
                            credits.spend(credit, token.clone(), task.start_to_close_timeout);
                        }
                        if let Err(mpsc::error::SendError(task)) = self.task_sender.send(task).await
                        {
                            if let Some(credits) = &self.credits {
                                drop(credits.give_back(&token));
                            }
                            // The engine has started these tasks for this
                            // worker; nothing gives them back, so each waits
                            // out its start-to-close timeout. Logged as errors
                            // so the loss is visible.
                            for task in std::iter::once(task).chain(tasks.by_ref()) {
                                tracing::error!(
                                    task_queue = %LogText(&self.config.task_queue),
                                    task_id = %LogText(&task.task_id),
                                    workflow_id = %LogText(&task.client_workflow_id),
                                    "Task driver stopped before this task could be handed to \
                                     it; it waits out its start-to-close timeout"
                                );
                            }
                            stopped = true;
                        }
                    }
                    if stopped {
                        break;
                    }
                }
                Ok(_) => {
                    drop(in_hand);
                    // No work available - server timed out after long-poll
                    tracing::trace!("No task work available (timeout)");

                    // The poll answered, even with no work: reset the timeout count.
                    consecutive_timeouts = 0;
                    refusals.accepted("Task");

                    // Count idle polls and enter cool-off after too many.
                    consecutive_idle_polls = consecutive_idle_polls.saturating_add(1);
                    self.last_poll_worked = false;
                    if let Some(scaler) = &self.scaler {
                        scaler.idle(self.index);
                    }
                    if consecutive_idle_polls >= MAX_CONSECUTIVE_IDLE {
                        let backoff = calc_backoff(consecutive_idle_polls);
                        // Jitter 0..250ms
                        let jitter = {
                            let now = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or(Duration::from_secs(0));
                            Duration::from_millis((now.as_nanos() % 250) as u64)
                        };
                        cooloff_until = Some(std::time::Instant::now() + backoff + jitter);
                        tracing::warn!(
                            idle_count = consecutive_idle_polls,
                            cooloff_ms = (backoff + jitter).as_millis(),
                            "Task poller entering cool-off due to idle polls"
                        );
                        continue;
                    }

                    // Sleep briefly so an idle loop does not spin the CPU.
                    self.pause(Duration::from_millis(500)).await;
                }
                Err(e) => {
                    drop(in_hand);
                    // Timeouts are normal during long polling; they are not warnings.
                    if e.is_normal_timeout() {
                        tracing::trace!(
                            task_queue = %LogText(&self.config.task_queue),
                            "Poll timeout (normal during long-polling)"
                        );

                        // A timeout is not an idle poll: reset the idle count.
                        consecutive_idle_polls = 0;

                        // Count normal timeouts and enter cool-off after too many.
                        consecutive_timeouts = consecutive_timeouts.saturating_add(1);
                        if let Some(scaler) = &self.scaler {
                            scaler.idle(self.index);
                        }
                        if consecutive_timeouts >= MAX_CONSECUTIVE_TIMEOUTS {
                            let backoff = calc_backoff(consecutive_timeouts);
                            // Jitter 0..250ms
                            let jitter = {
                                let now = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap_or(Duration::from_secs(0));
                                Duration::from_millis((now.as_nanos() % 250) as u64)
                            };
                            cooloff_until = Some(std::time::Instant::now() + backoff + jitter);
                            tracing::warn!(
                                timeout_count = consecutive_timeouts,
                                cooloff_ms = (backoff + jitter).as_millis(),
                                "Task poller entering cool-off due to timeouts"
                            );
                            continue;
                        }

                        // Sleep briefly so the loop does not spin the CPU.
                        self.pause(Duration::from_millis(500)).await;
                    } else if let Some(wait) = refusals.refused(&e, "Task") {
                        consecutive_idle_polls = 0;
                        consecutive_timeouts = 0;
                        self.pause(wait + poll_jitter()).await;
                    } else {
                        tracing::warn!(
                            error = %LogText(&e),
                            task_queue = %LogText(&self.config.task_queue),
                            "Task poller error"
                        );

                        // A real error resets both counts.
                        consecutive_idle_polls = 0;
                        consecutive_timeouts = 0;

                        // Sleep on error so the loop does not spin.
                        self.pause(Duration::from_secs(2)).await;
                    }
                }
            }
        }

        tracing::debug!("Task execution poller stopped");
        Ok(())
    }

    /// Waits until this poller may poll again, or is told to stop.
    async fn park(&mut self, scaler: &PollerScaler) {
        let driver_gone = self.task_sender.clone();
        let shutdown = &mut self.shutdown;
        let index = self.index;
        tokio::select! {
            _ = scaler.turn(index) => {}
            _ = driver_gone.closed() => {}
            _ = async {
                if shutdown.wait_for(|stop| *stop).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }

    /// Waits for a credit to poll with; `None` if told to stop meanwhile.
    async fn wait_for_credit(&mut self, credits: &Credits) -> Option<Credit> {
        let driver_gone = self.task_sender.clone();
        let shutdown = &mut self.shutdown;
        tokio::select! {
            credit = credits.acquire() => Some(credit),
            _ = driver_gone.closed() => None,
            _ = async {
                if shutdown.wait_for(|stop| *stop).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => None,
        }
    }

    /// Waits `duration` between polls, or less if the poller is told to stop
    /// meanwhile, so a shutdown is not held up by a backoff.
    async fn pause(&mut self, duration: Duration) {
        let driver_gone = self.task_sender.clone();
        let shutdown = &mut self.shutdown;
        tokio::select! {
            _ = tokio::time::sleep(duration) => {}
            _ = driver_gone.closed() => {}
            _ = async {
                // A dropped sender is not a request to stop: a poller built
                // outside a driver may have been handed one it does not keep.
                if shutdown.wait_for(|stop| *stop).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }

    /// One round of taking tasks from the worker session; see the workflow
    /// poller's.
    async fn take_pushed(
        &mut self,
        stream: &mut crate::worker::session::StreamSource<
            orcher_proto::orcher::v1::PollTaskExecutionResponse,
        >,
    ) -> Round<TaskExecutionTask> {
        let Some(credits) = self.credits.clone() else {
            return Round::Nothing;
        };
        let mut in_hand = Vec::new();
        if stream.stashed() == 0 {
            match self.wait_for_credit(&credits).await {
                Some(credit) => in_hand.push(credit),
                None => return Round::Nothing,
            }
        }
        let batch = stream_batch(&credits, self.last_poll_worked);
        while stream.stashed() + in_hand.len() < batch {
            match credits.try_acquire_extra() {
                Some(credit) => in_hand.push(credit),
                None => break,
            }
        }
        let wait = stream_wait(self.config.poll_timeout_seconds);
        let driver_gone = self.task_sender.clone();
        let pushed = tokio::select! {
            biased;
            pushed = stream.next(in_hand, wait, Default::default()) => pushed,
            _ = driver_gone.closed() => return Round::Stop,
        };
        let mut tasks = Vec::new();
        let mut used = Vec::new();
        for (task, credit) in pushed {
            if task.task_id.is_empty() {
                continue;
            }
            if let Some(task) = self.accept(task).await {
                tasks.push(task);
                used.push(credit);
            }
        }
        if tasks.is_empty() {
            Round::Nothing
        } else {
            Round::Items(tasks, used)
        }
    }

    /// Polls once for a task execution.
    /// Polls once for up to `max_items` tasks, asking for several only of an
    /// engine that hands them out.
    async fn poll_inner(&mut self, max_items: usize) -> Result<Vec<TaskExecutionTask>> {
        if max_items > 1 && self.batch_polls {
            let mut request = tonic::Request::new(PollTaskExecutionsRequest {
                poll: Some(self.poll_request_template.clone()),
                max_items: u32::try_from(max_items).unwrap_or(u32::MAX),
                ..Default::default()
            });
            request.set_timeout(Duration::from_secs(
                self.config.poll_timeout_seconds as u64 + 10,
            ));
            stamp_poll(&mut request, &self.config);
            // As for one task: a local timeout past the gRPC deadline keeps
            // the poller from hanging.
            let timeout_duration =
                Duration::from_secs(self.config.poll_timeout_seconds as u64 + 12);
            let answer =
                tokio::time::timeout(timeout_duration, self.client.poll_task_executions(request))
                    .await
                    .map_err(|_elapsed| Error::timeout("poll task executions - tokio timeout"))?;
            match answer {
                Ok(response) => {
                    let mut tasks = Vec::new();
                    for task in response.into_inner().tasks {
                        if task.task_id.is_empty() {
                            continue;
                        }
                        tasks.extend(self.accept(task).await);
                    }
                    // Started highest priority first, in the engine's order
                    // within one (sdk-core#40).
                    tasks.sort_by_key(|task| std::cmp::Reverse(task.priority));
                    return Ok(tasks);
                }
                Err(e) if e.code() == tonic::Code::Unimplemented => {
                    tracing::debug!(
                        task_queue = %LogText(&self.config.task_queue),
                        "The engine hands out one task per poll; polling for one at a time"
                    );
                    self.batch_polls = false;
                }
                Err(e) if e.code() == tonic::Code::DeadlineExceeded => {
                    return Err(Error::timeout("poll task executions"));
                }
                Err(e) => {
                    let e = crate::transport::clarify(e);
                    log_poll_error(&e, "Task");
                    return Err(Error::Status(crate::wire::status::status(e)));
                }
            }
        }
        Ok(self.poll_once_inner().await?.into_iter().collect())
    }

    async fn poll_once_inner(&mut self) -> Result<Option<TaskExecutionTask>> {
        // Clone the prebuilt request rather than building one for each poll.
        let request_body = self.poll_request_template.clone();

        // Give the call 10 seconds more than the long poll, so the client does
        // not time out before the server answers.
        let grpc_deadline = Duration::from_secs(self.config.poll_timeout_seconds as u64 + 10);
        let mut request = tonic::Request::new(request_body);
        request.set_timeout(grpc_deadline);

        // Organization header, if configured.
        if let Some(ref org_id) = self.config.organization_id {
            if let Ok(value) = org_id.parse() {
                request.metadata_mut().insert("x-organization-id", value);
            }
        }

        // How much this poller can receive, so the engine fails what will
        // not fit rather than handing it out to be refused here.
        crate::transport::limits::state_receive_limit(&mut request, self.config.max_message_bytes);

        let start = std::time::Instant::now();

        // The gRPC deadline alone does not guarantee the call returns, so a
        // local timeout two seconds past it keeps the poller from hanging.
        let timeout_duration = Duration::from_secs(self.config.poll_timeout_seconds as u64 + 12);

        let response =
            tokio::time::timeout(timeout_duration, self.client.poll_task_execution(request))
                .await
                .map_err(|_elapsed| {
                    tracing::warn!(
                        timeout_secs = timeout_duration.as_secs(),
                        "Task poll timeout elapsed"
                    );
                    Error::timeout("poll task execution - tokio timeout")
                })?
                .map_err(|e| {
                    if e.code() == tonic::Code::DeadlineExceeded {
                        // Expected during long polling.
                        tracing::trace!("Poll timeout (expected)");
                        return Error::timeout("poll task execution");
                    }
                    let e = crate::transport::clarify(e);
                    log_poll_error(&e, "Task");
                    Error::Status(crate::wire::status::status(e))
                })?;

        let elapsed = start.elapsed();
        let poll_response = response.into_inner();

        // Debug level: this fires on every poll.
        tracing::debug!(
            has_task = !poll_response.task_id.is_empty(),
            elapsed_ms = elapsed.as_millis(),
            "SDK received poll_task_execution response"
        );

        // An empty id means the poll brought no work.
        if poll_response.task_id.is_empty() {
            tracing::trace!("No task execution work available");
            return Ok(None);
        }

        tracing::info!(
            workflow_id = %LogText(&poll_response.workflow_id),
            execution_id = %LogText(&poll_response.execution_id),
            task_id = %LogText(&poll_response.task_id),
            task_type = %LogText(&poll_response.task_type),
            "Received task execution"
        );

        Ok(self.accept(poll_response).await)
    }

    /// The polled `task` as the driver runs it, its input opened. `None`
    /// when the input cannot be opened, after failing the attempt with the
    /// reason: a task has no call that hands it back, and left unanswered it
    /// would wait out its timeout with nothing said. The failure is one a
    /// retry policy may retry, since another worker may hold the key.
    async fn accept(
        &mut self,
        mut task: orcher_proto::orcher::v1::PollTaskExecutionResponse,
    ) -> Option<TaskExecutionTask> {
        let Err(error) = crate::wire::seal::open_task(self.config.payload_seal.as_ref(), &mut task)
        else {
            return Some(TaskExecutionTask::from(task));
        };
        tracing::error!(
            task_queue = %LogText(&self.config.task_queue),
            task_id = %LogText(&task.task_id),
            task_type = %LogText(&task.task_type),
            workflow_id = %LogText(&task.workflow_id),
            error = %LogText(&error),
            "Task input cannot be opened by this worker, so the task is not run; failing this \
             attempt. Give this worker the payload codec and key the input was written with"
        );
        let mut request = crate::transport::credentials::credentialed_request(
            orcher_proto::orcher::v1::FailTaskExecutionRequest {
                task_token: task.task_token,
                namespace: self.config.namespace.clone(),
                identity: self.config.identity.clone(),
                failure: Some(orcher_proto::orcher::v1::Failure {
                    message: format!("The task's input could not be opened: {error}"),
                    source: "TaskDriver".to_string(),
                    failure_type: crate::wire::seal::PAYLOAD_UNREADABLE.to_string(),
                    non_retryable: false,
                    ..Default::default()
                }),
                ..Default::default()
            },
            self.config.organization_id.as_deref(),
        );
        request.set_timeout(REFUSAL_TIMEOUT);
        match tokio::time::timeout(REFUSAL_TIMEOUT, self.client.fail_task_execution(request)).await
        {
            Ok(Ok(_)) => {}
            Ok(Err(status)) => tracing::warn!(
                task_id = %LogText(&task.task_id),
                workflow_id = %LogText(&task.workflow_id),
                code = ?status.code(),
                error = %LogText(&status.message()),
                "Could not fail the task whose input cannot be opened; it waits out its \
                 start-to-close timeout"
            ),
            Err(_) => tracing::warn!(
                task_id = %LogText(&task.task_id),
                workflow_id = %LogText(&task.workflow_id),
                "The engine did not answer in time when failing the task whose input cannot \
                 be opened; it waits out its start-to-close timeout"
            ),
        }
        None
    }
}

/// The headers every poll carries: the organization, the API key, and how
/// much the poller can receive.
fn stamp_poll<T>(request: &mut tonic::Request<T>, config: &PollerConfig) {
    if let Some(ref org_id) = config.organization_id {
        if let Ok(value) = org_id.parse() {
            request.metadata_mut().insert("x-organization-id", value);
        }
    }
    crate::transport::limits::state_receive_limit(request, config.max_message_bytes);
}

// ============================================================================
// Actor Operation Poller
// ============================================================================

/// Configuration for an actor operation poller.
#[derive(Clone)]
#[non_exhaustive]
pub struct ActorPollerConfig {
    /// ID of this actor worker.
    pub service_id: String,

    /// How long the server may hold a poll open, in milliseconds.
    pub poll_timeout_ms: u64,

    /// Maximum operations the server returns per poll.
    pub max_operations: u32,

    /// Identity this poller reports to the server.
    pub identity: String,

    /// Organization ID, for a multi-tenant server.
    pub organization_id: Option<String>,

    /// API key for server authentication.
    pub api_key: Option<crate::Credentials>,

    /// TLS for the poller's own connection; see `PollerConfig::tls_config`.
    pub tls_config: Option<crate::transport::TlsConfig>,

    /// How long a connect may take.
    pub connect_timeout: std::time::Duration,

    /// The largest message the poller receives; see
    /// `PollerConfig::max_message_bytes`.
    pub max_message_bytes: usize,

    /// Opens every payload the poller receives; see
    /// [`ConnectOptions::payload_seal`](crate::ConnectOptions::payload_seal).
    /// `None` (the default) hands payloads on as they arrive.
    pub payload_seal: Option<crate::payload::PayloadSeal>,
    /// Where this poller's calls are recorded: the worker's wire
    /// measurements, shared with its other connections.
    pub wire: Arc<crate::observability::WireMetrics>,
}

// Written by hand so the secret is never printed; destructured so that a new
// field must be added here to compile.
impl std::fmt::Debug for ActorPollerConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            service_id,
            poll_timeout_ms,
            max_operations,
            identity,
            organization_id,
            api_key,
            tls_config,
            connect_timeout,
            max_message_bytes,
            payload_seal,
            wire: _,
        } = self;
        f.debug_struct("ActorPollerConfig")
            .field("service_id", service_id)
            .field("poll_timeout_ms", poll_timeout_ms)
            .field("max_operations", max_operations)
            .field("identity", identity)
            .field("organization_id", organization_id)
            .field("api_key", &crate::transport::credentials::redacted(api_key))
            .field("tls_config", tls_config)
            .field("connect_timeout", connect_timeout)
            .field("max_message_bytes", max_message_bytes)
            .field("payload_seal", payload_seal)
            .finish()
    }
}

impl Default for ActorPollerConfig {
    fn default() -> Self {
        Self {
            service_id: "default".to_string(),
            poll_timeout_ms: 30_000,
            max_operations: 100,
            identity: format!("actor-poller-{}", uuid::Uuid::new_v4()),
            organization_id: None,
            api_key: None,
            tls_config: None,
            connect_timeout: crate::client::connection::DEFAULT_CONNECT_TIMEOUT,
            max_message_bytes: crate::transport::limits::default_max_message_bytes(),
            payload_seal: None,
            wire: crate::observability::WireMetrics::new(),
        }
    }
}

/// Poller for actor operations.
///
/// Long-polls the server for actor operations through `ActorService`.
/// Unlike the workflow and task pollers, which get one item per poll, it
/// gets a batch (`repeated ActorOperation`).
pub struct ActorOperationPoller {
    /// Poller configuration.
    config: Arc<ActorPollerConfig>,

    /// gRPC client for `ActorService`.
    client: ActorServiceClient<crate::transport::instrument::WireChannel>,

    /// Shutdown signal.
    shutdown: tokio::sync::watch::Receiver<bool>,

    /// Channel the polled operations are sent to.
    operation_sender: mpsc::Sender<ActorOperation>,

    /// Poll request built once and cloned for each poll.
    poll_request_template: PollActorOperationRequest,

    /// Shared with the driver's other pollers: whether this one may poll now.
    scaler: Option<Arc<PollerScaler>>,

    /// This poller's number among its driver's pollers, from 0.
    index: usize,

    /// Shared with the driver: a credit is taken before each poll and spent
    /// on each operation it brings.
    credits: Option<Arc<Credits>>,

    /// Whether the last poll brought work; see [`batch_size`].
    last_poll_worked: bool,

    /// Server address, used to reconnect after a cool-off.
    server_url: String,

    /// Consecutive polls that returned no operations.
    consecutive_idle_polls: u32,

    /// Consecutive polls that ended in a normal long-poll timeout.
    consecutive_timeouts: u32,

    /// End of the current cool-off, if any.
    cooloff_until: Option<std::time::Instant>,

    /// The registration each poll is made under, shared with the driver.
    registration: Option<crate::worker::drivers::actor::RegistrationHandle>,

    /// The worker session, on the stream transport.
    session: Option<Arc<crate::worker::session::Session>>,

    /// What the session pushes, for the first poller.
    stream: Option<crate::worker::session::StreamSource<ActorOperation>>,
}

impl ActorOperationPoller {
    /// Connects to the server and creates an actor operation poller.
    ///
    /// # Errors
    ///
    /// Returns an error if the address or TLS settings are invalid, or the
    /// connection fails.
    pub async fn new(
        config: ActorPollerConfig,
        server_url: impl Into<String>,
        shutdown: tokio::sync::watch::Sender<bool>,
        operation_sender: mpsc::Sender<ActorOperation>,
    ) -> Result<Self> {
        let address = server_url.into();
        tracing::debug!(
            server_url = %LogText(&address),
            service_id = %LogText(&config.service_id),
            "ActorPoller: Connecting to ORCHER server..."
        );

        crate::transport::plaintext::check_credential_transport(
            &address,
            config.api_key.is_some(),
        )?;
        // Through the same builder as the driver's channel manager, so this
        // connection carries the same TLS setting as the one that was just
        // reported connected.
        let channel = crate::transport::channel::connect_channel(
            &address,
            config.tls_config.as_ref(),
            config.connect_timeout,
            &config.wire,
            config.api_key.as_ref(),
        )
        .await?;

        tracing::debug!(
            server_url = %LogText(&address),
            "ActorPoller: Successfully connected to ORCHER server"
        );

        let shutdown_rx = shutdown.subscribe();

        let poll_request_template = PollActorOperationRequest {
            service_id: config.service_id.clone(),
            max_operations: config.max_operations,
            timeout_ms: config.poll_timeout_ms,
            ..Default::default()
        };

        Ok(Self {
            client: crate::transport::limits::sized!(
                ActorServiceClient::new(channel),
                config.max_message_bytes
            ),
            config: Arc::new(config),
            shutdown: shutdown_rx,
            operation_sender,
            poll_request_template,
            scaler: None,
            index: 0,
            credits: None,
            last_poll_worked: false,
            server_url: address,
            consecutive_idle_polls: 0,
            consecutive_timeouts: 0,
            cooloff_until: None,
            registration: None,
            session: None,
            stream: None,
        })
    }

    /// Take operations from the worker `session` while it serves; see the
    /// workflow poller's.
    pub(crate) fn with_session(mut self, session: Arc<crate::worker::session::Session>) -> Self {
        if self.index == 0 && self.credits.is_some() {
            self.stream = session.actor_operations(self.shutdown.clone());
        }
        self.session = Some(session);
        self
    }

    /// One round of taking operations from the worker session; see the
    /// workflow poller's.
    async fn take_pushed(
        &mut self,
        stream: &mut crate::worker::session::StreamSource<ActorOperation>,
    ) -> Round<ActorOperation> {
        let Some(credits) = self.credits.clone() else {
            return Round::Nothing;
        };
        let mut in_hand = Vec::new();
        if stream.stashed() == 0 {
            match self.wait_for_credit(&credits).await {
                Some(credit) => in_hand.push(credit),
                None => return Round::Nothing,
            }
        }
        let batch = stream_batch(&credits, self.last_poll_worked);
        while stream.stashed() + in_hand.len() < batch {
            match credits.try_acquire_extra() {
                Some(credit) => in_hand.push(credit),
                None => break,
            }
        }
        let wait = Duration::from_millis(self.config.poll_timeout_ms.max(1_000));
        let driver_gone = self.operation_sender.clone();
        let pushed = tokio::select! {
            biased;
            pushed = stream.next(in_hand, wait, Default::default()) => pushed,
            _ = driver_gone.closed() => return Round::Stop,
        };
        let mut operations = Vec::new();
        let mut used = Vec::new();
        for (operation, credit) in pushed {
            if let Some(operation) = self.accept(operation).await {
                operations.push(operation);
                used.push(credit);
            }
        }
        if operations.is_empty() {
            Round::Nothing
        } else {
            Round::Items(operations, used)
        }
    }

    /// Poll for the operations of namespace `namespace` only.
    pub(crate) fn with_namespace(mut self, namespace: impl Into<String>) -> Self {
        self.poll_request_template.namespace = namespace.into();
        self
    }

    /// Make each poll under the registration `registration` names when it is
    /// sent: the actor service ends a poll made under one that has ended.
    pub(crate) fn with_registration(
        mut self,
        registration: crate::worker::drivers::actor::RegistrationHandle,
    ) -> Self {
        self.registration = Some(registration);
        self
    }

    /// Polls for actor operations until shutdown.
    ///
    /// Uses the same cool-off scheme as [`WorkflowExecutionPoller`]. Returns
    /// once shutdown is requested or the operation channel closes. Errors from
    /// the server are retried with backoff and never end the loop.
    ///
    /// # Errors
    ///
    /// Returns an error if reconnecting after a cool-off fails.
    /// Waits until this poller may poll again, or is told to stop.
    async fn park(&mut self, scaler: &PollerScaler) {
        let shutdown = &mut self.shutdown;
        let index = self.index;
        tokio::select! {
            _ = scaler.turn(index) => {}
            _ = async {
                if shutdown.wait_for(|stop| *stop).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }

    /// Share a scaler with the driver's other pollers; this poller is number
    /// `index` among them. Without one it always polls.
    pub fn with_scaler(mut self, scaler: Arc<PollerScaler>, index: usize) -> Self {
        self.scaler = Some(scaler);
        self.index = index;
        self
    }

    /// Poll only with credits from the driver's, one spent on each operation
    /// the poll brings. Without credits it asks for `max_operations` a poll.
    pub(crate) fn with_credits(mut self, credits: Arc<Credits>) -> Self {
        self.credits = Some(credits);
        self
    }

    /// Waits for a credit to poll with; `None` if told to stop meanwhile.
    async fn wait_for_credit(&mut self, credits: &Credits) -> Option<Credit> {
        let driver_gone = self.operation_sender.clone();
        let shutdown = &mut self.shutdown;
        tokio::select! {
            credit = credits.acquire() => Some(credit),
            _ = driver_gone.closed() => None,
            _ = async {
                if shutdown.wait_for(|stop| *stop).await.is_err() {
                    std::future::pending::<()>().await;
                }
            } => None,
        }
    }

    pub async fn poll_loop(&mut self) -> Result<()> {
        tracing::debug!(
            service_id = %LogText(&self.config.service_id),
            "Starting actor operation poller"
        );

        const MAX_CONSECUTIVE_IDLE: u32 = 100;
        const MAX_CONSECUTIVE_TIMEOUTS: u32 = 20;
        const INITIAL_COOLOFF_MS: u64 = 500;
        const MAX_COOLOFF_MS: u64 = 5_000;

        fn calc_backoff(attempts: u32) -> Duration {
            let base = INITIAL_COOLOFF_MS;
            let max = MAX_COOLOFF_MS;
            let shift = attempts.saturating_sub(1).min(3);
            let ms = base.saturating_mul(1u64 << shift);
            Duration::from_millis(std::cmp::min(ms, max))
        }

        // Errors the status table does not know: counted so the retry backs
        // off, reset by the next successful poll.
        let mut consecutive_errors: u32 = 0;
        let mut refusals = CredentialRefusals::default();

        loop {
            if *self.shutdown.borrow() {
                tracing::debug!("Actor operation poller shutting down");
                break;
            }

            // In cool-off: sleep until it ends, then reconnect.
            if let Some(until) = self.cooloff_until {
                let now = std::time::Instant::now();
                if now < until {
                    let sleep_for = until.saturating_duration_since(now);
                    tracing::warn!(sleep_ms = sleep_for.as_millis(), "Actor poller in cool-off");
                    tokio::time::sleep(sleep_for).await;
                }

                // Recreate channel/client after cool-off
                let channel = crate::transport::channel::connect_channel(
                    &self.server_url,
                    self.config.tls_config.as_ref(),
                    self.config.connect_timeout,
                    &self.config.wire,
                    self.config.api_key.as_ref(),
                )
                .await
                .map_err(|e| {
                    Error::connection(format!("Failed to reconnect to {}: {}", self.server_url, e))
                })?;
                self.client = crate::transport::limits::sized!(
                    ActorServiceClient::new(channel),
                    self.config.max_message_bytes
                );
                self.cooloff_until = None;
                self.consecutive_idle_polls = 0;
                self.consecutive_timeouts = 0;
            }

            // On the worker stream, the first poller takes what the session
            // pushes and the others wait, until the worker polls instead.
            let on_stream = match self.session.clone() {
                Some(session) if session.has_fallen_back() => {
                    // Polling until the stream opens again: the credits
                    // held for it are this poller's to poll with.
                    if let Some(stream) = self.stream.as_mut() {
                        stream.release();
                    }
                    false
                }
                Some(_) if self.stream.is_some() => true,
                _ => false,
            };
            if let Some(session) = self.session.clone() {
                if !session.has_fallen_back() && self.stream.is_none() {
                    let driver_gone = self.operation_sender.clone();
                    let shutdown = &mut self.shutdown;
                    tokio::select! {
                        _ = session.fell_back() => {}
                        _ = driver_gone.closed() => {}
                        _ = async {
                            if shutdown.wait_for(|stop| *stop).await.is_err() {
                                std::future::pending::<()>().await;
                            }
                        } => {}
                    }
                    continue;
                }
            }

            // While the driver's polls bring no work for this poller to
            // share, it waits; a poll that brings work lets it in again.
            if let Some(scaler) = self.scaler.clone() {
                if !scaler.may_poll(self.index) {
                    self.park(&scaler).await;
                    continue;
                }
            }

            let (result, in_hand) =
                if let Some(mut stream) = on_stream.then(|| self.stream.take()).flatten() {
                    let round = self.take_pushed(&mut stream).await;
                    self.stream = Some(stream);
                    match round {
                        Round::Items(operations, credits) => (Ok(operations), credits),
                        Round::Nothing => continue,
                        Round::Stop => break,
                    }
                } else {
                    // Only with room for what the poll brings: with every credit
                    // spent on operations not yet reported, it waits, and it asks
                    // for as many operations as it has credits.
                    let mut in_hand: Vec<Credit> = Vec::new();
                    if let Some(credits) = self.credits.clone() {
                        match self.wait_for_credit(&credits).await {
                            Some(credit) => in_hand.push(credit),
                            // Told to stop: the check above ends the loop.
                            None => continue,
                        }
                        let batch = batch_size(true, &credits, self.last_poll_worked)
                            .min(self.config.max_operations.max(1) as usize);
                        while in_hand.len() < batch {
                            match credits.try_acquire_extra() {
                                Some(credit) => in_hand.push(credit),
                                None => break,
                            }
                        }
                    }
                    let max_operations = match self.credits {
                        Some(_) => in_hand.len() as u32,
                        None => self.config.max_operations,
                    };

                    let result = self.poll_once_inner(max_operations).await;
                    (result, in_hand.into_iter().map(Some).collect::<Vec<_>>())
                };

            match result {
                Ok(operations) if !operations.is_empty() => {
                    if let Some(scaler) = &self.scaler {
                        scaler.worked();
                    }
                    self.consecutive_idle_polls = 0;
                    self.consecutive_timeouts = 0;
                    consecutive_errors = 0;
                    refusals.accepted("Actor");
                    self.last_poll_worked = true;

                    tracing::debug!(count = operations.len(), "Received actor operations");

                    // Each operation spends one of the credits the poll was
                    // made with; those left over go back when dropped.
                    let mut in_hand = in_hand.into_iter();
                    for operation in operations {
                        let token = operation.operation_id.clone().into_bytes();
                        if let (Some(credits), Some(Some(credit))) = (&self.credits, in_hand.next())
                        {
                            credits.spend(credit, token.clone(), Some(ACTOR_OPERATION_CLAIM));
                        }
                        if let Err(e) = self.operation_sender.send(operation).await {
                            if let Some(credits) = &self.credits {
                                drop(credits.give_back(&token));
                            }
                            tracing::error!("Failed to send actor operation: {}", e);
                            return Ok(());
                        }
                    }
                }
                Ok(_) => {
                    drop(in_hand);
                    self.last_poll_worked = false;
                    // No work, but an answer: the path to the server works.
                    consecutive_errors = 0;
                    refusals.accepted("Actor");
                    self.consecutive_idle_polls = self.consecutive_idle_polls.saturating_add(1);
                    if let Some(scaler) = &self.scaler {
                        scaler.idle(self.index);
                    }

                    if self.consecutive_idle_polls >= MAX_CONSECUTIVE_IDLE {
                        let backoff = calc_backoff(self.consecutive_idle_polls);
                        let jitter = {
                            let now = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or(Duration::from_secs(0));
                            Duration::from_millis((now.as_nanos() % 250) as u64)
                        };
                        self.cooloff_until = Some(std::time::Instant::now() + backoff + jitter);
                        tracing::warn!(
                            idle_count = self.consecutive_idle_polls,
                            cooloff_ms = (backoff + jitter).as_millis(),
                            "Actor poller entering cool-off due to idle polls"
                        );
                        continue;
                    }

                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Err(e) => {
                    drop(in_hand);
                    self.last_poll_worked = false;
                    if e.is_normal_timeout() {
                        self.consecutive_timeouts = self.consecutive_timeouts.saturating_add(1);
                        if let Some(scaler) = &self.scaler {
                            scaler.idle(self.index);
                        }

                        if self.consecutive_timeouts >= MAX_CONSECUTIVE_TIMEOUTS {
                            let backoff = calc_backoff(self.consecutive_timeouts);
                            let jitter = {
                                let now = std::time::SystemTime::now()
                                    .duration_since(std::time::UNIX_EPOCH)
                                    .unwrap_or(Duration::from_secs(0));
                                Duration::from_millis((now.as_nanos() % 250) as u64)
                            };
                            self.cooloff_until = Some(std::time::Instant::now() + backoff + jitter);
                            tracing::warn!(
                                timeout_count = self.consecutive_timeouts,
                                cooloff_ms = (backoff + jitter).as_millis(),
                                "Actor poller entering cool-off due to timeouts"
                            );
                            continue;
                        }

                        tokio::time::sleep(Duration::from_millis(500)).await;
                    } else if let Some(wait) = refusals.refused(&e, "Actor") {
                        tokio::time::sleep(wait + poll_jitter()).await;
                    } else if e.is_retryable() {
                        tracing::warn!(
                            error = %LogText(&e),
                            "Actor poll failed (retryable), backing off 2s"
                        );
                        let jitter_ms = (std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap()
                            .as_millis()
                            % 1000) as u64;
                        tokio::time::sleep(
                            Duration::from_secs(2) + Duration::from_millis(jitter_ms),
                        )
                        .await;
                    } else {
                        // Same rule as the workflow poller: an error is never a
                        // reason to stop polling for the rest of the process.
                        consecutive_errors = consecutive_errors.saturating_add(1);
                        let backoff = unexpected_poll_error_backoff(consecutive_errors);
                        tracing::error!(
                            error = %LogText(&e),
                            consecutive_errors,
                            retry_in_ms = backoff.as_millis(),
                            "Actor poll failed with an unexpected error, retrying"
                        );
                        tokio::time::sleep(backoff).await;
                    }
                }
            }
        }

        tracing::debug!("Actor operation poller stopped");
        Ok(())
    }

    /// Polls once for a batch of actor operations.
    async fn poll_once_inner(&mut self, max_operations: u32) -> Result<Vec<ActorOperation>> {
        tokio::time::sleep(Duration::from_millis(10)).await;

        let mut request_body = self.poll_request_template.clone();
        request_body.max_operations = max_operations.max(1);
        if let Some(registration) = &self.registration {
            request_body.registration_id = registration.get().unwrap_or_default();
        }

        let grpc_deadline = Duration::from_millis(self.config.poll_timeout_ms + 10_000);
        let mut request = tonic::Request::new(request_body);
        request.set_timeout(grpc_deadline);

        if let Some(ref org_id) = self.config.organization_id {
            if let Ok(value) = org_id.parse() {
                request.metadata_mut().insert("x-organization-id", value);
            }
        }

        let timeout_duration = Duration::from_millis(self.config.poll_timeout_ms + 12_000);

        let response =
            tokio::time::timeout(timeout_duration, self.client.poll_actor_operation(request))
                .await
                .map_err(|_elapsed| Error::timeout("poll actor operation - tokio timeout"))?
                .map_err(|e| {
                    if e.code() == tonic::Code::DeadlineExceeded {
                        return Error::timeout("poll actor operation");
                    }
                    crate::wire::status::error(e)
                })?;

        let poll_response = response.into_inner();

        if poll_response.operations.is_empty() {
            return Ok(vec![]);
        }

        tracing::debug!(
            count = poll_response.operations.len(),
            "Polled actor operations"
        );

        let mut operations = Vec::with_capacity(poll_response.operations.len());
        for operation in poll_response.operations {
            operations.extend(self.accept(operation).await);
        }
        Ok(operations)
    }

    /// The polled `operation` with its payload opened. `None` when the
    /// payload cannot be opened, after answering the operation with the
    /// reason, so its caller is told rather than left to time out.
    async fn accept(&mut self, mut operation: ActorOperation) -> Option<ActorOperation> {
        let Err(error) = crate::wire::seal::open_actor_operation(
            self.config.payload_seal.as_ref(),
            &mut operation,
        ) else {
            return Some(operation);
        };
        tracing::error!(
            operation_id = %LogText(&operation.operation_id),
            execution_id = %LogText(&operation.execution_id),
            actor_name = %LogText(&operation.actor_name),
            operation = %LogText(&operation.operation),
            error = %LogText(&error),
            "Actor operation payload cannot be opened by this worker, so the operation is not \
             run; answering it with the error. Give this worker the payload codec and key the \
             payload was written with"
        );
        let mut request = crate::transport::credentials::credentialed_request(
            orcher_proto::orcher::v1::CompleteActorOperationRequest {
                service_id: self.config.service_id.clone(),
                operation_id: operation.operation_id.clone(),
                execution_id: operation.execution_id.clone(),
                status: orcher_proto::orcher::v1::ExecutionStatus::Error as i32,
                error_message: format!("The operation's payload could not be opened: {error}"),
                error_code: crate::wire::seal::PAYLOAD_UNREADABLE.to_string(),
                ..Default::default()
            },
            self.config.organization_id.as_deref(),
        );
        request.set_timeout(REFUSAL_TIMEOUT);
        match tokio::time::timeout(
            REFUSAL_TIMEOUT,
            self.client.complete_actor_operation(request),
        )
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(status)) => tracing::warn!(
                operation_id = %LogText(&operation.operation_id),
                execution_id = %LogText(&operation.execution_id),
                code = ?status.code(),
                error = %LogText(&status.message()),
                "Could not answer the actor operation whose payload cannot be opened; it is \
                 left to the engine's own timeout"
            ),
            Err(_) => tracing::warn!(
                operation_id = %LogText(&operation.operation_id),
                execution_id = %LogText(&operation.execution_id),
                "The engine did not answer in time when answering the actor operation whose \
                 payload cannot be opened; it is left to the engine's own timeout"
            ),
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A refused credential waits from two seconds, doubling to a minute,
    /// and starts again from two once a poll is answered; other errors are
    /// not its to handle.
    #[test]
    fn refused_credentials_back_off_and_start_again_once_accepted() {
        let mut refusals = CredentialRefusals::default();
        let refused = Error::Status(crate::wire::status::status(tonic::Status::unauthenticated(
            "ExpiredSignature",
        )));
        let waits: Vec<u64> = (0..8)
            .map(|_| refusals.refused(&refused, "Task").unwrap().as_secs())
            .collect();
        assert_eq!(waits, [2, 4, 8, 16, 32, 60, 60, 60]);
        refusals.accepted("Task");
        assert_eq!(
            refusals.refused(&refused, "Task"),
            Some(Duration::from_secs(2))
        );

        let denied = Error::Status(crate::wire::status::status(
            tonic::Status::permission_denied("no"),
        ));
        assert!(refusals.refused(&denied, "Task").is_some());
        let down = Error::Status(crate::wire::status::status(tonic::Status::unavailable(
            "down",
        )));
        assert_eq!(refusals.refused(&down, "Task"), None);
        assert_eq!(refusals.refused(&Error::timeout("poll"), "Task"), None);
    }

    /// The retry delay after an unclassified error doubles from two seconds
    /// and settles at thirty, and keeps returning a delay however high the
    /// count goes: a poller backs off, it never stops.
    #[test]
    fn unexpected_error_backoff_doubles_then_settles() {
        let secs = |n: u32| unexpected_poll_error_backoff(n).as_secs();
        assert_eq!(secs(1), 2);
        assert_eq!(secs(2), 4);
        assert_eq!(secs(3), 8);
        assert_eq!(secs(4), 16);
        assert_eq!(secs(5), 30);
        assert_eq!(secs(6), 30);
        assert_eq!(secs(u32::MAX), 30);
    }

    /// A protocol error with nothing saying where it came from. A proxy's
    /// page carries its content type and is restated as the engine being
    /// unavailable (`transport::non_grpc`); without one, the status table does
    /// not retry it, so the poller must survive it on the unexpected-error
    /// path.
    #[test]
    fn a_protocol_error_from_a_proxy_is_not_retryable_by_the_status_table() {
        let status = tonic::Status::internal(
            "protocol error: received message with invalid compression flag: 60",
        );
        let error = crate::wire::status::error(status);
        assert!(
            !error.is_retryable(),
            "if this becomes retryable the poller takes the quick-retry path, which is fine; \
             the point is that neither path may stop the poller"
        );
    }

    /// A poller used without a driver renews no claims, so its polls never
    /// ask for the short claim term a renewing worker gets.
    #[tokio::test]
    async fn a_poller_without_renewals_does_not_say_it_renews_claims() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (shutdown, _) = tokio::sync::watch::channel(false);
        let (task_sender, _tasks) = mpsc::channel(1);
        let poller = WorkflowExecutionPoller::new(
            PollerConfig::default(),
            format!("http://{addr}"),
            shutdown,
            task_sender,
        )
        .await
        .expect("a poller");
        assert!(!poller.poll_request().renews_claims);
    }

    #[test]
    fn test_poller_config_default() {
        let config = PollerConfig::default();
        assert_eq!(config.namespace, "default");
        assert_eq!(config.task_queue, "default");
        assert_eq!(config.poll_timeout_seconds, 35);
        assert!(config.identity.starts_with("rust-sdk-"));
    }

    #[test]
    fn test_poller_config_customization() {
        let config = PollerConfig {
            namespace: "custom-ns".to_string(),
            task_queue: "custom-queue".to_string(),
            poll_timeout_seconds: 30,
            max_concurrent_polls: 10,
            identity: "test-identity".to_string(),
            organization_id: Some("org-123".to_string()),
            version_id: None,
            supported_step_ids: vec![],
            verify_activations: false,
            candidate_activations: true,
            api_key: None,
            tls_config: None,
            connect_timeout: crate::client::connection::DEFAULT_CONNECT_TIMEOUT,
            auto_heartbeat: false,
            max_message_bytes: 1024,
            history_cache_bytes: 0,
            payload_seal: None,
            wire: crate::observability::WireMetrics::new(),
        };

        assert_eq!(config.namespace, "custom-ns");
        assert_eq!(config.task_queue, "custom-queue");
        assert_eq!(config.poll_timeout_seconds, 30);
        assert_eq!(config.max_concurrent_polls, 10);
        assert_eq!(config.organization_id, Some("org-123".to_string()));
    }

    /// A workflow poller asks for candidate activations only when it names
    /// a release: runs move to a release, never to a worker that names none.
    #[tokio::test]
    async fn candidate_activations_are_asked_for_with_a_release() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    if let Ok(mut connection) = h2::server::handshake(socket).await {
                        while connection.accept().await.is_some() {}
                    }
                });
            }
        });
        let asks = |version_id: Option<&str>, candidate_activations: bool| {
            let config = PollerConfig {
                version_id: version_id.map(str::to_string),
                candidate_activations,
                ..PollerConfig::default()
            };
            async move {
                let (shutdown, _) = tokio::sync::watch::channel(false);
                let (sender, _receiver) = mpsc::channel(1);
                WorkflowExecutionPoller::new(config, format!("http://{addr}"), shutdown, sender)
                    .await
                    .unwrap()
                    .poll_request_template
                    .candidate_activations
            }
        };
        assert!(asks(Some("v2"), true).await);
        assert!(!asks(Some("v2"), false).await);
        assert!(!asks(None, true).await);
        assert!(!asks(Some(""), true).await);
        assert!(
            PollerConfig::default().candidate_activations,
            "on by default"
        );
    }

    #[test]
    fn test_poller_config_default_organization() {
        let config = PollerConfig::default();
        assert!(config.organization_id.is_none());
    }
}
