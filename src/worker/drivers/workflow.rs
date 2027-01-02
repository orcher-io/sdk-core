//! The workflow driver: polls for workflow activations, checks them against
//! replay, hands them to the language SDK and reports the commands it returns.

use crate::worker::metrics::WorkerMetrics as SharedWorkerMetrics;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

use crate::error::{Error, Result};
use crate::protocol::{validate_execution_result, ExecutionErrorType, ExecutionResult};
use crate::state::replayer::{JournalSteps, ReplayConfig, Replayer, NON_DETERMINISM_FAILURE_TYPE};
use crate::transport::channel::ChannelManager;
use crate::types::WorkflowExecution;
use crate::worker::claim_renewal::ClaimRenewals;
use crate::worker::governor::{Credits, InFlight, SlotBudget, SlotPermit};
use crate::worker::lifecycle::{Leftover, Refused};
use crate::worker::poll::completion::{
    activation_token, Caller, Completer, CompletionRetryConfig, EagerTasks, Report,
};
use crate::worker::poll::polling::{PollerConfig, WorkflowExecutionPoller, WorkflowExecutionTask};
use orcher_proto::orcher::v1::{
    replay_verdict, ReplayClean, ReplayDiverged, ReplayFailed, ReplayVerdict,
};

use super::task::EagerTaskInjector;
use super::{announce_shutdown, ShutdownHandle};
use crate::log_text::LogText;

/// Configuration for the workflow driver.
#[derive(Clone)]
#[non_exhaustive]
pub struct WorkflowDriverConfig {
    /// Server address.
    pub server_url: String,

    /// Namespace.
    pub namespace: String,

    /// Task queue to poll.
    pub task_queue: String,

    /// Maximum number of concurrent workflow executions.
    pub max_concurrent_executions: usize,

    /// Identity of this driver.
    pub identity: String,

    /// Poll timeout.
    pub poll_timeout: Duration,

    /// Whether to enable strict determinism checking.
    pub strict_determinism: bool,

    /// Number of concurrent pollers.
    pub poller_count: usize,

    /// Organization ID for multi-tenancy (optional).
    ///
    /// When set, the driver sends it to the server in the `x-organization-id`
    /// header, which enables organization-level quotas and billing attribution.
    pub organization_id: Option<String>,

    /// API key for server authentication (optional).
    ///
    /// When set, all gRPC requests include an `authorization: Bearer <key>` header.
    pub api_key: Option<crate::Credentials>,

    /// TLS configuration for secure connections (optional).
    pub tls_config: Option<crate::transport::TlsConfig>,

    /// How long a connect may take.
    pub connect_timeout: std::time::Duration,

    /// The code release this worker is running (optional).
    ///
    /// Sent on every poll. The server records it on a workflow execution the
    /// first time this worker claims it, so the execution keeps running against
    /// the code it started on. The value is opaque (a git SHA, an image digest,
    /// a release tag); the server never parses or orders it.
    ///
    /// Defaults from `ORCHER_VERSION_ID`, since the value normally comes from
    /// the build rather than being written by hand. Unset declares nothing.
    pub version_id: Option<String>,

    /// The largest gRPC message the driver sends or receives, and tells the
    /// engine it can receive. [`crate::transport::limits::default_max_message_bytes`]
    /// unless set: `ORCHER_MAX_MESSAGE_BYTES`, or 32 MiB, the engine's
    /// default. A result too large to send fails its task or workflow, saying
    /// so, rather than being sent and refused.
    pub max_message_bytes: usize,

    /// How long an activation found non-deterministic is held before it is
    /// handed back to the engine to be tried again. Each further violation
    /// of the same run doubles it, up to
    /// [`non_determinism_retry_max`](Self::non_determinism_retry_max).
    /// Default: two seconds.
    ///
    /// Such an activation is not applied and the run is not failed: it stays
    /// open, its journal unchanged, until code that replays the journal
    /// picks it up. A worker shutting down hands back what it holds at once.
    ///
    /// An activation the language SDK could not process (a protocol error)
    /// is held the same way, so that an SDK's mistake does not hand the same
    /// run back and forth without a pause.
    pub non_determinism_retry: Duration,

    /// The longest an activation found non-deterministic is held before it
    /// is tried again; see
    /// [`non_determinism_retry`](Self::non_determinism_retry). Default: one
    /// minute.
    pub non_determinism_retry_max: Duration,

    /// The worker protocol version reported on every workflow completion and
    /// failure; see [`crate::worker_protocol`]. Default:
    /// [`crate::WORKER_PROTOCOL_VERSION`].
    ///
    /// The engine reads it on the activation it answers, so it must match
    /// what the language SDK really does with every activation it is given.
    pub protocol_version: u32,
    /// Every step-id scheme the language SDK can replay, reported on every
    /// poll; see [`HostConfig::supported_step_ids`](crate::HostConfig::supported_step_ids).
    /// Empty (the default) reports none.
    pub supported_step_ids: Vec<crate::types::StepIdScheme>,
    /// The language SDK runs verify activations, so the driver asks for them
    /// on its polls when it declares a [`version_id`](Self::version_id); see
    /// [`HostConfig::verify_activations`](crate::HostConfig::verify_activations).
    /// Default: `false`.
    pub verify_activations: bool,
    /// The driver asks for candidate activations on its polls when it
    /// declares a [`version_id`](Self::version_id); see
    /// [`HostConfig::candidate_activations`](crate::HostConfig::candidate_activations).
    /// Default: `true`.
    pub candidate_activations: bool,
    /// How much of the journals of the runs it activates this worker process
    /// keeps between activations, in encoded bytes, so the engine can send
    /// only a run's new entries; the least recently used run is dropped
    /// first. Default: 64 MiB. 0 keeps nothing, and every activation carries
    /// the run's whole journal. The process keeps one store, sized by the
    /// first workflow driver to start.
    pub history_cache_bytes: usize,
    /// Seals every payload the driver sends to the engine and opens every
    /// payload it receives; see
    /// [`ConnectOptions::payload_seal`](crate::ConnectOptions::payload_seal).
    /// `None` (the default) sends and receives payloads as they are.
    pub payload_seal: Option<crate::payload::PayloadSeal>,
    /// This driver's share of the worker's budget, when its drivers share
    /// one: each credit then takes the driver's weight in units of it. `None`
    /// (the default) limits the driver by its own concurrency alone.
    pub(crate) budget_share: Option<crate::worker::governor::BudgetShare>,
    /// The worker's pressure gate, when it has one: while it is closed the
    /// driver's pollers claim no new work. `None` (the default): load never
    /// holds the driver back.
    pub(crate) pressure: Option<crate::worker::governor::PressureGate>,
    /// The worker session, on the stream transport: the driver's first
    /// poller takes the work it pushes while it serves. `None` (the
    /// default): the driver polls.
    pub(crate) session: Option<std::sync::Arc<crate::worker::session::Session>>,
    /// Set by the workflow host while every live-run place is taken: the
    /// runs the driver's polls are then restricted to. `None` (the default):
    /// every poll takes any run.
    pub(crate) poll_scope: Option<Arc<crate::worker::poll::scope::PollScope>>,
    /// Where this driver's calls to the engine are recorded: the worker's
    /// wire measurements, shared with its other drivers. A driver has
    /// measurements of its own unless given these.
    pub wire: std::sync::Arc<crate::observability::WireMetrics>,
}

// Written by hand so the secret is never printed; destructured so that a new
// field must be added here to compile.
impl std::fmt::Debug for WorkflowDriverConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            server_url,
            namespace,
            task_queue,
            max_concurrent_executions,
            identity,
            poll_timeout,
            strict_determinism,
            poller_count,
            organization_id,
            api_key,
            tls_config,
            connect_timeout,
            version_id,
            max_message_bytes,
            non_determinism_retry,
            non_determinism_retry_max,
            protocol_version,
            supported_step_ids,
            verify_activations,
            candidate_activations,
            history_cache_bytes,
            payload_seal,
            budget_share,
            pressure,
            session,
            poll_scope,
            wire: _,
        } = self;
        f.debug_struct("WorkflowDriverConfig")
            .field("server_url", server_url)
            .field("namespace", namespace)
            .field("task_queue", task_queue)
            .field("max_concurrent_executions", max_concurrent_executions)
            .field("identity", identity)
            .field("poll_timeout", poll_timeout)
            .field("strict_determinism", strict_determinism)
            .field("poller_count", poller_count)
            .field("organization_id", organization_id)
            .field("api_key", &crate::transport::credentials::redacted(api_key))
            .field("tls_config", tls_config)
            .field("connect_timeout", connect_timeout)
            .field("version_id", version_id)
            .field("max_message_bytes", max_message_bytes)
            .field("non_determinism_retry", non_determinism_retry)
            .field("non_determinism_retry_max", non_determinism_retry_max)
            .field("protocol_version", protocol_version)
            .field("supported_step_ids", supported_step_ids)
            .field("verify_activations", verify_activations)
            .field("candidate_activations", candidate_activations)
            .field("history_cache_bytes", history_cache_bytes)
            .field("payload_seal", payload_seal)
            .field("budget_share", budget_share)
            .field("pressure", pressure)
            .field("session", session)
            .field("poll_scope", poll_scope)
            .finish()
    }
}

impl Default for WorkflowDriverConfig {
    fn default() -> Self {
        Self {
            server_url: "http://localhost:50051".to_string(),
            namespace: "default".to_string(),
            task_queue: "default".to_string(),
            max_concurrent_executions: 100,
            identity: format!("workflow-driver-{}", uuid::Uuid::new_v4()),
            poll_timeout: Duration::from_secs(60),
            strict_determinism: false,
            poller_count: 4,
            organization_id: None,
            api_key: None,
            tls_config: None,
            connect_timeout: crate::client::connection::DEFAULT_CONNECT_TIMEOUT,
            version_id: None,
            max_message_bytes: crate::transport::limits::default_max_message_bytes(),
            non_determinism_retry: Duration::from_secs(2),
            non_determinism_retry_max: Duration::from_secs(60),
            protocol_version: crate::WORKER_PROTOCOL_VERSION,
            supported_step_ids: Vec::new(),
            verify_activations: false,
            candidate_activations: true,
            history_cache_bytes: crate::wire::history::DEFAULT_HISTORY_CACHE_BYTES,
            payload_seal: None,
            budget_share: None,
            pressure: None,
            session: None,
            poll_scope: None,
            wire: crate::observability::WireMetrics::new(),
        }
    }
}

/// A workflow activation for the language SDK to run.
#[derive(Debug)]
pub struct WorkflowWork {
    /// The polled task.
    pub task: WorkflowExecutionTask,

    /// The activation token the engine returned on the poll.
    ///
    /// Hand it back unchanged in [`WorkflowWorkResult::stream_entry_id`].
    pub stream_entry_id: Option<String>,

    /// Where the results of inline steps the activation finishes go ahead of
    /// its answer, to be recorded at once.
    pub(crate) step_results: Option<StepResults>,
}

/// Sends the results of the inline steps an activation has finished to the
/// engine with its next claim renewal, made at once: see
/// [`ClaimRenewals::record_steps`].
#[derive(Clone, Debug)]
pub(crate) struct StepResults {
    renewals: ClaimRenewals,
    token: Vec<u8>,
}

impl StepResults {
    /// Results sent to no engine: each send is refused. For tests.
    #[cfg(test)]
    pub(crate) fn nowhere() -> Self {
        struct Nowhere;
        impl crate::worker::claim_renewal::SendCheckpoints for Nowhere {
            fn send(
                &self,
                _batch: Vec<crate::worker::claim_renewal::Checkpoint>,
                _timeout: std::time::Duration,
            ) -> futures::future::BoxFuture<
                'static,
                std::result::Result<Vec<tonic::Code>, tonic::Code>,
            > {
                Box::pin(async { Err(tonic::Code::Unavailable) })
            }
        }
        Self {
            renewals: ClaimRenewals::with_sender(
                Arc::new(Nowhere),
                Arc::new(crate::worker::governor::Credits::new(1)),
            ),
            token: b"act-1".to_vec(),
        }
    }

    /// Send `steps`, `RecordStepResult` commands for steps the activation
    /// has finished. `false` when they cannot be sent ahead of its answer.
    pub(crate) fn send(&self, steps: Vec<crate::protocol::Command>) -> bool {
        self.renewals.record_steps(&self.token, steps)
    }
}

/// The result of a workflow activation, sent back by the language SDK.
#[derive(Debug)]
pub struct WorkflowWorkResult {
    /// The engine's id for the run, which the report sends back.
    pub workflow_id: String,

    /// The workflow id the run's users know it by, which logs name it by.
    pub client_workflow_id: String,

    /// Run ID (the execution ID).
    pub run_id: String,

    /// The task token from the polled task.
    ///
    /// Sent as the activation token when `stream_entry_id` is not set.
    pub task_token: Vec<u8>,

    /// The activation token from the work, handed back unchanged.
    pub stream_entry_id: Option<String>,

    /// The execution result: commands or an error.
    pub result: Result<ExecutionResult>,

    /// The patch ids whose `patched` call answered false: the old branches
    /// the run's code took. Reported in a verify activation's verdict.
    pub old_branch_patches: Vec<String>,

    /// Set when the activation was a verify activation (a release check's):
    /// its verify token. Its answer is reported as a verdict, and nothing of
    /// it is applied to the run.
    pub verify_token: Option<String>,
}

/// Whether `command` ends its run: it completes, fails or cancels the
/// workflow, or restarts it fresh as a new run.
fn ends_run(command: &orcher_proto::orcher::v1::Command) -> bool {
    use orcher_proto::orcher::v1::CommandType;
    matches!(
        CommandType::try_from(command.command_type),
        Ok(CommandType::CompleteWorkflow
            | CommandType::FailWorkflow
            | CommandType::CancelWorkflow
            | CommandType::RestartFresh)
    )
}

fn leftover(task: WorkflowExecutionTask) -> Leftover {
    Leftover {
        token: activation_token(task.task_token, task.stream_entry_id.as_deref()),
        workflow_id: task.execution.workflow_id,
        run_id: task.execution.run_id,
        retried: false,
        history_missing: false,
        verify: task.verify_token.is_some(),
        refused: None,
    }
}

/// An activation handed to the language SDK, as its result is checked.
struct Recorded {
    workflow_type: String,
    /// For a candidate activation, the release the run is bound to: any
    /// answer but one that replays the history refuses the activation.
    candidate_from: Option<String>,
    /// The steps its journal recorded, when commands are verified.
    steps: Option<JournalSteps>,
    /// How many entries its journal has.
    entries: usize,
}

/// What the driver read of a run's journal at its last activation here: kept
/// so the next, when its journal extends that one, reads only the new
/// entries.
struct Indexed {
    /// How many entries were read.
    entries: usize,
    /// The steps they record, when commands are verified.
    steps: Option<JournalSteps>,
}

/// How many runs' journals the driver keeps what it read of, the least
/// recently activated dropped first. A run's is its step ids, a few bytes
/// each.
const INDEXED_RUNS: usize = 10_000;

/// How long to hold the `attempt`th activation in a row of one run found
/// non-deterministic: `initial`, doubled for each attempt after the first,
/// at most `max`.
fn non_determinism_backoff(initial: Duration, max: Duration, attempt: u32) -> Duration {
    let doublings = attempt.saturating_sub(1).min(16);
    initial.saturating_mul(1 << doublings).min(max)
}

/// Where the driver keeps what an activation's journal recorded: under its
/// run, which the engine claims for one activation at a time, or, for a verify
/// activation, which claims nothing, under its verify token.
fn recorded_key(run_id: &str, verify_token: Option<&str>) -> String {
    match verify_token {
        Some(token) => format!("verify\u{0}{token}"),
        None => run_id.to_string(),
    }
}

/// A verdict for a replay that could not be judged.
fn failed_verdict(message: String) -> ReplayVerdict {
    ReplayVerdict {
        outcome: Some(replay_verdict::Outcome::Failed(ReplayFailed {
            message,
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// Where code first disagrees with a run's history, as the kernel found it:
/// what a release check reports and what a refused activation is released
/// with.
fn divergence_of(violation: &crate::DeterminismViolation) -> ReplayDiverged {
    ReplayDiverged {
        kind: match violation.difference {
            Some(difference) => difference.to_string(),
            None => match violation.kind {
                crate::state::replayer::ViolationKind::Journal => "journal".to_string(),
                _ => "non-determinism".to_string(),
            },
        },
        step_id: violation.step_id.clone().unwrap_or_default(),
        entry_id: violation.event_id,
        description: violation.description.clone(),
        expected: violation.expected.clone().unwrap_or_default(),
        actual: violation.actual.clone().unwrap_or_default(),
        ..Default::default()
    }
}

/// A disagreement the language SDK reported itself, with no step to name.
fn reported_divergence(kind: &str, description: String) -> ReplayDiverged {
    ReplayDiverged {
        kind: kind.to_string(),
        description,
        ..Default::default()
    }
}

/// The verdict on a verify activation, from the language's answer and the
/// steps its journal recorded: whether the code replays the run's history.
fn verdict_of(
    result: Result<ExecutionResult>,
    steps: Option<&JournalSteps>,
    old_branch_patches: Vec<String>,
) -> ReplayVerdict {
    let diverged = |violation: &crate::DeterminismViolation| ReplayVerdict {
        outcome: Some(replay_verdict::Outcome::Diverged(divergence_of(violation))),
        ..Default::default()
    };
    let reported = |kind: &str, description: String| ReplayVerdict {
        outcome: Some(replay_verdict::Outcome::Diverged(reported_divergence(
            kind,
            description,
        ))),
        ..Default::default()
    };
    let result = match result {
        Ok(result) => result,
        Err(Error::DeterminismViolation { reason }) => {
            return reported("non-determinism", reason);
        }
        Err(Error::Protocol(reason)) => {
            return failed_verdict(format!("The worker could not replay the run: {reason}"));
        }
        Err(e) => return failed_verdict(e.to_string()),
    };
    if let Err(e) = validate_execution_result(&result) {
        return failed_verdict(format!("Invalid execution result: {e}"));
    }
    if let Some(violation) =
        steps.and_then(|steps| steps.check_activation(&result).into_iter().next())
    {
        return diverged(&violation);
    }
    if !result.successful {
        let message = result
            .error
            .as_ref()
            .map(|e| e.message.clone())
            .unwrap_or_else(|| "Unknown error".to_string());
        if let Some(ExecutionErrorType::NonDeterminism) =
            result.error.as_ref().map(|e| e.error_type)
        {
            return reported("non-determinism", message);
        }
        return failed_verdict(format!("The workflow code failed: {message}"));
    }
    ReplayVerdict {
        outcome: Some(replay_verdict::Outcome::Replays(ReplayClean {
            old_branch_patches,
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// A pause, for a log line: whole seconds, or milliseconds under one.
fn humanize(pause: Duration) -> String {
    if pause >= Duration::from_secs(1) {
        format!("{}s", pause.as_secs())
    } else {
        format!("{}ms", pause.as_millis())
    }
}

/// A workflow driver: polls for workflow activations and delegates running
/// them to the language SDK.
///
/// sdk-core handles polling and gRPC; the language SDK runs the handlers.
pub struct WorkflowDriver {
    config: Arc<WorkflowDriverConfig>,

    channel_manager: Arc<ChannelManager>,

    replay_config: ReplayConfig,

    /// Each activation handed to the language SDK, by run, until its result
    /// comes back: what its journal recorded, to check the result against.
    journal_steps: std::sync::Mutex<HashMap<String, Recorded>>,

    /// What was read of each run's journal at its last activation; see
    /// [`Indexed`].
    indexed: std::sync::Mutex<lru::LruCache<String, Indexed>>,

    /// How many activations of each run in a row were found
    /// non-deterministic or refused by the language SDK, which sets how long
    /// the next is held before it is tried again. Forgotten once one is
    /// applied.
    non_deterministic: std::sync::Mutex<HashMap<String, u32>>,

    /// Shutdown signal receiver.
    shutdown: tokio::sync::watch::Receiver<bool>,

    /// Shutdown signal sender, kept for initializing the pollers.
    pub(crate) shutdown_sender: tokio::sync::watch::Sender<bool>,

    /// Receives activations from the pollers.
    task_receiver: mpsc::Receiver<WorkflowExecutionTask>,

    /// Sends work to the language SDK.
    work_sender: mpsc::Sender<WorkflowWork>,

    /// Receives results from the language SDK.
    result_receiver: mpsc::Receiver<WorkflowWorkResult>,

    /// Where to inject eagerly returned tasks, straight into the task driver's
    /// work pipeline. Set with `with_eager_task_injector` after construction.
    eager_task_injector: Option<EagerTaskInjector>,
    /// Shared worker counters, when the language SDK provided them. The
    /// heartbeat reports what these say this worker is running.
    metrics: Option<Arc<SharedWorkerMetrics>>,
    /// How hard to try to deliver each completion, failure report and
    /// hand-back, shared with the pollers, which hand back too.
    completion_retry: crate::worker::poll::polling::SharedRetry,
    /// The activations this driver may have claimed, shared with its pollers.
    credits: Arc<Credits>,
    /// Renews the claim of each activation the pollers bring until its
    /// report is sent; see [`crate::worker::claim_renewal`].
    renewals: ClaimRenewals,
}

impl WorkflowDriver {
    /// Create a workflow driver.
    ///
    /// Returns the driver and the channels the language SDK uses to talk to it:
    /// - `work_receiver`: the language SDK receives work from this channel.
    /// - `result_sender`: the language SDK sends results to this channel.
    pub async fn new(
        config: WorkflowDriverConfig,
    ) -> Result<(
        Self,
        mpsc::Receiver<WorkflowWork>,
        mpsc::Sender<WorkflowWorkResult>,
    )> {
        let config = Arc::new(config);

        crate::transport::plaintext::check_credential_transport(
            &config.server_url,
            config.api_key.is_some(),
        )?;
        let mut channel_manager = match config.tls_config {
            Some(ref tls) => ChannelManager::with_tls(config.server_url.clone(), tls.clone()),
            None => ChannelManager::new(config.server_url.clone()),
        }
        .with_connect_timeout(config.connect_timeout)
        .with_wire_metrics(std::sync::Arc::clone(&config.wire))
        .with_credentials(config.api_key.clone())
        .with_max_message_bytes(config.max_message_bytes);
        let _channel = channel_manager
            .get()
            .await
            .map_err(|e| Error::connection(format!("Failed to create channel: {}", e)))?;
        let channel_manager = Arc::new(channel_manager);

        // Channels to and from the language SDK.
        let (work_sender, work_receiver) = mpsc::channel(config.max_concurrent_executions);
        let (result_sender, result_receiver) = mpsc::channel(config.max_concurrent_executions);

        // Channel from the pollers.
        let (task_sender, task_receiver) = mpsc::channel(config.max_concurrent_executions);
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let poller_count = config.poller_count.max(1);
        let report_retry = crate::worker::poll::polling::SharedRetry::default();
        // One scaler for all of them: an idle driver holds one poll, a busy
        // one up to `poller_count`.
        let scaler =
            std::sync::Arc::new(crate::worker::poll::scaler::PollerScaler::new(poller_count));
        // One credit per activation the driver can run: its pollers claim no
        // more than that.
        let credits = Arc::new(
            Credits::sharing(
                config.max_concurrent_executions,
                config.budget_share.clone(),
            )
            .gated(config.pressure.clone()),
        );
        let renewals = ClaimRenewals::new(
            Arc::new(Caller::from(&*config)),
            Arc::clone(&channel_manager),
            config.session.clone(),
            Arc::clone(&credits),
        );
        tracing::debug!(
            poller_count = poller_count,
            namespace = %LogText(&config.namespace),
            task_queue = %LogText(&config.task_queue),
            "Starting workflow driver pollers"
        );

        for poller_idx in 0..poller_count {
            let poller_config = PollerConfig {
                namespace: config.namespace.clone(),
                task_queue: config.task_queue.clone(),
                poll_timeout_seconds: config.poll_timeout.as_secs() as i64,
                max_concurrent_polls: config.max_concurrent_executions / poller_count,
                identity: format!("{}-wf-driver-poller-{}", config.identity, poller_idx),
                organization_id: config.organization_id.clone(),
                api_key: config.api_key.clone(),
                version_id: config.version_id.clone(),
                supported_step_ids: config.supported_step_ids.clone(),
                verify_activations: config.verify_activations,
                candidate_activations: config.candidate_activations,
                auto_heartbeat: false,
                tls_config: config.tls_config.clone(),
                connect_timeout: config.connect_timeout,
                max_message_bytes: config.max_message_bytes,
                history_cache_bytes: config.history_cache_bytes,
                payload_seal: config.payload_seal.clone(),
                wire: std::sync::Arc::clone(&config.wire),
            };

            let poller = WorkflowExecutionPoller::new(
                poller_config,
                &config.server_url,
                shutdown_sender.clone(),
                task_sender.clone(),
            )
            .await?
            .with_scaler(std::sync::Arc::clone(&scaler), poller_idx)
            .with_credits(Arc::clone(&credits))
            .with_renewals(renewals.clone())
            .with_report_retry(report_retry.clone());
            let poller = match &config.poll_scope {
                Some(scope) => poller.with_scope(Arc::clone(scope)),
                None => poller,
            };
            let poller = match &config.session {
                Some(session) => poller.with_session(Arc::clone(session)),
                None => poller,
            };

            let poller_id = poller_idx;
            tokio::spawn(async move {
                let mut poller_mut = poller;
                if let Err(e) = poller_mut.poll_loop().await {
                    tracing::error!(poller_id = poller_id, error = %LogText(&e), "Workflow driver poller error");
                }
            });
        }

        let replay_config = ReplayConfig {
            strict_mode: config.strict_determinism,
            ..ReplayConfig::default()
        };

        let driver = Self {
            config,
            channel_manager,
            replay_config,
            journal_steps: Default::default(),
            indexed: std::sync::Mutex::new(lru::LruCache::new(
                std::num::NonZeroUsize::new(INDEXED_RUNS).expect("not zero"),
            )),
            non_deterministic: Default::default(),
            shutdown,
            shutdown_sender,
            task_receiver,
            work_sender,
            result_receiver,
            eager_task_injector: None,
            metrics: None,
            completion_retry: report_retry,
            credits,
            renewals,
        };

        Ok((driver, work_receiver, result_sender))
    }

    /// Forward eagerly returned tasks straight to a task driver's work channel.
    ///
    /// The server may return tasks eagerly in answer to a
    /// `complete_workflow_execution` call. With an injector set, they skip a
    /// poll round-trip and go directly to the `TaskDriver`'s work channel.
    ///
    /// Pass [`TaskDriver::eager_task_injector`](super::TaskDriver::eager_task_injector): the tasks are then heartbeated
    /// like the ones the task driver polls, and the engine is told so. A bare
    /// work sender is accepted too, but nothing heartbeats its tasks.
    pub fn with_eager_task_injector(mut self, injector: impl Into<EagerTaskInjector>) -> Self {
        self.eager_task_injector = Some(injector.into());
        self
    }

    /// Share the worker's counters, so the heartbeat can report what this
    /// driver is running.
    pub fn with_metrics(mut self, metrics: Arc<SharedWorkerMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Set how hard to retry reporting the outcome of each activation.
    ///
    /// The default keeps trying for up to thirty seconds; see
    /// [`CompletionRetryConfig`].
    pub fn with_completion_retry(self, retry: CompletionRetryConfig) -> Self {
        self.completion_retry.set(retry);
        self
    }

    /// Return a handle that stops this driver's [`run`](Self::run) from elsewhere.
    ///
    /// Take it before handing the driver to the task that runs it: `run`
    /// borrows the driver for as long as it runs, so [`shutdown`](Self::shutdown)
    /// cannot be called on it then. Stopping through the handle lets `run`
    /// send the results already handed back and give completions still being
    /// retried the shutdown grace; dropping the running future instead
    /// abandons them.
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(self.shutdown_sender.clone())
    }

    /// What sends this driver's completions and failure reports.
    fn completer(&self) -> Completer {
        Completer {
            caller: Arc::new(Caller::from(&*self.config)),
            channel_manager: Arc::clone(&self.channel_manager),
            retry: self.completion_retry.get(),
            shutdown: self.shutdown.clone(),
            eager_task_injector: self.eager_task_injector.clone().map(|injector| EagerTasks {
                sender: injector.sender,
                heartbeats: injector.heartbeats,
                credits: injector.credits,
                default_queue: self.config.task_queue.clone(),
                handed: injector.handed,
            }),
            heartbeats: None,
            session: self.config.session.clone(),
        }
    }

    /// Run the driver until it stops.
    ///
    /// For each activation, the driver:
    /// 1. Receives it from a poller.
    /// 2. Validates its journal by replaying it.
    /// 3. Sends it to the language SDK.
    /// 4. Receives the result from the language SDK.
    /// 5. Reports the result to the server over gRPC.
    ///
    /// Returns once shut down through [`shutdown_handle`](Self::shutdown_handle),
    /// or once the language SDK has dropped its result sender and no more
    /// work can reach it (it has also dropped its work receiver, or the
    /// pollers have stopped).
    pub async fn run(&mut self) -> Result<()> {
        tracing::debug!(
            namespace = %LogText(&self.config.namespace),
            task_queue = %LogText(&self.config.task_queue),
            identity = %LogText(&self.config.identity),
            "Starting workflow driver"
        );

        let slots = SlotBudget::for_reports(
            self.completion_retry.get().max_in_flight,
            self.config.max_concurrent_executions,
        );
        // Each report is sent from its own task. Sent inline, one completion
        // being retried against an engine that is restarting would hold up
        // every other completion and the hand-off of new work behind it.
        let mut in_flight = InFlight::new("Workflow driver", "workflow completions");
        let completer = self.completer();
        let metrics = self.metrics.clone();
        let wire = Arc::clone(&self.config.wire);
        let credits = Arc::clone(&self.credits);
        let renewals = self.renewals.clone();
        let session = self.config.session.clone();
        let send = |report: Report, succeeded: bool| {
            // The engine gave the activation to another worker while this one
            // ran it, and will not apply this report: it is dropped, not
            // sent. Its claim is renewed until the report is sent otherwise.
            let superseded = renewals.reporting(report.token());
            // The activation's credit is given back once its report has been
            // sent, or given up on: until then it is still this driver's
            // work. One held to be tried again later is not run meanwhile,
            // so its credit goes back at once.
            let credit = credits
                .give_back(report.token())
                .filter(|_| !report.waits());
            let completer = completer.clone();
            let metrics = metrics.clone();
            let wire = Arc::clone(&wire);
            let renewals = renewals.clone();
            let session = session.clone();
            async move {
                if superseded {
                    let (workflow_id, run_id) = report.run();
                    tracing::warn!(
                        workflow_id = %LogText(&workflow_id),
                        run_id = %LogText(&run_id),
                        "Dropping the answer to an activation the engine handed out again while \
                         this worker ran it; the engine would not apply it"
                    );
                    renewals.forget(report.token());
                    if let Some(session) = &session {
                        session.activation_done(report.token());
                    }
                    if let Some(metrics) = metrics {
                        metrics.workflow_finished(false);
                    }
                    drop(credit);
                    return;
                }
                // An activation released or held to be retried is handed back, not
                // reported.
                // A run its commands end will not be activated again: what
                // the process holds of its journal goes.
                if let Report::Complete {
                    run_id, commands, ..
                } = &report
                {
                    if commands.iter().any(ends_run) {
                        if let Some(histories) =
                            crate::wire::history::RunHistories::of_process_if_any()
                        {
                            histories.forget(run_id);
                        }
                    }
                }
                let reported = match &report {
                    Report::Complete { commands, .. } => Some((commands.len(), false)),
                    Report::Fail { .. } => Some((0, true)),
                    Report::Release(_) | Report::Retry { .. } | Report::Verdict { .. } => None,
                };
                let token = report.token().to_vec();
                completer.send(report).await;
                renewals.forget(&token);
                if let Some(session) = &session {
                    session.activation_done(&token);
                }
                if let Some((commands, failed)) = reported {
                    wire.record_workflow_report(commands, failed);
                }
                // Counted when the outcome has reached the engine, or been
                // given up on: until then the activation is still this
                // worker's work.
                if let Some(metrics) = metrics {
                    metrics.workflow_finished(succeeded);
                }
                drop(credit);
            }
        };
        // A slot for the next report, taken before anything that may produce
        // one is accepted. While every slot is held by a completion still
        // being sent, neither results nor new work are taken, so back-pressure
        // reaches the language SDK and the pollers, which wait.
        let mut slot: Option<SlotPermit> = None;
        // Room in the work channel, reserved before a polled task is taken.
        // Nothing in this loop may wait on a send: a full work channel would
        // stop it reading results, and a language SDK that frees room for
        // new work only once its results are read would then wait on it for
        // good.
        let mut room: Option<mpsc::OwnedPermit<WorkflowWork>> = None;
        let (mut tasks_closed, mut results_closed, mut work_closed) = (false, false, false);
        // The drain deadline, set once shutdown is asked for. From then on the
        // driver drains rather than stopping at once. Stopping at once would
        // drop whatever a poll in flight brought back (the engine has already
        // claimed it, so it would wait out the claim timeout) and every result
        // for work already handed over.
        let mut draining: Option<tokio::time::Instant> = None;
        // Activations handed to the language SDK whose results have not come
        // back. This is an upper bound, not an exact count: work left in the
        // SDK's channels when it stops, or dropped by it without an answer,
        // never comes back. So shutdown waits on it only while the SDK is still
        // taking work (and so still running what it was given), and only
        // within the grace.
        let mut outstanding: usize = 0;
        // Whether the pollers have been told to stop because the SDK stopped
        // taking work.
        let mut stranded = false;

        loop {
            tokio::select! {
                _ = self.shutdown.changed(), if draining.is_none() => {
                    if *self.shutdown.borrow_and_update() {
                        tracing::info!(
                            outstanding,
                            grace_ms = self.completion_retry.get().shutdown_grace.as_millis() as u64,
                            "Workflow driver shutdown requested; handing over activations \
                             already polled and waiting for results"
                        );
                        draining = Some(
                            tokio::time::Instant::now() + self.completion_retry.get().shutdown_grace,
                        );
                        announce_shutdown(
                            &mut in_flight,
                            &completer,
                            vec![self.config.task_queue.clone()],
                        );
                    }
                }

                _ = tokio::time::sleep_until(draining.unwrap_or_else(tokio::time::Instant::now)),
                    if draining.is_some() =>
                {
                    tracing::warn!(
                        outstanding,
                        pollers_stopped = tasks_closed,
                        "Shutdown grace over; stopping the workflow driver"
                    );
                    break;
                }

                permit = slots.acquire(), if slot.is_none() => {
                    slot = Some(permit);
                }

                reserved = self.work_sender.clone().reserve_owned(),
                    if room.is_none() && !work_closed =>
                {
                    match reserved {
                        Ok(permit) => room = Some(permit),
                        Err(_) => work_closed = true,
                    }
                }

                // Watched separately: once room is reserved, the reservation
                // above is no longer waiting and would never notice a close.
                _ = self.work_sender.closed(), if !work_closed => {
                    work_closed = true;
                }

                // Receive activations from the pollers and hand them to the
                // language SDK.
                task = self.task_receiver.recv(),
                    if slot.is_some() && room.is_some() && !tasks_closed =>
                {
                    match (task, room.take()) {
                        (Some(task), Some(room)) => {
                            match self.handle_polled_task(task, room) {
                                Some(report) => in_flight.spawn(send(report, false), slot.take()),
                                // Not counted if the language SDK dropped its
                                // work receiver meanwhile: no result will come.
                                None if !self.work_sender.is_closed() => outstanding += 1,
                                None => {}
                            }
                        }
                        _ => tasks_closed = true,
                    }
                }

                // Receive results from the language SDK and report them.
                result = self.result_receiver.recv(), if slot.is_some() && !results_closed => {
                    match result {
                        Some(result) => {
                            tracing::debug!(
                                workflow_id = %LogText(&result.workflow_id),
                                run_id = %LogText(&result.run_id),
                                "Received workflow result from language SDK"
                            );
                            outstanding = outstanding.saturating_sub(1);
                            let (report, succeeded) = self.handle_execution_result(result);
                            // An activation held to be tried again later does
                            // not keep new work waiting meanwhile.
                            let slot = slot.take().filter(|_| !report.waits());
                            in_flight.spawn(send(report, succeeded), slot);
                        }
                        None => results_closed = true,
                    }
                }

                // Reap finished reports so the set does not grow without bound.
                Some(finished) = in_flight.join_next(), if !in_flight.is_empty() => {
                    in_flight.reaped(finished);
                }
            }

            if work_closed && !stranded {
                stranded = true;
                tracing::debug!("Language SDK stopped taking workflow work");
                room = None;
                // Nothing a poll brings back after this point can run here,
                // so the pollers stop, abandoning any poll in flight.
                self.strand_polled(&mut in_flight, &completer);
            }

            if results_closed && (tasks_closed || work_closed) {
                tracing::info!("Language SDK and pollers gone, stopping the workflow driver");
                // Stop the pollers too. Left running, they would keep claiming
                // activations that nothing will ever run, each held until the
                // engine's claim timeout.
                let _ = self.shutdown_sender.send(true);
                break;
            }

            // Drained: no activation can arrive to be handed over (every
            // poller has stopped, or the language SDK takes no more work), and
            // none handed over can still be answered. Once the SDK has stopped
            // taking work, its results are not waited for: a binding that stops
            // its loops before shutting the driver down has already waited for
            // what it was running, and `outstanding` may count work it never
            // took.
            if draining.is_some()
                && (tasks_closed || work_closed)
                && (outstanding == 0 || results_closed || work_closed)
            {
                tracing::debug!("Workflow driver drained");
                break;
            }
        }

        self.strand_polled(&mut in_flight, &completer);

        // Results the language SDK has already handed back are sent rather
        // than dropped with the channel: each is a finished activation, and if
        // dropped it would sit claimed until the engine's claim timeout.
        while let Ok(result) = self.result_receiver.try_recv() {
            let (report, succeeded) = self.handle_execution_result(result);
            in_flight.spawn(send(report, succeeded), None);
        }
        // One grace covers the whole shutdown, draining included, so `run`
        // returns within one grace of being asked to stop, not two.
        let stop_by = draining.unwrap_or_else(|| {
            tokio::time::Instant::now() + self.completion_retry.get().shutdown_grace
        });
        in_flight.finish(stop_by).await;
        self.renewals.stop_all();

        tracing::debug!("Workflow driver stopped");
        Ok(())
    }

    /// Stop taking activations from the pollers.
    ///
    /// Closing the channel tells any poller still waiting on a poll to
    /// abandon it, since nothing it brought back could be handed over. An
    /// activation already received but not handed over is claimed by this
    /// worker, so it is handed back for the next poll to take at once, rather
    /// than after the claim times out. Each release is sent like a report,
    /// and so gets what is left of the shutdown grace.
    fn strand_polled(&mut self, in_flight: &mut InFlight, completer: &Completer) {
        self.task_receiver.close();
        while let Ok(task) = self.task_receiver.try_recv() {
            tracing::warn!(
                workflow_id = %LogText(&task.client_workflow_id),
                run_id = %LogText(&task.execution.run_id),
                "Workflow activation received but never handed over; handing it back to the \
                 engine"
            );
            let completer = completer.clone();
            let release = Report::Release(leftover(task));
            drop(self.credits.give_back(release.token()));
            self.renewals.forget(release.token());
            if let Some(session) = &self.config.session {
                session.activation_done(release.token());
            }
            in_flight.spawn(async move { completer.send(release).await }, None);
        }
    }

    /// Validate a polled activation and hand it to the language SDK.
    ///
    /// Returns the report to send when the activation cannot be handed over
    /// at all; the activation counts as finished, unsuccessfully, once that
    /// report is sent.
    ///
    /// `room` is the space in the work channel reserved for it, so handing
    /// it over never waits.
    fn handle_polled_task(
        &self,
        task: WorkflowExecutionTask,
        room: mpsc::OwnedPermit<WorkflowWork>,
    ) -> Option<Report> {
        // Counted here rather than at the poll: this is where the activation
        // is handed to the language SDK, and it is in progress until its
        // result comes back.
        if let Some(metrics) = &self.metrics {
            metrics.workflow_started();
        }
        self.config.wire.record_activation(task.journal.len());
        // The engine's id for the run, which the reports below send back,
        // and the id its users know it by, which logs name it by.
        let workflow_id = task.execution.workflow_id.clone();
        let client_workflow_id = task.client_workflow_id.clone();
        let run_id = task.execution.run_id.clone();
        let workflow_type = task.workflow_type.clone();
        let stream_entry_id = task.stream_entry_id.clone();

        tracing::debug!(
            workflow_id = %LogText(&client_workflow_id),
            run_id = %LogText(&run_id),
            workflow_type = %LogText(&workflow_type),
            "Driver received workflow task"
        );

        // Replay the journal to catch determinism violations before the
        // language SDK runs anything.
        let execution = WorkflowExecution {
            workflow_id: client_workflow_id.clone(),
            run_id: run_id.clone(),
        };
        let token = activation_token(task.task_token.clone(), stream_entry_id.as_deref());
        let verify_token = task.verify_token.clone();
        let candidate_from = task.candidate_from.clone();
        // A verify activation's journal that cannot be replayed is its
        // verdict: nothing is reported to the run. A candidate's is refused:
        // the run stays with the release that recorded it.
        let unreplayable = |message: String| match (&verify_token, &candidate_from) {
            (Some(verify), _) => Report::Verdict {
                workflow_id: workflow_id.clone(),
                run_id: run_id.clone(),
                token: verify.clone(),
                verdict: failed_verdict(message),
            },
            (None, Some(from)) => self.refuse_candidate(
                Leftover {
                    workflow_id: workflow_id.clone(),
                    run_id: run_id.clone(),
                    token: token.clone(),
                    retried: false,
                    history_missing: false,
                    verify: false,
                    refused: None,
                },
                &workflow_type,
                from,
                reported_divergence("replay", message),
            ),
            (None, None) => Report::Fail {
                workflow_id: workflow_id.clone(),
                run_id: run_id.clone(),
                token: token.clone(),
                message,
                failure_type: "WorkflowExecutionError".to_string(),
                non_retryable: false,
            },
        };

        // A journal that extends the one this driver read at the run's last
        // activation is read from where that one ended.
        let indexed = self
            .indexed
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .pop(&run_id)
            .filter(|indexed| task.journal_extended && indexed.entries <= task.journal.len());
        let read_from = indexed.as_ref().map_or(0, |indexed| indexed.entries);
        let replay_result = {
            let mut replayer = Replayer::new(self.replay_config.clone());
            match replayer.replay_from(execution, &task.journal, read_from) {
                Ok(result) => result,
                Err(e) => {
                    tracing::error!(
                        workflow_id = %LogText(&client_workflow_id),
                        error = %LogText(&e),
                        "Replay validation failed"
                    );
                    return Some(unreplayable(format!("Replay validation failed: {}", e)));
                }
            }
        };

        if !replay_result.success || replay_result.has_critical_violations() {
            tracing::error!(
                workflow_id = %LogText(&client_workflow_id),
                violations = replay_result.violations.len(),
                "Replay failed with determinism violations"
            );
            return Some(unreplayable(format!(
                "Workflow determinism violation: {} violation(s) detected",
                replay_result.violations.len()
            )));
        }

        // The language SDK dropped its work receiver after the room was
        // reserved. The activation is claimed by this worker, so it is handed
        // back rather than left to the claim timeout. This is checked before
        // sending, because what is sent into a closed channel cannot be
        // recovered.
        if self.work_sender.is_closed() {
            tracing::warn!(
                workflow_id = %LogText(&client_workflow_id),
                run_id = %LogText(&run_id),
                "Language SDK stopped taking work; workflow activation not handed over, \
                 handing it back to the engine"
            );
            return Some(Report::Release(leftover(task)));
        }

        // What the journal recorded, to check the commands that come back
        // against. The engine claims a run for one activation at a time, so
        // the run names it; one never answered is replaced by the run's next.
        let key = recorded_key(&run_id, verify_token.as_deref());
        self.journal_steps
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .insert(
                key.clone(),
                Recorded {
                    workflow_type: workflow_type.clone(),
                    candidate_from: candidate_from.clone(),
                    // A verify activation's answer is always checked: the
                    // check is its verdict. So is a candidate's: the run
                    // moves only if its code takes every step the history
                    // recorded.
                    steps: (self.replay_config.verify_commands
                        || verify_token.is_some()
                        || candidate_from.is_some())
                    .then(|| match indexed.and_then(|indexed| indexed.steps) {
                        Some(mut steps) => {
                            steps.extend(&task.journal[read_from..]);
                            steps
                        }
                        None => JournalSteps::from_journal(&task.journal),
                    }),
                    entries: task.journal.len(),
                },
            );

        // Nothing of a verify activation is recorded ahead of its answer.
        let step_results = verify_token.is_none().then(|| StepResults {
            renewals: self.renewals.clone(),
            token: token.clone(),
        });
        let work = WorkflowWork {
            task,
            stream_entry_id,
            step_results,
        };

        if room.send(work).is_closed() {
            self.journal_steps
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&key);
            // The receiver was dropped between the check above and this send.
            // The activation is lost with the channel, so it stays claimed
            // until the engine's claim timeout hands it out again.
            tracing::error!(
                workflow_id = %LogText(&client_workflow_id),
                run_id = %LogText(&run_id),
                "Language SDK stopped taking work; workflow activation not handed over, it \
                 stays claimed until the engine's claim timeout"
            );
        }
        None
    }

    /// Turn a result from the language SDK into the report to send, and
    /// whether the activation succeeded.
    fn handle_execution_result(&self, result: WorkflowWorkResult) -> (Report, bool) {
        let ran = result.result.is_ok();
        let report = self.report_for(result);
        let succeeded = ran && !report.waits();
        (report, succeeded)
    }

    fn report_for(&self, result: WorkflowWorkResult) -> Report {
        let workflow_id = result.workflow_id;
        let client_workflow_id = result.client_workflow_id;
        let run_id = result.run_id;
        let stream_entry_id = result.stream_entry_id.unwrap_or_default();
        let token = activation_token(result.task_token, Some(&stream_entry_id));
        if let Some(verify_token) = result.verify_token {
            let steps = self
                .journal_steps
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .remove(&recorded_key(&run_id, Some(&verify_token)))
                .and_then(|recorded| recorded.steps);
            return Report::Verdict {
                workflow_id,
                run_id,
                token: verify_token,
                verdict: verdict_of(result.result, steps.as_ref(), result.old_branch_patches),
            };
        }
        let recorded = self
            .journal_steps
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(&run_id);
        let failed = |message: String, non_retryable: bool| Report::Fail {
            workflow_id: workflow_id.clone(),
            run_id: run_id.clone(),
            token: token.clone(),
            message,
            failure_type: "WorkflowExecutionError".to_string(),
            non_retryable,
        };
        // A failure of this worker's, not one the workflow code raised.
        let fail = |message: String| failed(message, false);
        // Running the same code against the same journal would do the same
        // again, and failing the run would end it for good, though a deploy
        // of the code that recorded it could carry it on. So the activation
        // is not applied: it is handed back to be tried again, later.
        let candidate_from = recorded.as_ref().and_then(|r| r.candidate_from.clone());
        let workflow_type = recorded
            .as_ref()
            .map(|r| r.workflow_type.clone())
            .unwrap_or_else(|| "unknown".to_string());
        // A candidate this code does not replay is refused at once: the run
        // goes straight back to its own release, which is never this
        // worker's to wait for.
        let refuse = |divergence: ReplayDiverged| {
            candidate_from.as_ref().map(|from| {
                self.refuse_candidate(
                    Leftover {
                        workflow_id: workflow_id.clone(),
                        run_id: run_id.clone(),
                        token: token.clone(),
                        retried: false,
                        history_missing: false,
                        verify: false,
                        refused: None,
                    },
                    &workflow_type,
                    from,
                    divergence,
                )
            })
        };
        let non_deterministic = |found: String, divergence: ReplayDiverged| {
            if let Some(refused) = refuse(divergence.clone()) {
                return refused;
            }
            let workflow_type = workflow_type.as_str();
            self.retry_non_deterministic(
                Leftover {
                    workflow_id: workflow_id.clone(),
                    run_id: run_id.clone(),
                    token: token.clone(),
                    retried: true,
                    history_missing: false,
                    verify: false,
                    refused: Some(Refused {
                        divergence,
                        version_id: self.config.version_id.clone(),
                    }),
                },
                workflow_type,
                found,
            )
        };

        let execution_result = match result.result {
            Ok(execution_result) => execution_result,
            Err(Error::DeterminismViolation { reason }) => {
                let found = Error::DeterminismViolation {
                    reason: reason.clone(),
                }
                .to_string();
                return non_deterministic(found, reported_divergence("non-determinism", reason));
            }
            // The language could not process the activation: it is not the
            // run's failure, so the activation is handed back to be tried
            // again, by this or another worker. The same code would refuse
            // it the same way, so it is held first, longer each time in a
            // row, rather than taken back at once over and over.
            Err(Error::Protocol(reason)) => {
                return self.retry_refused(
                    Leftover {
                        workflow_id: workflow_id.clone(),
                        run_id: run_id.clone(),
                        token: token.clone(),
                        retried: true,
                        history_missing: false,
                        verify: false,
                        refused: None,
                    },
                    &workflow_type,
                    &reason,
                );
            }
            Err(e) => {
                // The code could not run the history it was offered: the run
                // stays with the release that recorded it.
                if let Some(refused) = refuse(reported_divergence("error", e.to_string())) {
                    return refused;
                }
                self.forget_non_deterministic(&run_id);
                return fail(e.to_string());
            }
        };

        if let Err(e) = validate_execution_result(&execution_result) {
            tracing::error!(
                workflow_id = %LogText(&client_workflow_id),
                error = %LogText(&e),
                "Execution result validation failed"
            );
            if let Some(refused) = refuse(reported_divergence(
                "error",
                format!("Invalid execution result: {e}"),
            )) {
                return refused;
            }
            self.forget_non_deterministic(&run_id);
            return fail(format!("Invalid execution result: {}", e));
        }

        // The result must not contradict what the journal recorded. Sent
        // anyway, the engine would match a reused step id to the step it
        // already has and serve its result as the new one's, or carry on a
        // run whose recorded steps the code has left behind.
        if let Some(steps) = recorded.as_ref().and_then(|r| r.steps.as_ref()) {
            let violations = steps.check_activation(&execution_result);
            if !violations.is_empty() {
                for violation in &violations {
                    tracing::debug!(
                        workflow_id = %LogText(&client_workflow_id),
                        run_id = %LogText(&run_id),
                        step_id = violation.step_id.as_deref().unwrap_or_default(),
                        entry_id = violation.event_id,
                        "{}",
                        crate::log_text::one_line(&violation.to_string())
                    );
                }
                // The first disagreement is where the code left the history;
                // what follows from it is reported with it in the log.
                let divergence = divergence_of(&violations[0]);
                return non_deterministic(
                    violations
                        .iter()
                        .map(|violation| {
                            let found = violation.to_string();
                            found
                                .strip_prefix("Non-deterministic workflow: ")
                                .map(str::to_string)
                                .unwrap_or(found)
                        })
                        .collect::<Vec<_>>()
                        .join("; "),
                    divergence,
                );
            }
        }

        if !execution_result.successful {
            let error_msg = execution_result
                .error
                .as_ref()
                .map(|e| e.message.clone())
                .unwrap_or_else(|| "Unknown error".to_string());
            if let Some(ExecutionErrorType::NonDeterminism) =
                execution_result.error.as_ref().map(|e| e.error_type)
            {
                let divergence = reported_divergence("non-determinism", error_msg.clone());
                return non_deterministic(error_msg, divergence);
            }
            // A run moves to code that carries it on, not to code that
            // fails it where its own release would not have: the run stays
            // with that release, which decides.
            if let Some(refused) = refuse(reported_divergence("error", error_msg.clone())) {
                return refused;
            }
            self.forget_non_deterministic(&run_id);
            // Whether the workflow code raised it as non-retryable, as the
            // language reported it. The engine honours the mark only from a
            // worker whose protocol version says the language means it.
            let non_retryable = execution_result
                .error
                .as_ref()
                .is_some_and(|error| !error.retryable);
            return failed(error_msg, non_retryable);
        }
        self.forget_non_deterministic(&run_id);
        // The journal read so far stands: the next activation of the run,
        // when its journal extends this one, reads only what was added.
        if let Some(recorded) = recorded {
            self.indexed
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .put(
                    run_id.clone(),
                    Indexed {
                        entries: recorded.entries,
                        steps: recorded.steps,
                    },
                );
        }

        let query_results = crate::wire::engine::query_answers(&execution_result.query_responses);
        let update_results = crate::wire::engine::update_answers(&execution_result.update_results);

        match crate::wire::engine::commands(
            execution_result.commands,
            &self.config.task_queue,
            &self.config.namespace,
        ) {
            Ok(commands) => Report::Complete {
                workflow_id,
                run_id,
                token,
                stream_entry_id,
                commands,
                query_results,
                update_results,
            },
            Err(e) => fail(format!("Command conversion failed: {}", e)),
        }
    }

    /// The report for an activation found non-deterministic: hand it back to
    /// the engine after a pause that grows with each violation of the run in
    /// a row, and log, once per activation, what was found and what to do.
    fn retry_non_deterministic(
        &self,
        leftover: Leftover,
        workflow_type: &str,
        found: String,
    ) -> Report {
        let attempt = self.next_attempt(&leftover.run_id);
        let after = non_determinism_backoff(
            self.config.non_determinism_retry,
            self.config.non_determinism_retry_max,
            attempt,
        );
        tracing::error!(
            workflow_type = %LogText(&workflow_type),
            workflow_id = %LogText(&leftover.workflow_id),
            run_id = %LogText(&leftover.run_id),
            attempt,
            retry_in_ms = after.as_millis() as u64,
            failure_type = NON_DETERMINISM_FAILURE_TYPE,
            "Workflow {workflow_type:?} (id {:?}, run {:?}) is not deterministic: {}. The \
             workflow code no longer replays this run's journal: it changed incompatibly while \
             the run was in flight, or it is not deterministic. This activation is not \
             applied and the run stays open; it is tried again in {}. To carry the run on, \
             deploy the code that recorded it (or code that replays its journal the same way), \
             and let in-flight runs finish before deploying an incompatible change.",
            leftover.workflow_id,
            leftover.run_id,
            crate::log_text::one_line(&found),
            humanize(after),
        );
        Report::Retry { leftover, after }
    }

    /// How many activations of `run_id` in a row were not applied, this one
    /// included.
    fn next_attempt(&self, run_id: &str) -> u32 {
        let mut runs = self
            .non_deterministic
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        // Bounded: runs another worker carried on are never forgotten here.
        if runs.len() >= 10_000 && !runs.contains_key(run_id) {
            runs.clear();
        }
        let attempt = runs.entry(run_id.to_string()).or_insert(0);
        *attempt = attempt.saturating_add(1);
        *attempt
    }

    /// Hold an activation the language SDK could not process, then hand it
    /// back: with the same pause as a non-deterministic one, doubled for each
    /// refusal of the run in a row, so that an SDK's mistake does not spin.
    fn retry_refused(&self, leftover: Leftover, workflow_type: &str, reason: &str) -> Report {
        let attempt = self.next_attempt(&leftover.run_id);
        let after = non_determinism_backoff(
            self.config.non_determinism_retry,
            self.config.non_determinism_retry_max,
            attempt,
        );
        tracing::error!(
            workflow_type = %LogText(&workflow_type),
            workflow_id = %LogText(&leftover.workflow_id),
            run_id = %LogText(&leftover.run_id),
            attempt,
            retry_in_ms = after.as_millis() as u64,
            reason = %LogText(&reason),
            "The language SDK could not process the activation; it is not applied and is \
             handed back in {}",
            humanize(after),
        );
        Report::Retry { leftover, after }
    }

    /// Refuse a candidate activation this code does not take: handed back
    /// at once, naming where it diverges. The engine pins the run to `from`,
    /// its own release, which takes the activation next; it is never offered
    /// to this release again.
    fn refuse_candidate(
        &self,
        leftover: Leftover,
        workflow_type: &str,
        from: &str,
        divergence: ReplayDiverged,
    ) -> Report {
        self.forget_non_deterministic(&leftover.run_id);
        tracing::info!(
            workflow_type = %LogText(&workflow_type),
            workflow_id = %LogText(&leftover.workflow_id),
            run_id = %LogText(&leftover.run_id),
            release = %LogText(&from),
            kind = %LogText(&divergence.kind),
            step_id = %LogText(&divergence.step_id),
            "Run offered to move from release {from:?} not taken: this code does not replay its \
             history ({}). It stays with release {from:?}.",
            crate::log_text::one_line(&divergence.description),
        );
        Report::Release(Leftover {
            refused: Some(Refused {
                divergence,
                version_id: self.config.version_id.clone(),
            }),
            ..leftover
        })
    }

    /// The run's activation was not found non-deterministic: the next one
    /// that is starts the pause over.
    fn forget_non_deterministic(&self, run_id: &str) {
        self.non_deterministic
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(run_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::{Command as BridgeCommand, WorkflowRetryPolicy};
    use orcher_proto::orcher::v1 as proto;

    /// A driver connected to a bare HTTP/2 server that is sent nothing.
    async fn idle_driver() -> WorkflowDriver {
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
        let (driver, _work, _results) = WorkflowDriver::new(WorkflowDriverConfig {
            server_url: format!("http://{addr}"),
            ..Default::default()
        })
        .await
        .unwrap();
        driver
    }

    /// A language that could not process an activation hands it back, not
    /// reported as the run's failure. The same code would refuse it again,
    /// so it is held first, twice as long for each refusal in a row, and an
    /// activation that is applied starts the count again.
    #[tokio::test]
    async fn a_protocol_error_hands_the_activation_back_after_a_pause() {
        let driver = idle_driver().await;
        let refused = || answer(Err(Error::Protocol("unknown resolution".into())));
        let pause = |report: Report| match report {
            Report::Retry { leftover, after } => {
                assert_eq!(leftover.run_id, "run-1");
                assert!(leftover.retried);
                after
            }
            other => panic!("expected a pause, got {other:?}"),
        };
        assert_eq!(pause(driver.report_for(refused())), Duration::from_secs(2));
        assert_eq!(pause(driver.report_for(refused())), Duration::from_secs(4));

        driver.report_for(answer(Ok(ExecutionResult::success(
            "run-1".into(),
            Vec::new(),
        ))));
        assert_eq!(pause(driver.report_for(refused())), Duration::from_secs(2));
    }

    /// Record `run-1`'s activation as a candidate from release `v1`, as the
    /// driver does when it hands one to the language SDK.
    fn offered(driver: &WorkflowDriver) {
        driver.journal_steps.lock().unwrap().insert(
            "run-1".into(),
            Recorded {
                workflow_type: "checkout".into(),
                candidate_from: Some("v1".into()),
                steps: Some(JournalSteps::from_journal(&[])),
                entries: 0,
            },
        );
    }

    fn answer(result: Result<ExecutionResult>) -> WorkflowWorkResult {
        WorkflowWorkResult {
            old_branch_patches: Vec::new(),
            verify_token: None,
            workflow_id: "order-7".into(),
            client_workflow_id: "order-7".into(),
            run_id: "run-1".into(),
            task_token: b"act-1".to_vec(),
            stream_entry_id: None,
            result,
        }
    }

    /// A candidate activation the code does not replay is refused at once,
    /// naming where it diverges, with no pause: the run goes straight back
    /// to its own release. The same answer to an ordinary activation is
    /// held and retried.
    #[tokio::test]
    async fn a_candidate_the_code_does_not_replay_is_refused_at_once() {
        let driver = WorkflowDriver::new(WorkflowDriverConfig {
            server_url: idle_driver().await.config.server_url.clone(),
            version_id: Some("v2".into()),
            ..Default::default()
        })
        .await
        .unwrap()
        .0;
        let violation = || {
            Err(Error::DeterminismViolation {
                reason: "the code schedules `check_fraud` where the history has `charge`".into(),
            })
        };

        offered(&driver);
        match driver.report_for(answer(violation())) {
            Report::Release(leftover) => {
                assert_eq!(leftover.run_id, "run-1");
                assert!(!leftover.retried);
                let refused = leftover.refused.expect("a refusal");
                assert_eq!(refused.divergence.kind, "non-determinism");
                assert!(refused.divergence.description.contains("check_fraud"));
                assert_eq!(refused.version_id.as_deref(), Some("v2"));
            }
            other => panic!("expected a refusal, got {other:?}"),
        }

        // Not a candidate: held before it is tried again.
        assert!(matches!(
            driver.report_for(answer(violation())),
            Report::Retry { .. }
        ));
    }

    /// A candidate the code fails, where the history replays, is refused
    /// too: a run moves to code that carries it on, and its own release
    /// decides whether it fails.
    #[tokio::test]
    async fn a_candidate_the_code_fails_stays_with_its_release() {
        use crate::proto::kernel::v1::{run_activation_result, Failure, RunActivationResult};

        let driver = idle_driver().await;
        offered(&driver);
        let failed = RunActivationResult {
            outcome: Some(run_activation_result::Outcome::WorkflowFailed(Failure {
                message: "missing field `fraud_score`".into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let report = driver.report_for(answer(crate::kernel::execution_result(
            &crate::kernel::RunBinding::sdk_ids("run-1"),
            failed,
        )));
        match report {
            Report::Release(leftover) => {
                let refused = leftover.refused.expect("a refusal");
                assert_eq!(refused.divergence.kind, "error");
                assert!(refused.divergence.description.contains("fraud_score"));
            }
            other => panic!("expected a refusal, got {other:?}"),
        }
    }

    /// A workflow failure reaches the engine marked non-retryable exactly when
    /// the language answered it so: the mark the workflow code raised.
    #[tokio::test]
    async fn a_workflow_failure_carries_the_mark_the_language_gave_it() {
        use crate::proto::kernel::v1::{run_activation_result, Failure, RunActivationResult};

        let driver = idle_driver().await;
        for non_retryable in [true, false] {
            let answer = RunActivationResult {
                outcome: Some(run_activation_result::Outcome::WorkflowFailed(Failure {
                    message: "out of stock".into(),
                    non_retryable,
                    ..Default::default()
                })),
                ..Default::default()
            };
            let report = driver.report_for(WorkflowWorkResult {
                old_branch_patches: Vec::new(),
                verify_token: None,
                workflow_id: "order-7".into(),
                client_workflow_id: "order-7".into(),
                run_id: "run-1".into(),
                task_token: b"act-1".to_vec(),
                stream_entry_id: None,
                result: crate::kernel::execution_result(
                    &crate::kernel::RunBinding::sdk_ids("run-1"),
                    answer,
                ),
            });
            match report {
                Report::Fail {
                    message,
                    non_retryable: sent,
                    ..
                } => {
                    assert_eq!(message, "out of stock");
                    assert_eq!(sent, non_retryable);
                }
                other => panic!("{other:?}"),
            }
        }
    }

    /// The retry policy of a child and of a fresh run reaches the engine, a
    /// delay left unset staying unset for the engine's workflow default; no
    /// policy is sent as none.
    #[tokio::test]
    async fn child_and_restart_retry_policies_reach_the_engine() {
        use crate::protocol::{RestartFreshCommand, StartChildWorkflowCommand};
        use proto::command::Attributes;

        let policy = WorkflowRetryPolicy {
            max_attempts: 4,
            initial_interval: Some(Duration::from_millis(1500)),
            max_interval: None,
            backoff_coefficient: 3.0,
            non_retryable_errors: vec!["Declined".into()],
        };
        let expected = proto::RetryPolicy {
            initial_interval: Some(crate::proto::prost_types::Duration {
                seconds: 1,
                nanos: 500_000_000,
            }),
            backoff_coefficient: 3.0,
            maximum_interval: None,
            maximum_attempts: 4,
            non_retryable_error_types: vec!["Declined".into()],
            ..Default::default()
        };
        let commands = crate::wire::engine::commands(
            vec![
                BridgeCommand::StartChildWorkflow(StartChildWorkflowCommand {
                    workflow_id: "order-7-child-0".into(),
                    workflow_type: "ship".into(),
                    retry_policy: Some(policy.clone()),
                    ..Default::default()
                }),
                BridgeCommand::StartChildWorkflow(StartChildWorkflowCommand {
                    workflow_id: "order-7-child-1".into(),
                    workflow_type: "ship".into(),
                    ..Default::default()
                }),
                BridgeCommand::RestartFresh(RestartFreshCommand {
                    workflow_type: "checkout".into(),
                    retry_policy: Some(policy),
                    ..Default::default()
                }),
                BridgeCommand::RestartFresh(RestartFreshCommand {
                    workflow_type: "checkout".into(),
                    ..Default::default()
                }),
            ],
            "default",
            "default",
        )
        .unwrap();
        let sent: Vec<Option<proto::RetryPolicy>> = commands
            .into_iter()
            .map(|command| match command.attributes {
                Some(Attributes::StartChildWorkflow(child)) => child.retry_policy,
                Some(Attributes::RestartFresh(restart)) => restart.retry_policy,
                other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(sent, [Some(expected.clone()), None, Some(expected), None]);
    }

    #[test]
    fn test_workflow_driver_config_default() {
        let config = WorkflowDriverConfig::default();
        assert_eq!(config.namespace, "default");
        assert_eq!(config.task_queue, "default");
        assert_eq!(config.max_concurrent_executions, 100);
        assert_eq!(config.poller_count, 4);
    }

    /// A verify activation's verdict: the code replays the history, with the
    /// patches that kept their old branch; or it could not be judged, because
    /// the code failed, or the worker could not run it.
    #[test]
    fn a_verify_answer_becomes_its_verdict() {
        use crate::protocol::ExecutionError;
        let replays = verdict_of(
            Ok(ExecutionResult::success("run-1".into(), vec![])),
            None,
            vec!["fraud-check".into()],
        );
        assert_eq!(
            replays.outcome,
            Some(replay_verdict::Outcome::Replays(ReplayClean {
                old_branch_patches: vec!["fraud-check".into()],
                ..Default::default()
            }))
        );

        let failed = |result| match verdict_of(result, None, vec![]).outcome {
            Some(replay_verdict::Outcome::Failed(failed)) => failed.message,
            other => panic!("{other:?}"),
        };
        let raised = ExecutionResult::failed(
            "run-1".into(),
            ExecutionError {
                message: "boom".into(),
                error_type: ExecutionErrorType::WorkflowCode,
                details: None,
                retryable: true,
            },
        );
        assert_eq!(failed(Ok(raised)), "The workflow code failed: boom");
        assert!(failed(Err(Error::Protocol("no such type".into()))).contains("no such type"));

        let diverged = verdict_of(
            Ok(ExecutionResult::failed(
                "run-1".into(),
                ExecutionError::non_determinism("changed".into(), None),
            )),
            None,
            vec![],
        );
        let Some(replay_verdict::Outcome::Diverged(diverged)) = diverged.outcome else {
            panic!("{diverged:?}");
        };
        assert_eq!(diverged.kind, "non-determinism");
        assert_eq!(diverged.description, "changed");
    }

    /// A run found non-deterministic again and again is tried at a pace
    /// that slows to the cap and stays there.
    #[test]
    fn the_pause_before_a_non_deterministic_activation_is_retried_doubles_to_its_cap() {
        let config = WorkflowDriverConfig::default();
        let pause = |attempt| {
            non_determinism_backoff(
                config.non_determinism_retry,
                config.non_determinism_retry_max,
                attempt,
            )
        };
        let seconds: Vec<u64> = (1..=8).map(|n| pause(n).as_secs()).collect();
        assert_eq!(seconds, vec![2, 4, 8, 16, 32, 60, 60, 60]);
        assert_eq!(pause(u32::MAX), Duration::from_secs(60));
        assert_eq!(humanize(Duration::from_millis(50)), "50ms");
        assert_eq!(humanize(Duration::from_secs(60)), "60s");
    }
}
