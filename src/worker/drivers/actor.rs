//! The actor driver: polls for actor operations, hands them to the language
//! SDK and reports their results, and sends the actor worker's heartbeat.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

use crate::error::Result;
use crate::transport::channel::{Breaker, ChannelManager, Unconnected};
use crate::worker::governor::{Credits, InFlight, SlotBudget, SlotPermit};
use crate::worker::poll::completion::{
    note_connection_failure, Caller, Completer, CompletionRetryConfig,
};
use crate::worker::poll::polling::{ActorOperationPoller, ActorPollerConfig};
use orcher_proto::orcher::v1::{
    actor_service_client::ActorServiceClient, ActorOperation, CompleteActorOperationRequest,
    DeregisterHandlersRequest, ExecutionStatus, HeartbeatRequest, WorkerMetrics, WorkerStatus,
};

/// How long a stopping driver waits for the actor service to end its
/// registration. Past it, the driver stops as it would without the notice.
const DEREGISTER_TIMEOUT: Duration = Duration::from_secs(5);

/// How soon a heartbeat that could not be sent is tried again, while the next
/// regular one is further off. The engine takes a worker whose connections
/// closed for gone once it misses its heartbeats, so a beat lost to a
/// reconnect is made up at once rather than an interval later.
const HEARTBEAT_RETRY: Duration = Duration::from_secs(1);

use super::ShutdownHandle;
use crate::log_text::LogText;

/// Sets the registration a running [`ActorDriver`]'s heartbeats and polls
/// name, when the actor service has registered the worker's handlers again.
#[derive(Clone, Debug)]
pub struct RegistrationHandle(Arc<parking_lot::Mutex<Option<String>>>);

impl RegistrationHandle {
    /// From now on, heartbeats and polls name `registration_id`.
    pub fn set(&self, registration_id: impl Into<String>) {
        *self.0.lock() = Some(registration_id.into());
    }

    /// The registration heartbeats and polls name.
    pub fn get(&self) -> Option<String> {
        self.0.lock().clone()
    }

    /// From now on, heartbeats and polls name no registration: the worker
    /// session keeps the handlers' registration again.
    pub(crate) fn clear(&self) -> Option<String> {
        self.0.lock().take()
    }
}

/// Events emitted by the ActorDriver to notify the language SDK.
#[derive(Debug, Clone)]
pub enum ActorDriverEvent {
    /// Server requested re-registration of actor handlers.
    ReRegistrationRequired,
}

/// Configuration for the actor driver.
#[derive(Clone)]
#[non_exhaustive]
pub struct ActorDriverConfig {
    /// Server address.
    pub server_url: String,

    /// Namespace.
    pub namespace: String,

    /// Worker ID that identifies this actor worker.
    pub service_id: String,

    /// Maximum number of concurrent actor operation executions.
    pub max_concurrent_executions: usize,

    /// Identity of this driver.
    pub identity: String,

    /// Poll timeout.
    pub poll_timeout: Duration,

    /// Number of concurrent pollers.
    pub poller_count: usize,

    /// Organization ID for multi-tenancy (optional).
    pub organization_id: Option<String>,

    /// API key for server authentication (optional).
    pub api_key: Option<String>,

    /// Whether to send heartbeats. Defaults to `true`.
    pub enable_heartbeat: bool,

    /// Heartbeat interval. Defaults to 10 seconds.
    pub heartbeat_interval: Duration,

    /// Registration ID returned by handler registration. Heartbeats require it.
    pub registration_id: Option<String>,

    /// TLS configuration for secure connections (optional).
    pub tls_config: Option<crate::transport::TlsConfig>,

    /// How long a connect may take.
    pub connect_timeout: std::time::Duration,

    /// The largest gRPC message the driver sends or receives, and tells the
    /// engine it can receive. [`crate::transport::limits::default_max_message_bytes`]
    /// unless set: `ORCHER_MAX_MESSAGE_BYTES`, or 32 MiB, the engine's
    /// default. A result too large to send fails its task or workflow, saying
    /// so, rather than being sent and refused.
    pub max_message_bytes: usize,
    /// Seals every payload the driver sends to the engine and opens every
    /// payload it receives; see
    /// [`ConnectOptions::payload_seal`](crate::ConnectOptions::payload_seal).
    /// `None` (the default) sends and receives payloads as they are.
    pub payload_seal: Option<crate::payload::PayloadSeal>,
    /// Where this driver's calls to the engine are recorded: the worker's
    /// wire measurements, shared with its other drivers. A driver has
    /// measurements of its own unless given these.
    pub wire: std::sync::Arc<crate::observability::WireMetrics>,
    /// This driver's share of the worker's budget, when its drivers share
    /// one: each credit then takes the driver's weight in units of it. `None`
    /// (the default) limits the driver by its own concurrency alone.
    pub(crate) budget_share: Option<crate::worker::governor::BudgetShare>,
    /// The worker's pressure gate, when it has one: while it is closed the
    /// driver's pollers claim no new work. `None` (the default): load never
    /// holds the driver back.
    pub(crate) pressure: Option<crate::worker::governor::PressureGate>,
    /// The worker session, on the stream transport: the driver's first
    /// poller takes the operations it pushes, its handlers are registered
    /// by the session's hello rather than `RegisterHandlers`, and its
    /// reports go on it while it is open.
    pub(crate) session: Option<std::sync::Arc<crate::worker::session::Session>>,
}

// Written by hand so the secret is never printed; destructured so that a new
// field must be added here to compile.
impl std::fmt::Debug for ActorDriverConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            server_url,
            namespace,
            service_id,
            max_concurrent_executions,
            identity,
            poll_timeout,
            poller_count,
            organization_id,
            api_key,
            enable_heartbeat,
            heartbeat_interval,
            registration_id,
            tls_config,
            connect_timeout,
            max_message_bytes,
            payload_seal,
            wire: _,
            budget_share,
            pressure,
            session,
        } = self;
        f.debug_struct("ActorDriverConfig")
            .field("server_url", server_url)
            .field("namespace", namespace)
            .field("service_id", service_id)
            .field("max_concurrent_executions", max_concurrent_executions)
            .field("identity", identity)
            .field("poll_timeout", poll_timeout)
            .field("poller_count", poller_count)
            .field("organization_id", organization_id)
            .field("api_key", &crate::transport::credentials::redacted(api_key))
            .field("enable_heartbeat", enable_heartbeat)
            .field("heartbeat_interval", heartbeat_interval)
            .field("registration_id", registration_id)
            .field("tls_config", tls_config)
            .field("connect_timeout", connect_timeout)
            .field("max_message_bytes", max_message_bytes)
            .field("payload_seal", payload_seal)
            .field("budget_share", budget_share)
            .field("pressure", pressure)
            .field("session", session)
            .finish()
    }
}

impl Default for ActorDriverConfig {
    fn default() -> Self {
        Self {
            server_url: "http://localhost:50051".to_string(),
            namespace: "default".to_string(),
            service_id: "default".to_string(),
            max_concurrent_executions: 100,
            identity: format!("actor-driver-{}", uuid::Uuid::new_v4()),
            poll_timeout: Duration::from_secs(30),
            poller_count: 4,
            organization_id: None,
            api_key: None,
            enable_heartbeat: true,
            heartbeat_interval: Duration::from_secs(10),
            registration_id: None,
            tls_config: None,
            connect_timeout: crate::client::connection::DEFAULT_CONNECT_TIMEOUT,
            max_message_bytes: crate::transport::limits::default_max_message_bytes(),
            payload_seal: None,
            wire: crate::observability::WireMetrics::new(),
            budget_share: None,
            pressure: None,
            session: None,
        }
    }
}

/// An actor operation for the language SDK to run.
#[derive(Debug)]
pub struct ActorWork {
    /// The polled actor operation, as the proto type.
    pub operation: ActorOperation,
}

/// The result of an actor operation, sent back by the language SDK.
#[derive(Debug)]
pub struct ActorWorkResult {
    /// Operation ID.
    pub operation_id: String,

    /// Execution ID.
    pub execution_id: String,

    /// The operation output or error.
    pub result: Result<Vec<u8>>,
}

/// An actor driver: polls for actor operations and delegates running them to
/// the language SDK.
///
/// It follows the same pattern as [`TaskDriver`](super::TaskDriver): no replay, no cache, plain
/// bytes in and out. The driver creates `poller_count` `ActorOperationPoller`s,
/// receives operations from them, sends work to the language SDK, and reports
/// results over gRPC. It also sends the actor worker's periodic heartbeat.
pub struct ActorDriver {
    config: Arc<ActorDriverConfig>,

    /// Channel manager for gRPC connections, shared by the heartbeat and the
    /// reports in flight.
    channel_manager: Arc<ChannelManager>,

    /// Shutdown signal receiver.
    shutdown: tokio::sync::watch::Receiver<bool>,

    /// Shutdown signal sender.
    shutdown_sender: tokio::sync::watch::Sender<bool>,

    /// Receives operations from the pollers.
    operation_receiver: mpsc::Receiver<ActorOperation>,

    /// Sends work to the language SDK.
    work_sender: mpsc::Sender<ActorWork>,

    /// Receives results from the language SDK.
    result_receiver: mpsc::Receiver<ActorWorkResult>,

    /// Operations currently being run, reported in the heartbeat.
    operations_in_progress: Arc<AtomicU64>,

    /// Operations completed successfully, reported in the heartbeat.
    operations_completed: Arc<AtomicU64>,

    /// Operations that failed, reported in the heartbeat.
    operations_failed: Arc<AtomicU64>,

    /// Notifies the language SDK of driver events.
    event_sender: mpsc::Sender<ActorDriverEvent>,

    /// How hard to try to deliver each completion and failure report.
    completion_retry: CompletionRetryConfig,

    /// The registration heartbeats name; replaced on re-registration.
    registration: RegistrationHandle,

    /// When each operation handed to the language SDK was handed over, by
    /// operation id, so its report says how long it ran.
    handed_at: HashMap<String, Instant>,

    /// Shared with the pollers: one credit per operation the driver can run,
    /// spent on each operation polled until its report is sent.
    credits: Arc<Credits>,
}

impl ActorDriver {
    /// Create an actor driver.
    ///
    /// Returns the driver and the channels the language SDK uses to talk to it:
    /// - `work_receiver`: the language SDK receives work from this channel.
    /// - `result_sender`: the language SDK sends results to this channel.
    /// - `event_receiver`: the language SDK receives driver events, such as a
    ///   re-registration request, from this channel.
    pub async fn new(
        config: ActorDriverConfig,
    ) -> Result<(
        Self,
        mpsc::Receiver<ActorWork>,
        mpsc::Sender<ActorWorkResult>,
        mpsc::Receiver<ActorDriverEvent>,
    )> {
        let config = Arc::new(config);

        crate::transport::plaintext::check_credential_transport(
            &config.server_url,
            config.api_key.is_some(),
        )?;
        let channel_manager = match config.tls_config {
            Some(ref tls) => ChannelManager::with_tls(config.server_url.clone(), tls.clone()),
            None => ChannelManager::new(config.server_url.clone()),
        }
        .with_connect_timeout(config.connect_timeout)
        .with_wire_metrics(std::sync::Arc::clone(&config.wire))
        .with_max_message_bytes(config.max_message_bytes);

        // Channels to and from the language SDK.
        let (work_sender, work_receiver) = mpsc::channel(config.max_concurrent_executions);
        let (result_sender, result_receiver) = mpsc::channel(config.max_concurrent_executions);
        let (event_sender, event_receiver) = mpsc::channel(10);

        // Channel from the pollers to the driver.
        let (operation_sender, operation_receiver) =
            mpsc::channel(config.max_concurrent_executions);
        let (shutdown_sender, shutdown) = tokio::sync::watch::channel(false);

        let poller_count = config.poller_count.max(1);
        // One scaler for all of them: an idle driver holds one poll, a busy
        // one up to `poller_count`.
        let scaler =
            std::sync::Arc::new(crate::worker::poll::scaler::PollerScaler::new(poller_count));
        // One credit per operation the driver can run: its pollers claim no
        // more than that.
        let credits = Arc::new(
            Credits::sharing(
                config.max_concurrent_executions,
                config.budget_share.clone(),
            )
            .gated(config.pressure.clone()),
        );
        tracing::debug!(
            poller_count = poller_count,
            namespace = %LogText(&config.namespace),
            service_id = %LogText(&config.service_id),
            "Starting actor driver pollers"
        );

        // Shared with the pollers, so each poll names the current
        // registration.
        let registration = RegistrationHandle(Arc::new(parking_lot::Mutex::new(
            config.registration_id.clone(),
        )));

        for poller_idx in 0..poller_count {
            let poller_config = ActorPollerConfig {
                service_id: config.service_id.clone(),
                poll_timeout_ms: config.poll_timeout.as_millis() as u64,
                max_operations: (config.max_concurrent_executions / poller_count).max(1) as u32,
                identity: format!("{}-actor-driver-poller-{}", config.identity, poller_idx),
                organization_id: config.organization_id.clone(),
                api_key: config.api_key.clone(),
                tls_config: config.tls_config.clone(),
                connect_timeout: config.connect_timeout,
                max_message_bytes: config.max_message_bytes,
                payload_seal: config.payload_seal.clone(),
                wire: std::sync::Arc::clone(&config.wire),
            };

            let poller = ActorOperationPoller::new(
                poller_config,
                &config.server_url,
                shutdown_sender.clone(),
                operation_sender.clone(),
            )
            .await?
            .with_scaler(std::sync::Arc::clone(&scaler), poller_idx)
            .with_credits(Arc::clone(&credits))
            .with_registration(registration.clone())
            .with_namespace(config.namespace.clone());
            let poller = match &config.session {
                Some(session) => poller.with_session(Arc::clone(session)),
                None => poller,
            };

            let poller_id = poller_idx;
            tokio::spawn(async move {
                let mut poller_mut = poller;
                if let Err(e) = poller_mut.poll_loop().await {
                    tracing::error!(poller_id = poller_id, error = %LogText(&e), "Actor driver poller error");
                }
            });
        }

        let driver = Self {
            config,
            channel_manager: Arc::new(channel_manager),
            shutdown,
            shutdown_sender,
            operation_receiver,
            work_sender,
            result_receiver,
            operations_in_progress: Arc::new(AtomicU64::new(0)),
            operations_completed: Arc::new(AtomicU64::new(0)),
            operations_failed: Arc::new(AtomicU64::new(0)),
            event_sender,
            completion_retry: CompletionRetryConfig::default(),
            registration,
            handed_at: HashMap::new(),
            credits,
        };

        Ok((driver, work_receiver, result_sender, event_receiver))
    }

    /// Return a handle that stops this driver's [`run`](Self::run) from
    /// elsewhere. Take it before handing the driver to the task that runs
    /// it: `run` borrows the driver for as long as it runs.
    pub fn shutdown_handle(&self) -> ShutdownHandle {
        ShutdownHandle(self.shutdown_sender.clone())
    }

    /// Return a handle that changes the registration this driver's
    /// heartbeats name, for when the worker's handlers are registered again
    /// after [`ActorDriverEvent::ReRegistrationRequired`]. Without it the
    /// heartbeats keep naming the registration the actor service dropped.
    pub fn registration_handle(&self) -> RegistrationHandle {
        self.registration.clone()
    }

    /// Set how hard to retry reporting the outcome of each operation.
    ///
    /// The default keeps trying for up to thirty seconds; see
    /// [`CompletionRetryConfig`].
    pub fn with_completion_retry(mut self, retry: CompletionRetryConfig) -> Self {
        self.completion_retry = retry;
        self
    }

    /// What sends this driver's completions and failure reports.
    fn completer(&self) -> Completer {
        Completer {
            caller: Arc::new(Caller::from(&*self.config)),
            channel_manager: Arc::clone(&self.channel_manager),
            retry: self.completion_retry.clone(),
            shutdown: self.shutdown.clone(),
            eager_task_injector: None,
            heartbeats: None,
            session: self.config.session.clone(),
        }
    }

    /// Run the driver until it stops.
    ///
    /// Returns once shut down, or once the language SDK has dropped its result
    /// sender and no more operations can reach it. On shutdown it ends its
    /// registration with the actor service, which ends its open polls at once
    /// and sends it nothing more; it then takes what those polls brought and
    /// the results of the operations handed over, until they are all in or
    /// the shutdown grace is over. Against a server that cannot end a
    /// registration, its pollers stop after their open poll and it waits only
    /// for the operations already handed over.
    pub async fn run(&mut self) -> Result<()> {
        tracing::info!(
            namespace = %LogText(&self.config.namespace),
            service_id = %LogText(&self.config.service_id),
            identity = %LogText(&self.config.identity),
            enable_heartbeat = self.config.enable_heartbeat,
            heartbeat_interval_secs = self.config.heartbeat_interval.as_secs(),
            "Starting actor driver"
        );

        let mut heartbeat_ticker = tokio::time::interval(self.config.heartbeat_interval);
        heartbeat_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        // An interval's first tick completes immediately; consume it so the
        // first heartbeat goes out one interval after start.
        heartbeat_ticker.tick().await;
        // When the next regular heartbeat is due, and when a missed one is
        // tried again before it.
        let mut next_beat = tokio::time::Instant::now() + self.config.heartbeat_interval;
        let mut beat_retry: Option<tokio::time::Instant> = None;

        let slots = SlotBudget::for_reports(
            self.completion_retry.max_in_flight,
            self.config.max_concurrent_executions,
        );
        // Each report is sent, and retried, from its own task. Retried
        // inline, one report would hold up every other result and the
        // hand-off of new operations for as long as it kept trying.
        let mut in_flight = InFlight::new("Actor driver", "actor operation completions");
        let completer = self.completer();
        // A slot for the next report, taken before a result is accepted, so
        // a backlog of reports holds the language SDK back rather than
        // growing without bound.
        let mut slot: Option<SlotPermit> = None;
        // Room in the work channel, reserved before an operation is taken, so
        // handing one over never waits. The task driver's run loop explains why.
        let mut room: Option<mpsc::OwnedPermit<ActorWork>> = None;
        let (mut operations_closed, mut results_closed, mut work_closed) = (false, false, false);
        // The drain deadline, set once shutdown is asked for. The pollers
        // stop at once (they share the signal); operations already handed
        // over still have their results taken and reported until then.
        let mut draining: Option<tokio::time::Instant> = None;
        // Whether the actor service ended this driver's registration on
        // shutdown: if so, its open polls end at once, so the driver waits
        // for them and hands over what they brought.
        let mut deregistered = false;

        loop {
            tokio::select! {
                // The engine's ShutdownWorker covers workflow and task polls
                // only, so this driver ends its registration instead: the
                // actor service ends the polls made under it.
                _ = self.shutdown.changed(), if draining.is_none() => {
                    if *self.shutdown.borrow_and_update() {
                        tracing::info!(
                            outstanding = self.handed_at.len(),
                            grace_ms = self.completion_retry.shutdown_grace.as_millis() as u64,
                            "Actor driver shutdown requested; waiting for the results of the \
                             operations handed over"
                        );
                        draining = Some(
                            tokio::time::Instant::now() + self.completion_retry.shutdown_grace,
                        );
                        deregistered = self.deregister().await;
                    }
                }

                _ = tokio::time::sleep_until(draining.unwrap_or_else(tokio::time::Instant::now)),
                    if draining.is_some() =>
                {
                    tracing::warn!(
                        outstanding = self.handed_at.len(),
                        "Shutdown grace over; stopping the actor driver"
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

                // Receive operations from the pollers and hand them to the
                // language SDK.
                operation = self.operation_receiver.recv(),
                    if room.is_some() && !operations_closed =>
                {
                    match (operation, room.take()) {
                        (Some(operation), Some(room)) => {
                            let op_id = operation.operation_id.clone();
                            self.handed_at.insert(op_id.clone(), Instant::now());
                            if room.send(ActorWork { operation }).is_closed() {
                                self.handed_at.remove(&op_id);
                                drop(self.credits.give_back(op_id.as_bytes()));
                                tracing::error!(
                                    operation_id = %LogText(&op_id),
                                    "Failed to send actor work to language SDK"
                                );
                            } else {
                                self.operations_in_progress.fetch_add(1, Ordering::Relaxed);
                            }
                        }
                        _ => operations_closed = true,
                    }
                }

                // Receive results from the language SDK and report them.
                result = self.result_receiver.recv(), if slot.is_some() && !results_closed => {
                    match result {
                        Some(result) => {
                            let request = self.handle_actor_result(result);
                            // The operation's credit is given back once its
                            // report has been sent, or given up on: until
                            // then it is still this driver's work.
                            let credit = self.credits.give_back(request.operation_id.as_bytes());
                            let completer = completer.clone();
                            in_flight.spawn(
                                async move {
                                    completer.send_actor(request).await;
                                    drop(credit);
                                },
                                slot.take(),
                            );
                        }
                        None => results_closed = true,
                    }
                }

                _ = heartbeat_ticker.tick(), if self.config.enable_heartbeat => {
                    next_beat = tokio::time::Instant::now() + self.config.heartbeat_interval;
                    beat_retry = None;
                    // On the session, the session keeps the registration.
                    if !self.on_session() && !self.send_heartbeat(false).await {
                        beat_retry = retry_before(next_beat);
                    }
                }

                _ = tokio::time::sleep_until(beat_retry.unwrap_or_else(tokio::time::Instant::now)),
                    if beat_retry.is_some() =>
                {
                    beat_retry = None;
                    if !self.on_session() && !self.send_heartbeat(true).await {
                        beat_retry = retry_before(next_beat);
                    }
                }

                // Reap finished reports so the set does not grow without bound.
                Some(finished) = in_flight.join_next(), if !in_flight.is_empty() => {
                    in_flight.reaped(finished);
                }
            }

            if results_closed && (operations_closed || work_closed) {
                tracing::info!("All actor driver channels closed, shutting down");
                break;
            }

            // Drained: every operation handed over has been answered, and,
            // once the registration has ended, the polls it ended have
            // brought what they had.
            if draining.is_some()
                && (results_closed
                    || (self.handed_at.is_empty() && (operations_closed || !deregistered)))
            {
                tracing::info!("Actor driver drained");
                break;
            }
        }

        // Results already handed back are sent rather than dropped with the
        // channel, and reports still being retried get the shutdown grace.
        while let Ok(result) = self.result_receiver.try_recv() {
            let request = self.handle_actor_result(result);
            let credit = self.credits.give_back(request.operation_id.as_bytes());
            let completer = completer.clone();
            in_flight.spawn(
                async move {
                    completer.send_actor(request).await;
                    drop(credit);
                },
                None,
            );
        }
        // One grace covers the whole shutdown, draining included.
        let stop_by = draining
            .unwrap_or_else(|| tokio::time::Instant::now() + self.completion_retry.shutdown_grace);
        in_flight.finish(stop_by).await;

        tracing::info!("Actor driver stopped");
        Ok(())
    }

    /// Count an actor operation's result from the language SDK, and build
    /// the report to send for it.
    /// The report of an operation's result; a failure as
    /// [`failure_report`] gives it.
    fn handle_actor_result(&mut self, result: ActorWorkResult) -> CompleteActorOperationRequest {
        self.operations_in_progress.fetch_sub(1, Ordering::Relaxed);
        let duration_ms = self
            .handed_at
            .remove(&result.operation_id)
            .map_or(0, |handed| handed.elapsed().as_millis() as u64);
        let (output, status, error_message, error_code, error_type) = match result.result {
            Ok(output) => {
                self.operations_completed.fetch_add(1, Ordering::Relaxed);
                (
                    output,
                    ExecutionStatus::Success,
                    String::new(),
                    String::new(),
                    String::new(),
                )
            }
            Err(e) => {
                self.operations_failed.fetch_add(1, Ordering::Relaxed);
                let (message, error_code, error_type) = failure_report(&e);
                (
                    vec![],
                    ExecutionStatus::Error,
                    message,
                    error_code,
                    error_type,
                )
            }
        };
        CompleteActorOperationRequest {
            service_id: self.config.service_id.clone(),
            operation_id: result.operation_id,
            execution_id: result.execution_id,
            result: output,
            status: status as i32,
            error_message,
            error_code,
            error_type,
            duration_ms,
            ..Default::default()
        }
    }

    /// Attach the worker's credentials to an outbound request.
    ///
    /// Polling carries these headers already; reporting the outcome has to
    /// carry them too, or a server with authentication enabled answers
    /// Unauthenticated and the result is dropped.
    fn credentialed<T>(&self, body: T) -> tonic::Request<T> {
        crate::transport::credentials::credentialed_request(
            body,
            self.config.api_key.as_deref(),
            self.config.organization_id.as_deref(),
        )
    }

    /// Ends this driver's registration with the actor service, so the
    /// service ends its open polls and hands it nothing more. Whether it did:
    /// false with no registration, against a server that cannot end one, or
    /// when the notice fails or takes longer than [`DEREGISTER_TIMEOUT`].
    /// Whether the worker session carries this driver's work and keeps its
    /// registration: until the worker polls instead.
    fn on_session(&self) -> bool {
        self.config
            .session
            .as_ref()
            .is_some_and(|session| !session.has_fallen_back())
    }

    async fn deregister(&self) -> bool {
        let Some(registration_id) = self.registration.get() else {
            return false;
        };
        let request = DeregisterHandlersRequest {
            service_id: self.config.service_id.clone(),
            namespace: self.config.namespace.clone(),
            registration_id: registration_id.clone(),
            ..Default::default()
        };
        let notice = async {
            let (channel, _) = match self.channel_manager.connection(Breaker::Ignore).await {
                Ok(connected) => connected,
                Err(Unconnected::Failed(e)) => return Err(e),
                Err(Unconnected::CoolingOff(_)) => {
                    return Err(crate::Error::connection("the connection is cooling off"))
                }
            };
            let mut client = ActorServiceClient::new(channel);
            client
                .deregister_handlers(self.credentialed(request))
                .await
                .map_err(crate::wire::status::error)
        };
        match tokio::time::timeout(DEREGISTER_TIMEOUT, notice).await {
            Ok(Ok(response)) => {
                tracing::info!(
                    service_id = %LogText(&self.config.service_id),
                    registration_id = %LogText(&registration_id),
                    current = response.into_inner().ended,
                    "Actor handlers deregistered"
                );
                true
            }
            Ok(Err(e)) => {
                tracing::warn!(
                    service_id = %LogText(&self.config.service_id),
                    error = %LogText(&e),
                    "Could not deregister the actor handlers; stopping without it"
                );
                false
            }
            Err(_) => {
                tracing::warn!(
                    service_id = %LogText(&self.config.service_id),
                    "Deregistering the actor handlers took too long; stopping without it"
                );
                false
            }
        }
    }

    /// Send one heartbeat to the server, and pass on a re-registration
    /// request. Whether the server took it; a `retry` that is not taken is
    /// logged at debug level, since the first miss was already reported.
    async fn send_heartbeat(&self, retry: bool) -> bool {
        let in_progress = self.operations_in_progress.load(Ordering::Relaxed);
        let completed = self.operations_completed.load(Ordering::Relaxed);
        let failed = self.operations_failed.load(Ordering::Relaxed);

        let request = HeartbeatRequest {
            service_id: self.config.service_id.clone(),
            namespace: self.config.namespace.clone(),
            registration_id: self.registration.get().unwrap_or_default(),
            status: WorkerStatus::Healthy as i32,
            metrics: Some(WorkerMetrics {
                operations_in_progress: in_progress as u32,
                operations_completed: completed,
                operations_failed: failed,
                avg_duration_ms: 0.0,
                cpu_usage: 0.0,
                memory_usage_bytes: 0,
                ..Default::default()
            }),
            ..Default::default()
        };

        // A heartbeat that is not sent is tried again shortly, while the next
        // tick is further off (see `HEARTBEAT_RETRY`).
        let (channel, generation) = match self.channel_manager.connection(Breaker::Respect).await {
            Ok(connected) => connected,
            Err(e) => {
                if retry {
                    tracing::debug!(
                        service_id = %LogText(&self.config.service_id),
                        error = ?e,
                        "Heartbeat not sent again: channel not ready"
                    );
                } else {
                    tracing::warn!(
                        service_id = %LogText(&self.config.service_id),
                        error = ?e,
                        "Heartbeat not sent: channel not ready; trying again shortly"
                    );
                }
                return false;
            }
        };

        let result = {
            let mut client = ActorServiceClient::new(channel);
            client.heartbeat(self.credentialed(request)).await
        };

        match result {
            Ok(response) => {
                let response = response.into_inner();
                if response.re_register {
                    tracing::warn!(
                        service_id = %LogText(&self.config.service_id),
                        "Server requested re-registration"
                    );
                    let _ = self
                        .event_sender
                        .try_send(ActorDriverEvent::ReRegistrationRequired);
                }
                tracing::debug!(
                    service_id = %LogText(&self.config.service_id),
                    retry,
                    "Heartbeat sent"
                );
                true
            }
            Err(e) => {
                if retry {
                    tracing::debug!(
                        service_id = %LogText(&self.config.service_id),
                        error = %LogText(&e),
                        "Heartbeat failed again"
                    );
                } else {
                    tracing::error!(
                        service_id = %LogText(&self.config.service_id),
                        error = %LogText(&e),
                        "Heartbeat failed; trying again shortly"
                    );
                }
                // The connection is shared with the reports in flight, so,
                // as with them, the connection is blamed only when no server
                // answered at all.
                note_connection_failure(&self.channel_manager, &e, generation);
                false
            }
        }
    }
}

/// When to try a missed heartbeat again: [`HEARTBEAT_RETRY`] from now, unless
/// the next regular one, due at `next_beat`, comes first.
fn retry_before(next_beat: tokio::time::Instant) -> Option<tokio::time::Instant> {
    let at = tokio::time::Instant::now() + HEARTBEAT_RETRY;
    (at < next_beat).then_some(at)
}

/// What a failed operation reports: its message, code and type. A failure
/// the language SDK built as a [`TaskFailure`](crate::TaskFailure) gives its
/// own message and its type, as the type and, for engines and callers that
/// read only the code, as the code; any other error core's own code and no
/// type.
fn failure_report(error: &crate::Error) -> (String, String, String) {
    match error.task_failure() {
        Some(failure) => {
            let error_type = failure.error_type.clone().unwrap_or_default();
            (failure.message.clone(), error_type.clone(), error_type)
        }
        None => (
            error.to_string(),
            error.code().as_str().to_string(),
            String::new(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A handler's failure reaches the engine with its own message and type;
    /// core's own errors keep their code and name no type.
    #[test]
    fn a_failed_operation_reports_its_message_and_type() {
        let failure: crate::Error = crate::TaskFailure::new("card declined")
            .with_type("Declined")
            .into();
        let wrapped = crate::Error::WithContext {
            context: "charging".into(),
            source: Box::new(failure),
        };
        assert_eq!(
            failure_report(&wrapped),
            ("card declined".into(), "Declined".into(), "Declined".into())
        );
        let own = crate::Error::Serialization("bad input".into());
        assert_eq!(
            failure_report(&own),
            (own.to_string(), "INTERNAL".into(), String::new())
        );
    }

    #[test]
    fn test_actor_driver_config_default() {
        let config = ActorDriverConfig::default();
        assert_eq!(config.namespace, "default");
        assert_eq!(config.service_id, "default");
        assert_eq!(config.max_concurrent_executions, 100);
        assert_eq!(config.poller_count, 4);
        assert_eq!(config.poll_timeout, Duration::from_secs(30));
    }
}
