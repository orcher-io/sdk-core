//! The worker stream: one `WorkerSession.Open` stream per worker process,
//! on which the engine pushes work against the credits the worker grants.
//!
//! A host on [`Transport::Stream`] opens one session for its workflow, task
//! and actor drivers. Each driver's first poller then takes its work from the
//! session instead of polling: it grants the engine as many credits as it
//! holds from the driver's budget, and the engine pushes no more items than
//! that. The credits a poller holds and the credit the engine has are kept
//! equal, so the worker never holds more work than its budget allows, on
//! either transport. The rest of the driver (opening payloads, claims,
//! renewals) is the same for both.
//!
//! While the session is open, what the worker sends back (completions,
//! failures, releases, verdicts, task heartbeats) goes on it too, as
//! messages the engine answers by their request id ([`Session::call`]). The
//! engine hands them to the same handlers as the unary calls, so a report
//! is retried the same way whichever way it went: one whose stream ends
//! before it is answered is sent again, as the unary call when no stream is
//! open. A message the engine does not serve is answered `UNIMPLEMENTED`,
//! and goes as the unary call for the rest of that stream.
//!
//! The session's hello registers the worker's actor handlers, under the
//! session's own id: while it serves, the actor driver makes no
//! `RegisterHandlers`, heartbeat or `DeregisterHandlers` calls, and its
//! completions and state calls go on the session too.
//!
//! The engine also says on the session when a running task is to be
//! cancelled, as soon as the cancellation is recorded rather than on the
//! task's next heartbeat, and which runs it no longer routes here, whose
//! journals the worker then stops keeping.
//!
//! The worker falls back to polling when the engine does not serve sessions
//! (`UNIMPLEMENTED`), or when the stream keeps failing:
//! [`FAILURES_BEFORE_POLLING`] opens in a row that fail, or end within
//! [`SHORT_LIVED`]. While it polls it tries to open the stream again, the
//! first time after [`Connect::retry`] (kept between [`RETRY_AT_LEAST`]
//! and [`RETRY_AT_MOST`]) and then twice as long each time, up
//! to [`RETRY_AT_MOST`] (from the start for an engine that does not serve
//! sessions), with up to a fifth more at random so workers do not all try at
//! once. Once a stream opens it goes back to the stream: each poller ends
//! the poll it has open, so no work it brings is lost, and takes its work
//! from the session from then on. A stream that ends otherwise is opened again,
//! naming the session it had: within the engine's resume window the claims
//! of that session move to the new one, and what it pushed is still handed
//! out. Past the window the engine has released them, and the items pushed
//! on the old stream that were not yet taken are dropped. Either way the
//! credit the old stream was granted went with it, and is granted afresh.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{mpsc, oneshot, watch};

use crate::log_text::LogText;
use crate::observability::WireMetrics;
use crate::transport::TlsConfig;
use crate::wire::session::{
    self as wire, Activation, Hello, Inbound, Kind, OnSession, Opened, Operation, Outbound,
    Refused, Reply, Task, TaskPoll, WorkflowPoll,
};
use crate::worker::governor::Credit;
use crate::worker::metrics::WorkerMetrics;

/// How a worker receives its work from the engine.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum Transport {
    /// Each driver long-polls the engine for work. The default.
    #[default]
    Poll,
    /// One stream per worker process (`WorkerSession.Open`), on which the
    /// engine pushes work against the credits the worker grants. Falls back
    /// to polling when the engine does not serve it, or the stream keeps
    /// failing.
    Stream,
}

/// How many opens in a row may fail before the worker polls instead.
pub(crate) const FAILURES_BEFORE_POLLING: u32 = 3;

/// A stream that ends sooner than this after it opened counts as a failed
/// open.
pub(crate) const SHORT_LIVED: Duration = Duration::from_secs(10);

/// The longest the worker waits between tries to open the stream again
/// while it polls.
pub(crate) const RETRY_AT_MOST: Duration = Duration::from_secs(300);

/// The shortest first wait before the worker tries the stream again: a
/// shorter one, zero above all, would try it without pause while the engine
/// is down.
pub(crate) const RETRY_AT_LEAST: Duration = Duration::from_secs(1);

/// The first wait before the stream is tried again, for a configured
/// `retry`: kept between [`RETRY_AT_LEAST`] and [`RETRY_AT_MOST`].
pub(crate) fn first_retry(retry: Duration) -> Duration {
    retry.clamp(RETRY_AT_LEAST, RETRY_AT_MOST)
}

/// `wait` and up to a fifth more, at random.
fn with_jitter(wait: Duration) -> Duration {
    use rand::Rng;
    let fifth = wait / 5;
    wait + fifth.mul_f64(rand::thread_rng().gen_range(0.0..1.0))
}

/// How often to ping when the engine names no keepalive interval.
const DEFAULT_KEEPALIVE: Duration = Duration::from_secs(30);

/// Where the session connects, and with which credentials.
#[derive(Clone)]
pub(crate) struct Connect {
    pub(crate) server_url: String,
    pub(crate) tls: Option<TlsConfig>,
    pub(crate) connect_timeout: Duration,
    pub(crate) api_key: Option<String>,
    pub(crate) organization_id: Option<String>,
    pub(crate) max_message_bytes: usize,
    pub(crate) wire: Arc<WireMetrics>,
    /// How long after falling back to polling the worker first tries to
    /// open the stream again.
    pub(crate) retry: Duration,
}

/// Which open stream an item came on, and whether one is open now.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Link {
    /// Counts the streams opened; 0 before the first.
    pub(crate) generation: u64,
    /// Whether a stream is open now.
    pub(crate) up: bool,
    /// Counts the sessions: a stream that resumed the one before keeps its
    /// number, and what was pushed on that one is still the worker's.
    pub(crate) lineage: u64,
}

/// Items of one kind, pushed by the engine, with the stream they came on.
struct Route<T> {
    sender: mpsc::UnboundedSender<(u64, T)>,
    receiver: Mutex<Option<mpsc::UnboundedReceiver<(u64, T)>>>,
}

impl<T> Route<T> {
    fn new() -> Self {
        let (sender, receiver) = mpsc::unbounded_channel();
        Self {
            sender,
            receiver: Mutex::new(Some(receiver)),
        }
    }

    fn take(&self) -> Option<mpsc::UnboundedReceiver<(u64, T)>> {
        self.receiver
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
    }
}

/// What the drivers' pollers declare of themselves, for the hello.
#[derive(Default)]
struct Declared {
    workflows: Option<WorkflowPoll>,
    tasks: Option<TaskPoll>,
}

/// The messages sent on the open stream that wait for their answer.
#[derive(Default)]
struct Calls {
    /// Who the session speaks for: messages from anyone else go as their
    /// unary calls.
    caller: Option<(String, String)>,
    next_id: u64,
    waiting: HashMap<u64, oneshot::Sender<Reply>>,
    /// The messages the engine answered `UNIMPLEMENTED` on the open stream.
    unserved: HashSet<&'static str>,
}

/// How a message sent on the session ended.
#[derive(Debug)]
pub(crate) enum Sent<A> {
    /// The engine answered it.
    Answered(A),
    /// The engine refused it, or no answer came: as the unary call would
    /// have failed.
    Failed(tonic::Status),
    /// It was not sent on the session: send it as the unary call.
    Unary,
}

/// What stops a task the engine asks to cancel, by its token; true when it
/// was running here.
type CancelTask = Box<dyn Fn(&[u8]) -> bool + Send + Sync>;

/// The tokens of the tasks the task driver has started and not yet seen
/// reported.
type StartedTasks = Box<dyn Fn() -> Vec<Vec<u8>> + Send + Sync>;

/// One worker process's session with the engine.
pub(crate) struct Session {
    /// Where messages for the open stream go; `None` while none is open.
    out: Mutex<Option<mpsc::UnboundedSender<Outbound>>>,
    link: watch::Sender<Link>,
    fallen_back: watch::Sender<bool>,
    stopping: watch::Sender<bool>,
    /// How the engine answered the first hello: `None` until it has, then
    /// the refusal of a hello the engine turned away, if it did.
    first_answer: watch::Sender<Option<Option<String>>>,
    activations: Route<Activation>,
    tasks: Route<Task>,
    operations: Route<Operation>,
    declared: Mutex<Declared>,
    calls: Mutex<Calls>,
    cancel_task: Mutex<Option<CancelTask>>,
    /// The tasks pushed on a stream and not yet started by the task driver,
    /// by token.
    pushed_tasks: Mutex<std::collections::HashSet<Vec<u8>>>,
    started_tasks: Mutex<Option<StartedTasks>>,
    /// The activations pushed on a stream whose answer the engine has not
    /// yet acknowledged: activation token to the run's execution id.
    held_activations: Mutex<HashMap<Vec<u8>, String>>,
}

impl std::fmt::Debug for Session {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Session")
            .field("link", &*self.link.borrow())
            .field("fallen_back", &*self.fallen_back.borrow())
            .finish()
    }
}

impl Session {
    /// A session not yet open: the drivers take their sources from it, and
    /// [`start`](Self::start) opens it once they have.
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            out: Mutex::new(None),
            link: watch::Sender::new(Link::default()),
            fallen_back: watch::Sender::new(false),
            stopping: watch::Sender::new(false),
            first_answer: watch::Sender::new(None),
            activations: Route::new(),
            tasks: Route::new(),
            operations: Route::new(),
            declared: Mutex::new(Declared::default()),
            calls: Mutex::new(Calls::default()),
            cancel_task: Mutex::new(None),
            pushed_tasks: Mutex::new(std::collections::HashSet::new()),
            started_tasks: Mutex::new(None),
            held_activations: Mutex::new(HashMap::new()),
        })
    }

    /// Whether the worker polls instead, until a stream opens again.
    pub(crate) fn has_fallen_back(&self) -> bool {
        *self.fallen_back.borrow()
    }

    /// Resolves once the worker polls instead.
    pub(crate) async fn fell_back(&self) {
        let mut fallen_back = self.fallen_back.subscribe();
        // The sender lives as long as `self`.
        let _ = fallen_back.wait_for(|fallen| *fallen).await;
    }

    /// Resolves once the worker, having fallen back to polling, is on a
    /// stream again.
    pub(crate) async fn back_on_stream(&self) {
        let mut fallen_back = self.fallen_back.subscribe();
        let _ = fallen_back.wait_for(|fallen| !*fallen).await;
    }

    fn fall_back(&self) {
        *self.out.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.link.send_modify(|link| link.up = false);
        self.fallen_back.send_replace(true);
    }

    /// Send `message` on the open stream. False when none is open.
    fn send(&self, message: Outbound) -> bool {
        let out = self.out.lock().unwrap_or_else(|e| e.into_inner());
        out.as_ref().is_some_and(|out| out.send(message).is_ok())
    }

    /// Send `request` on the open stream and wait up to `timeout` for the
    /// engine's answer. `request` is made only when it is sent: not when no
    /// stream is open, the engine does not serve it, or it is not from the
    /// `namespace` and `identity` the session speaks for, when it goes as
    /// the unary call instead.
    pub(crate) async fn call<R: OnSession>(
        &self,
        namespace: &str,
        identity: &str,
        request: impl FnOnce() -> R,
        timeout: Duration,
    ) -> Sent<R::Answer> {
        if !self.link.borrow().up {
            return Sent::Unary;
        }
        let (request_id, answered) = {
            let mut calls = self.calls.lock().unwrap_or_else(|e| e.into_inner());
            let ours = calls
                .caller
                .as_ref()
                .is_some_and(|(ns, id)| ns == namespace && id == identity);
            if !ours || calls.unserved.contains(R::NAME) {
                return Sent::Unary;
            }
            calls.next_id += 1;
            let request_id = calls.next_id;
            let (answer, answered) = oneshot::channel();
            calls.waiting.insert(request_id, answer);
            (request_id, answered)
        };
        let message = Outbound::Request {
            request_id,
            message: Box::new(request().message()),
        };
        if !self.send(message) {
            self.forget_call(request_id);
            return Sent::Unary;
        }
        let reply = match tokio::time::timeout(timeout, answered).await {
            Ok(Ok(reply)) => reply,
            // Dropped when the stream ended: whether the engine applied it
            // is unknown, as for a unary call cut off.
            Ok(Err(_)) => {
                return Sent::Failed(tonic::Status::unavailable(
                    "the worker session ended before the engine answered",
                ));
            }
            Err(_) => {
                self.forget_call(request_id);
                return Sent::Failed(tonic::Status::deadline_exceeded(
                    "the engine did not answer on the worker session in time",
                ));
            }
        };
        match reply.answer::<R>() {
            Ok(answer) => Sent::Answered(answer),
            Err(status) if status.code() == tonic::Code::Unimplemented => {
                tracing::info!(
                    message = R::NAME,
                    "The engine does not take this message on the worker session; \
                     sending it as its own call instead"
                );
                self.calls
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .unserved
                    .insert(R::NAME);
                Sent::Unary
            }
            Err(status) => Sent::Failed(status),
        }
    }

    fn forget_call(&self, request_id: u64) {
        self.calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .waiting
            .remove(&request_id);
    }

    /// Have `cancel` stop the tasks the engine asks to cancel on the
    /// session.
    pub(crate) fn on_task_cancel(&self, cancel: impl Fn(&[u8]) -> bool + Send + Sync + 'static) {
        *self.cancel_task.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(cancel));
    }

    /// Have `started` list the tasks the task driver has started and not yet
    /// seen reported, for the engine when a stream carries on from one that
    /// ended.
    pub(crate) fn on_held_tasks(&self, started: impl Fn() -> Vec<Vec<u8>> + Send + Sync + 'static) {
        *self.started_tasks.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(started));
    }

    /// The task driver has started the task with `token`: it is listed as
    /// started from here on, not as pushed.
    pub(crate) fn task_started(&self, token: &[u8]) {
        self.pushed_tasks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(token);
    }

    /// The workflow driver has the engine's answer to the activation `token`
    /// names, or has handed it back or given up on it: it is held no longer.
    pub(crate) fn activation_done(&self, token: &[u8]) {
        self.held_activations
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(token);
    }

    /// The runs whose current activation this worker holds. `None` when no
    /// workflow driver takes activations here.
    fn held_activations(&self) -> Option<Vec<String>> {
        self.declared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .workflows
            .as_ref()?;
        let held = self
            .held_activations
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let runs: std::collections::BTreeSet<&String> = held.values().collect();
        Some(runs.into_iter().cloned().collect())
    }

    /// Every task this worker holds: pushed and not yet started, or started
    /// and not yet reported. `None` when no task driver takes tasks here.
    fn held_tasks(&self) -> Option<Vec<Vec<u8>>> {
        let started = self.started_tasks.lock().unwrap_or_else(|e| e.into_inner());
        let started = started.as_ref()?;
        let mut held: std::collections::HashSet<Vec<u8>> = started().into_iter().collect();
        held.extend(
            self.pushed_tasks
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .cloned(),
        );
        Some(held.into_iter().collect())
    }

    /// The source the workflow driver's first poller takes activations
    /// from; `request` is the poll it would otherwise make, which says what
    /// it does with them. `None` if taken already.
    pub(crate) fn activations(
        self: &Arc<Self>,
        request: &WorkflowPoll,
        shutdown: watch::Receiver<bool>,
    ) -> Option<StreamSource<Activation>> {
        let inbox = self.activations.take()?;
        self.declared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .workflows = Some(request.clone());
        Some(StreamSource::new(
            Arc::clone(self),
            Kind::Activation,
            wire::workflow_queue(request).to_string(),
            inbox,
            shutdown,
        ))
    }

    /// The source the task driver's first poller takes tasks from; see
    /// [`activations`](Self::activations).
    pub(crate) fn tasks(
        self: &Arc<Self>,
        request: &TaskPoll,
        shutdown: watch::Receiver<bool>,
    ) -> Option<StreamSource<Task>> {
        let inbox = self.tasks.take()?;
        self.declared
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .tasks = Some(request.clone());
        let mut source = StreamSource::new(
            Arc::clone(self),
            Kind::Task,
            wire::task_queue(request).to_string(),
            inbox,
            shutdown,
        );
        source.hand_back = Some(|task| wire::release_task(task, "worker shutting down"));
        Some(source)
    }

    /// The source the actor driver's first poller takes operations from;
    /// `None` if taken already. The hello registers the actor handlers.
    pub(crate) fn actor_operations(
        self: &Arc<Self>,
        shutdown: watch::Receiver<bool>,
    ) -> Option<StreamSource<Operation>> {
        let inbox = self.operations.take()?;
        let mut source = StreamSource::new(
            Arc::clone(self),
            Kind::ActorOperation,
            String::new(),
            inbox,
            shutdown,
        );
        source.hand_back =
            Some(|operation| wire::release_actor_operation(operation, "worker shutting down"));
        Some(source)
    }

    /// The hello for `base` (who the worker is and what it runs), with what
    /// the drivers' polls would say of what they do with their work.
    pub(crate) fn hello(&self, base: Hello) -> Hello {
        let declared = self.declared.lock().unwrap_or_else(|e| e.into_inner());
        wire::hello(base, declared.workflows.as_ref(), declared.tasks.as_ref())
    }

    /// Waits up to `within` for the engine's answer to the first hello.
    ///
    /// # Errors
    ///
    /// The refusal of a hello the engine turned away, such as for actor
    /// handlers that give an operation another mode than a live service
    /// does. Any other answer, or none in time, is `Ok`: the session keeps
    /// trying, and the worker polls meanwhile.
    pub(crate) async fn first_answer(&self, within: Duration) -> crate::Result<()> {
        let mut answer = self.first_answer.subscribe();
        let refusal = match tokio::time::timeout(within, answer.wait_for(Option::is_some)).await {
            Ok(Ok(answer)) => answer.clone().flatten(),
            _ => None,
        };
        refusal.map_or(Ok(()), |refusal| Err(crate::Error::Configuration(refusal)))
    }

    /// Open the session and keep it open until [`close`](Self::close), or
    /// until the worker falls back to polling. `load` is reported every
    /// `load_every`.
    pub(crate) fn start(
        self: &Arc<Self>,
        connect: Connect,
        hello: Hello,
        load: Option<(Arc<WorkerMetrics>, Duration)>,
    ) -> tokio::task::JoinHandle<()> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).caller =
            Some((hello.namespace.clone(), hello.identity.clone()));
        let session = Arc::clone(self);
        tokio::spawn(async move { session.run(connect, hello, load).await })
    }

    /// Tell the engine the worker is shutting down, and end the stream.
    /// Call once the drivers have stopped.
    pub(crate) fn close(&self) {
        self.stopping.send_replace(true);
        self.send(Outbound::Drain {
            reason: "shutdown".to_string(),
        });
        self.ended();
    }

    /// The open stream ended, or is being closed: nothing more goes on it,
    /// and what waits for an answer on it is answered as cut off.
    fn ended(&self) {
        *self.out.lock().unwrap_or_else(|e| e.into_inner()) = None;
        self.link.send_modify(|link| link.up = false);
        let mut calls = self.calls.lock().unwrap_or_else(|e| e.into_inner());
        calls.waiting.clear();
        calls.unserved.clear();
    }

    async fn run(
        self: Arc<Self>,
        connect: Connect,
        hello: Hello,
        load: Option<(Arc<WorkerMetrics>, Duration)>,
    ) {
        let mut stopping = self.stopping.subscribe();
        let mut failures = 0u32;
        // While the worker polls: how long until it tries the stream again.
        let mut retry: Option<Duration> = None;
        // The wait before the stream last opened again from polling, so a
        // stream that keeps opening and failing is tried less often each
        // time; forgotten once a stream lasts.
        let mut last_retry: Option<Duration> = None;
        // The session to resume, once one has been open.
        let mut previous: Option<String> = None;
        loop {
            if *stopping.borrow() {
                return;
            }
            let hello = Hello {
                resume_session_id: previous.clone().unwrap_or_default(),
                ..hello.clone()
            };
            let opened = tokio::select! {
                opened = wire::open(&connect, &hello) => opened,
                _ = stopping.wait_for(|stop| *stop) => return,
            };
            self.first_answer.send_if_modified(|first| {
                if first.is_some() {
                    return false;
                }
                *first = Some(match &opened {
                    Err(Refused::Rejected(error)) => Some(error.to_string()),
                    _ => None,
                });
                true
            });
            match opened {
                Ok(Opened {
                    out,
                    inbound,
                    session_id,
                    resumed,
                    keepalive,
                }) => {
                    if let Some(wait) = retry.take() {
                        last_retry = Some(wait);
                        tracing::info!(
                            "The worker session opened again: the worker takes its work \
                             from it once each poller's open poll ends"
                        );
                    }
                    let before = *self.link.borrow();
                    let generation = before.generation + 1;
                    let resumed = resumed && previous.is_some();
                    let lineage = if resumed {
                        before.lineage
                    } else {
                        before.lineage + 1
                    };
                    if !resumed {
                        // What the stream before pushed and the task driver
                        // has not started is dropped with it.
                        self.pushed_tasks
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clear();
                        self.held_activations
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .clear();
                    }
                    // Told before any credit is granted on this stream, so a
                    // task the engine started for this worker and lost on
                    // the way is offered again at once, not after its
                    // timeout. Not on the first stream: nothing was held
                    // before it.
                    if previous.is_some() {
                        let tasks = self.held_tasks();
                        let activations = self.held_activations();
                        if tasks.is_some() || activations.is_some() {
                            let _ = out.send(Outbound::Holding { tasks, activations });
                        }
                    }
                    *self.out.lock().unwrap_or_else(|e| e.into_inner()) = Some(out);
                    self.link.send_replace(Link {
                        generation,
                        up: true,
                        lineage,
                    });
                    self.fallen_back.send_replace(false);
                    if resumed {
                        tracing::info!(
                            session_id = %LogText(&session_id),
                            "Worker session resumed: the work it held carries on"
                        );
                    } else {
                        if previous.is_some() {
                            tracing::info!(
                                "The earlier worker session could not be resumed; \
                                 the work it was pushed and not yet taken is dropped"
                            );
                        }
                        tracing::info!(
                            session_id = %LogText(&session_id),
                            "Worker session open: the engine pushes work on it"
                        );
                    }
                    previous = Some(session_id);
                    let opened_at = Instant::now();
                    self.serve(inbound, keepalive, lineage, load.as_ref()).await;
                    self.ended();
                    if *stopping.borrow() {
                        return;
                    }
                    if opened_at.elapsed() < SHORT_LIVED {
                        failures += 1;
                    } else {
                        failures = 0;
                        last_retry = None;
                    }
                }
                Err(Refused::Unimplemented) => {
                    if retry.is_none() {
                        tracing::info!(
                            "The engine does not serve worker sessions; the worker polls for \
                             its work, and tries the stream again now and then"
                        );
                    }
                    self.fall_back();
                    // An engine that serves no sessions now is unlikely to
                    // soon: try again seldom.
                    retry = Some(retry.map_or(RETRY_AT_MOST, |wait| (wait * 2).min(RETRY_AT_MOST)));
                    failures = 0;
                    previous = None;
                }
                Err(Refused::Rejected(error)) => {
                    // A mistake in the hello, which only a change to the
                    // handlers or to the other service mends: poll, and try
                    // the stream again seldom.
                    tracing::error!(error = %LogText(&error), "The engine refused the worker session");
                    self.fall_back();
                    retry = Some(retry.map_or(first_retry(connect.retry), |wait| {
                        (wait * 2).min(RETRY_AT_MOST)
                    }));
                    failures = 0;
                    previous = None;
                }
                Err(Refused::Failed(error)) => {
                    if retry.is_some() {
                        tracing::debug!(error = %LogText(&error), "The worker session could not be opened again");
                        retry = retry.map(|wait| (wait * 2).min(RETRY_AT_MOST));
                    } else {
                        tracing::warn!(error = %LogText(&error), "The worker session could not be opened");
                        failures += 1;
                    }
                }
            }
            if retry.is_none() && failures >= FAILURES_BEFORE_POLLING {
                tracing::warn!(
                    failures,
                    "The worker session keeps failing; the worker polls for its work until \
                     it opens again"
                );
                self.fall_back();
                retry = Some(last_retry.map_or(first_retry(connect.retry), |wait| {
                    (wait * 2).min(RETRY_AT_MOST)
                }));
                failures = 0;
                // Past the engine's resume window by the time it opens
                // again: what the old session held is the engine's.
                previous = None;
            }
            let backoff = match retry {
                Some(wait) => with_jitter(wait),
                None => Duration::from_millis(500 << failures.min(4)),
            };
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = stopping.wait_for(|stop| *stop) => return,
            }
        }
    }

    /// Route what arrives on an open stream until it ends, pinging and
    /// reporting load meanwhile.
    async fn serve(
        &self,
        mut inbound: wire::Incoming,
        keepalive: Option<Duration>,
        lineage: u64,
        load: Option<&(Arc<WorkerMetrics>, Duration)>,
    ) {
        let keepalive = keepalive.unwrap_or(DEFAULT_KEEPALIVE);
        let mut ping = tokio::time::interval_at(tokio::time::Instant::now() + keepalive, keepalive);
        let load_every = load.map_or(Duration::from_secs(3600), |(_, every)| *every);
        let mut report = tokio::time::interval(load_every.max(Duration::from_secs(1)));
        let mut nonce = 0u64;
        loop {
            tokio::select! {
                message = inbound.next() => match message {
                    Ok(Some(message)) => {
                        if !self.route(message, lineage) {
                            return;
                        }
                    }
                    Ok(None) => {
                        tracing::info!("The engine ended the worker session");
                        return;
                    }
                    Err(error) => {
                        tracing::warn!(error = %LogText(&error), "The worker session failed");
                        return;
                    }
                },
                _ = ping.tick() => {
                    nonce += 1;
                    self.send(Outbound::Ping { nonce });
                }
                _ = report.tick(), if load.is_some() => {
                    if let Some((metrics, _)) = load {
                        self.send(Outbound::Load(metrics.snapshot()));
                    }
                }
            }
        }
    }

    /// Hand `message` to whoever takes it. False when the stream is to end.
    fn route(&self, message: Inbound, lineage: u64) -> bool {
        match message {
            Inbound::Activation(activation) => {
                // Held from the moment it arrives until its answer is
                // acknowledged: the engine has claimed it for this worker.
                // Its token is the one its answer names.
                if !activation.stream_entry_id.is_empty() {
                    self.held_activations
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(
                            activation.stream_entry_id.clone().into_bytes(),
                            activation.execution_id.clone(),
                        );
                }
                let _ = self.activations.sender.send((lineage, *activation));
            }
            Inbound::Task(task) => {
                // Held from the moment it arrives: the engine has started it
                // under this worker.
                if !task.task_token.is_empty() {
                    self.pushed_tasks
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .insert(task.task_token.clone());
                }
                let _ = self.tasks.sender.send((lineage, *task));
            }
            Inbound::ActorOperation(operation) => {
                let _ = self.operations.sender.send((lineage, *operation));
            }
            Inbound::Reply(reply) => {
                let waiting = self
                    .calls
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .waiting
                    .remove(&reply.request_id());
                match waiting {
                    Some(answer) => {
                        let _ = answer.send(reply);
                    }
                    None => tracing::debug!("A reply on the worker session that nothing waits for"),
                }
            }
            Inbound::CancelTask(token) => {
                let cancel = self.cancel_task.lock().unwrap_or_else(|e| e.into_inner());
                let stopped = cancel.as_ref().is_some_and(|cancel| cancel(&token));
                if !stopped {
                    tracing::debug!("The engine asked to cancel a task this worker is not running");
                }
            }
            Inbound::CancelActorOperation(operation_id) => {
                // Not yet sent by the engine; a cancelled operation is
                // stopped as a polled one is.
                tracing::debug!(
                    operation_id = %LogText(&operation_id),
                    "The engine asked on the worker session to cancel an actor operation"
                );
            }
            Inbound::Evict { runs, instances } => {
                // Their next activation, wherever it lands, carries the
                // whole journal: what is kept of it here is of no use.
                if let Some(histories) = crate::wire::history::RunHistories::of_process_if_any() {
                    for run in &runs {
                        histories.forget(run);
                    }
                }
                tracing::debug!(
                    runs = runs.len(),
                    instances,
                    "The engine no longer routes these runs to this worker"
                );
            }
            Inbound::Drain => {
                // The engine is shutting down, or moving the session: end
                // this stream and open another.
                tracing::info!("The engine asked the worker session to move; reopening it");
                return false;
            }
            Inbound::Other => {}
        }
        true
    }
}

/// What a workflow source asks the engine to restrict its pushes to, as a
/// poll's `only_held_runs` does.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Scope {
    /// Push only runs this worker holds.
    pub(crate) held_runs_only: bool,
    /// With `held_runs_only`: also a run whose journal has at most this
    /// many entries.
    pub(crate) or_journal_up_to: u32,
    /// The runs held.
    pub(crate) runs: Vec<String>,
}

/// A driver's work, pushed on the session: what its first poller takes
/// instead of polling.
///
/// It holds the credits the poller hands it, and grants the engine exactly
/// as many: each item the engine pushes uses one, which [`next`](Self::next)
/// hands back paired with the item.
pub(crate) struct StreamSource<T> {
    session: Arc<Session>,
    kind: Kind,
    task_queue: String,
    inbox: mpsc::UnboundedReceiver<(u64, T)>,
    link: watch::Receiver<Link>,
    shutdown: watch::Receiver<bool>,
    /// The credits held for items not yet pushed.
    stash: Vec<Credit>,
    /// The credit the engine has from this source on the open stream.
    granted: u32,
    /// The stream `granted` was granted on.
    generation: u64,
    /// What the engine was last told to restrict pushes to on that stream.
    told: Scope,
    /// Whether the engine has been told the runs held on that stream.
    told_held: bool,
    /// How an item pushed and never taken is handed back when the source
    /// goes, if it can be.
    hand_back: Option<fn(&T) -> Outbound>,
}

impl<T> std::fmt::Debug for StreamSource<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamSource")
            .field("kind", &self.kind)
            .field("task_queue", &self.task_queue)
            .field("stashed", &self.stash.len())
            .field("granted", &self.granted)
            .finish()
    }
}

impl<T> StreamSource<T> {
    fn new(
        session: Arc<Session>,
        kind: Kind,
        task_queue: String,
        inbox: mpsc::UnboundedReceiver<(u64, T)>,
        shutdown: watch::Receiver<bool>,
    ) -> Self {
        let link = session.link.subscribe();
        Self {
            session,
            kind,
            task_queue,
            inbox,
            link,
            shutdown,
            stash: Vec::new(),
            granted: 0,
            generation: 0,
            told: Scope::default(),
            told_held: false,
            hand_back: None,
        }
    }

    /// The credits held for items not yet pushed.
    pub(crate) fn stashed(&self) -> usize {
        self.stash.len()
    }

    /// Give back the credits held for items not yet pushed, as when the
    /// worker polls instead: they are the poller's again, for its polls.
    /// What the engine pushed on the stream before is still taken by the
    /// next [`next`](Self::next) on a stream that resumed it.
    pub(crate) fn release(&mut self) {
        self.stash.clear();
        self.granted = 0;
    }

    /// The items pushed within `wait`, each with the credit it used, after
    /// granting the engine the credits in `in_hand` too. Returns at once
    /// with what has arrived; empty when nothing did, or the stream or the
    /// worker stopped meanwhile. `scope` restricts what the engine pushes,
    /// for workflow activations.
    pub(crate) async fn next(
        &mut self,
        in_hand: Vec<Credit>,
        wait: Duration,
        scope: Scope,
    ) -> Vec<(T, Option<Credit>)> {
        self.stash.extend(in_hand);
        let link = *self.link.borrow_and_update();
        let mut pushed = Vec::new();
        if link.generation != self.generation {
            // A new stream: the engine has no credit from this source on it.
            // What the stream before pushed is all here by now; what a
            // resumed session still owns is taken before granting afresh,
            // so its credits are not granted a second time.
            self.generation = link.generation;
            self.granted = 0;
            self.told = Scope::default();
            self.told_held = false;
            while let Ok((lineage, item)) = self.inbox.try_recv() {
                if lineage == link.lineage {
                    pushed.push((item, self.stash.pop()));
                } else {
                    dropped(&self.task_queue);
                }
            }
        }
        if link.up {
            self.tell(scope);
        }
        if !pushed.is_empty() || *self.shutdown.borrow() {
            return pushed;
        }

        let first = tokio::select! {
            biased;
            item = self.inbox.recv() => item,
            _ = tokio::time::sleep(wait) => None,
            _ = self.link.changed() => None,
            _ = self.shutdown.changed() => None,
        };
        let lineage = self.link.borrow().lineage;
        for (pushed_on, item) in first
            .into_iter()
            .chain(std::iter::from_fn(|| self.inbox.try_recv().ok()))
        {
            if pushed_on != lineage {
                dropped(&self.task_queue);
                continue;
            }
            self.granted = self.granted.saturating_sub(1);
            pushed.push((item, self.stash.pop()));
        }
        pushed
    }

    /// Bring the engine's credit and restriction up to what this source
    /// holds and wants.
    fn tell(&mut self, scope: Scope) {
        let scope = if self.kind == Kind::Activation {
            scope
        } else {
            Scope::default()
        };
        // Once on each stream, so a resumed session's runs are restated
        // whole, and whenever they change.
        let held_changed = !self.told_held || scope.runs != self.told.runs;
        if self.kind == Kind::Activation && held_changed {
            let held = Outbound::Held {
                runs: scope.runs.clone(),
            };
            if !self.session.send(held) {
                return;
            }
            self.told.runs = scope.runs.clone();
            self.told_held = true;
        }
        let holding = u32::try_from(self.stash.len()).unwrap_or(u32::MAX);
        let grant = holding.saturating_sub(self.granted);
        let restricted = (scope.held_runs_only, scope.or_journal_up_to)
            != (self.told.held_runs_only, self.told.or_journal_up_to);
        if grant == 0 && !restricted {
            return;
        }
        let sent = self.session.send(Outbound::Credit {
            kind: self.kind,
            task_queue: self.task_queue.clone(),
            grant,
            withdraw: 0,
            held_runs_only: scope.held_runs_only,
            or_journal_up_to: if scope.held_runs_only {
                scope.or_journal_up_to
            } else {
                0
            },
        });
        if sent {
            self.granted += grant;
            self.told.held_runs_only = scope.held_runs_only;
            self.told.or_journal_up_to = scope.or_journal_up_to;
        }
    }
}

/// An item pushed on a session that was not resumed: its claim went with
/// that session, and the engine gives the item to whoever has credit once
/// the claim is released.
fn dropped(task_queue: &str) {
    tracing::debug!(
        task_queue = %LogText(&task_queue),
        "Dropping an item pushed on a worker session that ended"
    );
}

impl<T> Drop for StreamSource<T> {
    /// Hand back what was pushed and never taken, and take back the credit
    /// not used, so the engine pushes nothing more for the credits this
    /// source gives back to the budget as it goes.
    fn drop(&mut self) {
        let link = *self.link.borrow();
        if !link.up || link.generation != self.generation {
            return;
        }
        while let Ok((lineage, item)) = self.inbox.try_recv() {
            // Its credit is used, not still granted.
            self.granted = self.granted.saturating_sub(1);
            if lineage != link.lineage {
                continue;
            }
            if let Some(hand_back) = self.hand_back {
                self.session.send(hand_back(&item));
            }
        }
        if self.granted == 0 {
            return;
        }
        self.session.send(Outbound::Credit {
            kind: self.kind,
            task_queue: self.task_queue.clone(),
            grant: 0,
            withdraw: self.granted,
            held_runs_only: self.told.held_runs_only,
            or_journal_up_to: self.told.or_journal_up_to,
        });
    }
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod tests;
