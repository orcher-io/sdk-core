// The host returns orcher-sdk-core's `Error`, which allows this lint for the
// same reason: a rich error is worth its size on paths that are not hot.
#![allow(clippy::result_large_err)]

//! # ORCHER worker host
//!
//! One worker's plumbing, written once: building core's drivers from one
//! configuration, running the worker's lifecycle, and registering and
//! deregistering it. Every language SDK runs its workers on it; the Python and
//! TypeScript native modules are bindings over it. Before it, each of the
//! three did this itself, with different bugs.
//!
//! The design is `docs/worker-host.md` in the sdk-core repository. The host
//! hands work to the language by pull, as encoded protocol messages
//! ([`EncodedHost`]): the language asks for the next piece of work when it has
//! room to run one, and returns its outcome. Workflow activations cross as the
//! kernel protocol's messages ([`EncodedHost::next_activation`]), tasks and
//! actor operations as the host protocol's ([`EncodedHost::next_task`],
//! [`EncodedHost::next_actor_operation`]). Sessions are run by the host
//! itself: the built-in session tasks never reach the language. The actors'
//! state is read and written through the host, on its connection, with the
//! worker's credentials.

mod actors;
pub mod config;
mod encoded;
pub(crate) mod sessions;
mod tasks;
mod workflows;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::observability::{WireMetrics, WireMetricsSnapshot};
use crate::proto::host::v1::{
    stream_append, ActorOperation, ActorResult, HeartbeatAnswer, StreamAppend, StreamAppended,
    TaskAssignment, TaskOutcome,
};
use crate::proto::kernel::v1::{Payload, RunActivation, RunActivationResult};
use crate::worker::drivers::registration::DEREGISTER_TIMEOUT;
use crate::worker::governor::{self, SharedBudget};
use crate::worker::{
    ActorDriver, NeededDrivers, ShutdownHandle, TaskDriver, WorkerMetrics,
    WorkerRegistrationDriver, WorkflowDriver,
};
use crate::{Error, Result};
use tokio::task::JoinHandle;

use crate::log_text::LogText;
pub use crate::worker::session::Transport;
pub use actors::{ActorHandler, StateScope, StateValue};
pub use config::{HostConfig, WorkBudget};
pub use encoded::EncodedHost;
pub use governor::{LanguagePressure, PressureLimits};

/// How long a driver has to stop past the shutdown grace and the release
/// margin, before it is aborted.
pub const DRIVER_STOP_TIMEOUT: Duration = Duration::from_secs(2);

/// What the worker runs: the workflow, task and actor types it registered.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Registrations {
    /// Registered workflow types.
    pub workflow_types: Vec<String>,
    /// Registered task types, not counting the built-in session tasks.
    pub task_types: Vec<String>,
    /// Registered actor types.
    pub actor_types: Vec<String>,
    /// The operations the worker runs for its actor types; every actor type
    /// needs at least one.
    pub actor_handlers: Vec<ActorHandler>,
}

impl Registrations {
    /// The worker registered these workflow, task and actor types.
    pub fn new(
        workflow_types: impl IntoIterator<Item = impl Into<String>>,
        task_types: impl IntoIterator<Item = impl Into<String>>,
        actor_types: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            workflow_types: workflow_types.into_iter().map(Into::into).collect(),
            task_types: task_types.into_iter().map(Into::into).collect(),
            actor_types: actor_types.into_iter().map(Into::into).collect(),
            actor_handlers: Vec::new(),
        }
    }

    /// The worker runs these actor operations; their actor types are added
    /// to the registered ones.
    pub fn with_actor_handlers(mut self, handlers: impl IntoIterator<Item = ActorHandler>) -> Self {
        for handler in handlers {
            if !self.actor_types.contains(&handler.actor_name) {
                self.actor_types.push(handler.actor_name.clone());
            }
            self.actor_handlers.push(handler);
        }
        self
    }

    /// The drivers these registrations need.
    pub fn needed_drivers(&self) -> NeededDrivers {
        NeededDrivers::for_registrations(&self.workflow_types, &self.task_types, &self.actor_types)
    }
}

/// A running worker host. Cheap to clone: every clone is the same worker, so
/// a language can pull work from as many places as it runs work in.
#[derive(Clone)]
pub struct Host {
    inner: Arc<Inner>,
}

struct Inner {
    config: HostConfig,
    wire: Arc<WireMetrics>,
    needed: NeededDrivers,
    tasks: Option<tasks::Tasks>,
    workflows: Option<workflows::Workflows>,
    actors: Option<actors::Actors>,
    /// Writes the chunks tasks and actor operations append to their streams;
    /// `None` for a worker that runs neither.
    streams: Option<StreamWriter>,
    stops: Mutex<Stops>,
    /// Whether the worker claims new work, by how loaded it is; `None` with
    /// no [`PressureLimits`](crate::PressureLimits) set.
    pressure: Option<governor::PressureGate>,
}

/// Each driver's share of the worker's budget.
struct Shares {
    workflow: governor::BudgetShare,
    task: governor::BudgetShare,
    actor: governor::BudgetShare,
}

/// What stops the worker's drivers, taken once by [`Host::shutdown`].
#[derive(Default)]
struct Stops {
    drivers: Vec<(&'static str, ShutdownHandle, JoinHandle<()>)>,
    registration: Option<(ShutdownHandle, JoinHandle<()>)>,
    /// Registers the actor handlers again when the actor service asks.
    re_registration: Option<JoinHandle<()>>,
    /// On the session, registers the actor handlers once the worker polls
    /// instead.
    actor_registration: Option<JoinHandle<()>>,
    /// The worker session, on the stream transport, and what keeps it open.
    session: Option<(Arc<crate::worker::session::Session>, JoinHandle<()>)>,
}

impl std::fmt::Debug for Host {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Host")
            .field("identity", &self.inner.config.identity)
            .field("needed", &self.inner.needed)
            .finish()
    }
}

impl Host {
    /// Starts a worker: starts the drivers its registrations need, registers
    /// it with the engine, and keeps it registered until
    /// [`shutdown`](Self::shutdown).
    ///
    /// # Errors
    ///
    /// Returns [`Error::Configuration`] for a worker that registered nothing
    /// it could run (it would poll for nothing), or an actor type with no
    /// operation; and the actor service's refusal of the worker's actor
    /// handlers.
    pub async fn start(mut config: HostConfig, registrations: Registrations) -> Result<Self> {
        let needed = registrations.needed_drivers();
        if needed.is_empty() {
            return Err(Error::Configuration(
                "the worker registered no workflow, task or actor to run".to_string(),
            ));
        }
        crate::transport::plaintext::check_credential_transport(
            &config.connection.url,
            config.connection.api_key.is_some(),
        )?;
        // One worker's wire measurements, shared by all its connections.
        let wire = WireMetrics::new();
        // What the worker is running and has run, counted by the drivers and
        // reported to the engine with every worker heartbeat.
        let load = WorkerMetrics::new();
        let mut stops = Stops::default();
        // The budget the drivers share, if the worker has one: each driver's
        // share of it, by the driver's weight, once the budget and the polls
        // held open against it fit each other.
        let shares = config.work_budget.map(|budget| {
            let asked = [
                (
                    needed.workflows,
                    config.workflow_pollers,
                    budget.workflow_weight,
                ),
                (needed.tasks, config.task_pollers, budget.task_weight),
                (needed.actors, config.actor_pollers, budget.actor_weight),
            ]
            .map(|(runs, pollers, weight)| runs.then_some(governor::Polls { pollers, weight }));
            let fitted = governor::fit(budget.units, asked);
            let [workflow, task, actor] = fitted.drivers;
            let cut = asked
                .iter()
                .zip(&fitted.drivers)
                .any(|(asked, fitted)| asked.is_some_and(|asked| asked.pollers != fitted.pollers));
            if fitted.units != budget.units.max(1) || cut {
                tracing::warn!(
                    units = budget.units,
                    workflow_pollers = config.workflow_pollers,
                    task_pollers = config.task_pollers,
                    actor_pollers = config.actor_pollers,
                    fitted_units = fitted.units,
                    fitted_workflow_pollers = workflow.pollers,
                    fitted_task_pollers = task.pollers,
                    fitted_actor_pollers = actor.pollers,
                    "The work budget cannot hold a credit for every open poll: \
                     polls were cut to fit it, or the budget raised to one poll a driver"
                );
            }
            if needed.workflows {
                config.workflow_pollers = workflow.pollers;
            }
            if needed.tasks {
                config.task_pollers = task.pollers;
            }
            if needed.actors {
                config.actor_pollers = actor.pollers;
            }
            let shared = SharedBudget::new(fitted.units);
            // A batch leaves free what the other drivers' polls need to hold
            // one credit each.
            let share = |index: usize, polls: governor::Polls| {
                shared
                    .share(polls.weight)
                    .reserving(fitted.reserve_for(index))
            };
            Shares {
                workflow: share(0, workflow),
                task: share(1, task),
                actor: share(2, actor),
            }
        });

        // Whether the drivers claim new work, by how loaded the worker is,
        // when a limit is set: one gate for all of them, watched from here.
        let pressure = config
            .pressure_limits
            .any()
            .then(|| governor::PressureGate::new(config.pressure_limits));
        if let Some(gate) = &pressure {
            gate.watch();
        }

        // On the stream transport, one session for the workflow, task and
        // actor drivers: their first pollers take what it pushes. Opened once
        // they have said what they do with their work.
        let session = (config.transport == Transport::Stream
            && (needed.workflows || needed.tasks || needed.actors))
            .then(crate::worker::session::Session::new);

        let mut eager_tasks = None;
        let tasks = if needed.tasks {
            let (driver, work, results, queue_changes) = TaskDriver::new({
                let mut driver_config = config.task_driver();
                driver_config.wire = Arc::clone(&wire);
                driver_config.budget_share = shares.as_ref().map(|shares| shares.task.clone());
                driver_config.pressure = pressure.clone();
                driver_config.session = session.clone();
                driver_config
            })
            .await?;
            let mut driver = driver
                .with_completion_retry(config.completion_retry())
                .with_metrics(Arc::clone(&load));
            // Tasks the engine hands back with a workflow's completion reach
            // this worker's task driver without a poll.
            eager_tasks = Some(driver.eager_task_injector());
            let stop = driver.shutdown_handle();
            let running = tokio::spawn(async move {
                if let Err(error) = driver.run().await {
                    tracing::warn!(error = %LogText(&error), "The task driver ended with an error");
                }
            });
            stops.drivers.push(("task", stop, running));
            let sessions = sessions::Sessions::new(
                config.max_sessions,
                queue_changes,
                results.clone(),
                crate::Connection::lazy(config.connection.clone())
                    .ok()
                    .map(|connection| {
                        let check: Arc<dyn sessions::RunCheck> =
                            Arc::new(crate::wire::run_check::EngineRunCheck::new(&connection));
                        (check, config.session_check_interval)
                    }),
            );
            Some(tasks::Tasks::new(
                config.connection.namespace.clone(),
                work,
                results,
                sessions,
            ))
        } else {
            None
        };

        let workflows = if needed.workflows {
            // While every live-run place is taken, the driver polls only for
            // the runs the language holds; the kernel says which.
            let poll_scope = (config.kernel_holds_live_runs && config.max_live_runs > 0)
                .then(|| Arc::new(crate::worker::poll::scope::PollScope::default()));
            let (driver, work, results) = WorkflowDriver::new({
                let mut driver_config = config.workflow_driver();
                driver_config.poll_scope = poll_scope.clone();
                driver_config.wire = Arc::clone(&wire);
                driver_config.budget_share = shares.as_ref().map(|shares| shares.workflow.clone());
                driver_config.pressure = pressure.clone();
                driver_config.session = session.clone();
                driver_config
            })
            .await?;
            let driver = driver
                .with_completion_retry(config.completion_retry())
                .with_metrics(Arc::clone(&load));
            let mut driver = match eager_tasks {
                Some(injector) => driver.with_eager_task_injector(injector),
                None => driver,
            };
            let stop = driver.shutdown_handle();
            let running = tokio::spawn(async move {
                if let Err(error) = driver.run().await {
                    tracing::warn!(error = %LogText(&error), "The workflow driver ended with an error");
                }
            });
            stops.drivers.push(("workflow", stop, running));
            Some({
                let workflows =
                    workflows::Workflows::new(config.connection.namespace.clone(), work, results)
                        .with_live_runs(config.max_live_runs);
                if config.kernel_holds_live_runs {
                    workflows.telling_which_runs_to_hold(workflows::Places {
                        idle_after: config.live_run_idle_after,
                        turn: config.live_run_turn,
                        scope: poll_scope,
                    })
                } else {
                    workflows
                }
            })
        } else {
            None
        };

        let actors = if needed.actors {
            if let Some(bare) = registrations.actor_types.iter().find(|actor| {
                !registrations
                    .actor_handlers
                    .iter()
                    .any(|handler| &handler.actor_name == *actor)
            }) {
                return Err(Error::Configuration(format!(
                    "actor type {bare} was registered with no operation"
                )));
            }
            let service = actors::ActorService::connect(&config, &wire, session.clone()).await?;
            let metadata = actors::registration_metadata(&config);
            // On the session, its hello registers the handlers.
            let registration_id = match &session {
                Some(_) => None,
                None => Some(
                    service
                        .register(&config.identity, &registrations.actor_handlers, &metadata)
                        .await?,
                ),
            };
            let (driver, work, results, events) = ActorDriver::new({
                let mut driver_config = config.actor_driver(registration_id);
                driver_config.wire = Arc::clone(&wire);
                driver_config.budget_share = shares.as_ref().map(|shares| shares.actor.clone());
                driver_config.pressure = pressure.clone();
                driver_config.session = session.clone();
                driver_config
            })
            .await?;
            if let Some(session) = &session {
                stops.actor_registration = Some(actors::register_on_fallback(
                    Arc::clone(session),
                    service.clone(),
                    config.identity.clone(),
                    registrations.actor_handlers.clone(),
                    metadata.clone(),
                    driver.registration_handle(),
                ));
            }
            stops.re_registration = Some(actors::follow_re_registration(
                service.clone(),
                config.identity.clone(),
                registrations.actor_handlers.clone(),
                metadata,
                driver.registration_handle(),
                events,
            ));
            let stop = driver.shutdown_handle();
            let mut driver = driver.with_completion_retry(config.completion_retry());
            let running = tokio::spawn(async move {
                if let Err(error) = driver.run().await {
                    tracing::warn!(error = %LogText(&error), "The actor driver ended with an error");
                }
            });
            stops.drivers.push(("actor", stop, running));
            Some(actors::Actors::new(work, results, service))
        } else {
            None
        };

        let registration_config = {
            let mut driver_config = config.registration(&registrations);
            driver_config.wire = Arc::clone(&wire);
            driver_config
        };
        match &session {
            // The session is the worker's registration, and reports its load.
            // Registered the polling way only once the worker polls instead.
            Some(session) => {
                let hello = crate::wire::session::with_actor_handlers(
                    session.hello(crate::wire::session::base_hello(
                        &registration_config,
                        crate::worker::lifecycle::worker_instance_id(),
                    )),
                    &registrations.actor_handlers,
                );
                let running = session.start(
                    stream_connect(&config, &wire),
                    hello,
                    Some((Arc::clone(&load), config.heartbeat_interval)),
                );
                stops.session = Some((Arc::clone(session), running));
                // Handlers the engine refuses are a mistake to report at
                // start, not a stream to keep trying in the background.
                if !registrations.actor_handlers.is_empty() {
                    if let Err(error) = session.first_answer(FIRST_ANSWER_WAIT).await {
                        session.close();
                        return Err(error);
                    }
                }
                stops.registration = Some(register_on_fallback(
                    Arc::clone(session),
                    registration_config,
                    load,
                ));
            }
            None => {
                let mut registration = WorkerRegistrationDriver::new(registration_config)
                    .await?
                    .with_metrics(load);
                let stop = registration.shutdown_handle();
                let running = tokio::spawn(async move {
                    if let Err(error) = registration.run().await {
                        tracing::warn!(error = %LogText(&error), "Worker registration ended with an error");
                    }
                });
                stops.registration = Some((stop, running));
            }
        }

        let streams = if needed.tasks || needed.actors {
            Some(StreamWriter::connect(&config, &wire, session.clone()).await?)
        } else {
            None
        };

        tracing::info!(
            identity = %LogText(&config.identity),
            workflows = needed.workflows,
            tasks = needed.tasks,
            actors = needed.actors,
            "Worker host started"
        );
        Ok(Self {
            inner: Arc::new(Inner {
                config,
                wire,
                needed,
                tasks,
                workflows,
                actors,
                streams,
                stops: Mutex::new(stops),
                pressure,
            }),
        })
    }

    /// What the worker's calls to the engine have done so far, by RPC
    /// method: calls, latency, outcomes and retries. The same for every
    /// language SDK, to report as it likes.
    pub fn wire_metrics(&self) -> WireMetricsSnapshot {
        self.inner.wire.snapshot()
    }

    /// The language runtime's latest report of how loaded it is, for the
    /// pressure gate (`governor`): with
    /// [`PressureLimits::max_loop_delay`](crate::PressureLimits::max_loop_delay)
    /// or [`max_queue_depth`](crate::PressureLimits::max_queue_depth) set, the
    /// worker claims no new work while a report is over one. Report every
    /// second or so: a report counts for ten seconds. Does nothing when
    /// neither is set.
    pub fn report_pressure(&self, pressure: LanguagePressure) {
        if let Some(gate) = &self.inner.pressure {
            gate.report_language(pressure);
        }
    }

    /// The worker's configuration.
    pub fn config(&self) -> &HostConfig {
        &self.inner.config
    }

    /// The drivers the worker runs.
    pub fn needed_drivers(&self) -> NeededDrivers {
        self.inner.needed
    }

    /// The next workflow activation to run, once there is one: the run's
    /// history resolved into the outcomes its code observes. `None` once the
    /// worker has stopped and every activation it took has been handed over,
    /// and at once for a worker that runs no workflows.
    pub(crate) async fn next_activation(&self) -> Option<RunActivation> {
        self.inner.workflows.as_ref()?.next().await
    }

    /// Sends the answer to an activation: every durable call the code made,
    /// or a workflow failure, or a protocol error. An answer the kernel
    /// cannot carry hands the activation back to the engine rather than
    /// failing the run.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Protocol`] for an answer to an activation the host
    /// does not hold (already answered, or the worker stopped), and an error
    /// once the worker has stopped.
    pub(crate) async fn complete_activation(&self, answer: RunActivationResult) -> Result<()> {
        match &self.inner.workflows {
            Some(workflows) => workflows.complete(answer).await,
            None => Err(Error::Configuration(
                "the worker runs no workflows".to_string(),
            )),
        }
    }

    /// The calls the code has made so far in an activation it is still
    /// running; see [`EncodedHost::checkpoint_activation`].
    pub(crate) fn checkpoint_activation(&self, progress: RunActivationResult) -> Result<()> {
        match &self.inner.workflows {
            Some(workflows) => workflows.checkpoint(progress),
            None => Err(Error::Configuration(
                "the worker runs no workflows".to_string(),
            )),
        }
    }

    /// The language SDK no longer holds `run_id`'s code, so the run's next
    /// activation is a full one. Advisory: a continuation already on its way
    /// is answered with `PROTOCOL_ERROR_KIND_RUN_NOT_HELD`.
    pub(crate) fn release_run(&self, run_id: &str) {
        if let Some(workflows) = &self.inner.workflows {
            workflows.release(run_id);
        }
    }

    /// The next task to run, once there is one. `None` once the worker has
    /// stopped and every task it took has been handed over, and at once for
    /// a worker that runs no tasks.
    pub(crate) async fn next_task(&self) -> Option<TaskAssignment> {
        self.inner.tasks.as_ref()?.next().await
    }

    /// Records a heartbeat for a running task, with progress details, and
    /// says whether the task has been asked to cancel.
    pub(crate) fn heartbeat(&self, token: &[u8], details: Option<Payload>) -> HeartbeatAnswer {
        match &self.inner.tasks {
            Some(tasks) => tasks.heartbeat(token, details),
            None => HeartbeatAnswer::default(),
        }
    }

    /// Waits until a running task is asked to cancel (`true`), or its outcome
    /// is reported (`false`).
    pub async fn task_cancelled(&self, token: &[u8]) -> bool {
        match &self.inner.tasks {
            Some(tasks) => tasks.cancelled(token).await,
            None => false,
        }
    }

    /// Reports a task's outcome.
    ///
    /// # Errors
    ///
    /// Returns an error for an outcome with neither a value nor a failure, or
    /// once the worker has stopped.
    pub(crate) async fn complete_task(&self, outcome: TaskOutcome) -> Result<()> {
        match &self.inner.tasks {
            Some(tasks) => tasks.complete(outcome).await,
            None => Err(Error::Configuration("the worker runs no tasks".to_string())),
        }
    }

    /// Appends chunks to the streams of a running task's workflow run, or of
    /// a running actor operation's actor instance, and answers with their
    /// offsets.
    ///
    /// The host numbers the chunks for the engine and resends a write that
    /// did not get through, so the language sends each chunk once and none
    /// is stored twice.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Protocol`] for a writer the host does not hold (its
    /// outcome was already reported, or the worker stopped), for a shared
    /// actor operation, and for an append that names no writer; the engine's
    /// error once resending gives up.
    pub(crate) async fn append_stream(&self, append: StreamAppend) -> Result<StreamAppended> {
        let streams = self
            .inner
            .streams
            .as_ref()
            .ok_or_else(|| Error::Configuration("the worker runs no tasks or actors".into()))?;
        let names = append.chunks.iter().map(|chunk| chunk.stream.as_str());
        let not_held = || {
            Error::Protocol(
                "no running task with this token is held: its outcome was already reported, \
                 or the worker stopped"
                    .to_string(),
            )
        };
        let (writer, sequences, cancel_requested) = match append.writer {
            Some(stream_append::Writer::TaskToken(token)) => {
                let tasks = self.inner.tasks.as_ref().ok_or_else(not_held)?;
                let (sequences, cancelled) =
                    tasks.stream_sequences(&token, names).ok_or_else(not_held)?;
                (StreamOwner::Task(token), sequences, cancelled)
            }
            Some(stream_append::Writer::ActorOperation(operation)) => {
                let (attempt, sequences) = self
                    .actors()?
                    .stream_sequences(&operation.operation_id, names)?;
                (
                    StreamOwner::Actor {
                        service_id: self.inner.config.identity.clone(),
                        operation_id: operation.operation_id,
                        attempt,
                    },
                    sequences,
                    false,
                )
            }
            None => return Err(Error::Protocol("the append names no writer".to_string())),
        };
        let offsets = streams.append(writer, append.chunks, sequences).await?;
        Ok(StreamAppended {
            offsets: offsets.offsets,
            cancel_requested: cancel_requested || offsets.cancel_requested,
            ..Default::default()
        })
    }

    /// The next actor operation to run, once there is one. `None` once the
    /// worker has stopped, and at once for a worker that runs no actors.
    pub(crate) async fn next_actor_operation(&self) -> Option<ActorOperation> {
        self.inner.actors.as_ref()?.next().await
    }

    /// Reports an actor operation's result: its value, or its failure with
    /// the type the language gave it.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Protocol`] for a result of an operation the host does
    /// not hold, an error for a result with neither a value nor a failure,
    /// and an error once the worker has stopped.
    pub(crate) async fn complete_actor_operation(&self, result: ActorResult) -> Result<()> {
        self.actors()?.complete(result).await
    }

    /// Reads one key of an actor's state; `None` when it is not set.
    ///
    /// # Errors
    ///
    /// Returns the actor service's error.
    pub async fn get_actor_state(
        &self,
        scope: &StateScope,
        state_key: &str,
    ) -> Result<Option<StateValue>> {
        self.actors()?.service.get(scope, state_key).await
    }

    /// Writes one key of an actor's state; returns its new version. With
    /// `expected_version`, the write is refused unless the stored version
    /// is that one.
    ///
    /// # Errors
    ///
    /// Returns the actor service's error or refusal.
    pub async fn set_actor_state(
        &self,
        scope: &StateScope,
        state_key: &str,
        value: Vec<u8>,
        expected_version: Option<&str>,
    ) -> Result<String> {
        self.actors()?
            .service
            .set(scope, state_key, value, expected_version)
            .await
    }

    /// Deletes one key of an actor's state; returns whether it was set.
    ///
    /// # Errors
    ///
    /// Returns the actor service's error.
    pub async fn delete_actor_state(&self, scope: &StateScope, state_key: &str) -> Result<bool> {
        self.actors()?.service.delete(scope, state_key).await
    }

    /// The keys of an actor's state that start with `prefix`.
    ///
    /// # Errors
    ///
    /// Returns the actor service's error.
    pub async fn actor_state_keys(&self, scope: &StateScope, prefix: &str) -> Result<Vec<String>> {
        self.actors()?.service.keys(scope, prefix).await
    }

    /// Work the language holds and has not reported.
    fn outstanding(&self) -> usize {
        self.inner.tasks.as_ref().map_or(0, tasks::Tasks::running)
            + self
                .inner
                .workflows
                .as_ref()
                .map_or(0, workflows::Workflows::held)
            + self.inner.actors.as_ref().map_or(0, actors::Actors::held)
    }

    fn actors(&self) -> Result<&actors::Actors> {
        self.inner
            .actors
            .as_ref()
            .ok_or_else(|| Error::Configuration("the worker runs no actors".to_string()))
    }

    /// Stops the worker, within a bounded time:
    ///
    /// 1. Every driver stops claiming work at once. Work a poll already
    ///    brought back is still handed over, and pulls stay open for it.
    /// 2. The language has the shutdown grace
    ///    ([`HostConfig::shutdown_grace`]) to finish and report what it
    ///    holds.
    /// 3. Workflow activations still held are then handed back to the engine
    ///    for another worker. Tasks and actor operations still running are
    ///    asked to cancel and stop being heartbeated, so the engine retries
    ///    them once they time out; it cannot take them back sooner.
    /// 4. The drivers stop (aborted past [`RELEASE_MARGIN`] and
    ///    [`DRIVER_STOP_TIMEOUT`]); pulls then return `None`.
    /// 5. Sessions close and the worker deregisters.
    ///
    /// A second call returns at once.
    ///
    /// [`RELEASE_MARGIN`]: config::RELEASE_MARGIN
    pub async fn shutdown(&self) {
        let stops = std::mem::take(
            &mut *self
                .inner
                .stops
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        );
        if stops.drivers.is_empty() && stops.registration.is_none() {
            return;
        }
        let asked = tokio::time::Instant::now();
        for (_, stop, _) in &stops.drivers {
            stop.shutdown();
        }

        let grace_over = asked + self.inner.config.shutdown_grace;
        while self.outstanding() > 0 && tokio::time::Instant::now() < grace_over {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let outstanding = self.outstanding();
        if outstanding > 0 {
            tracing::warn!(
                outstanding,
                "Shutdown grace over with work unfinished; handing back what can be"
            );
        }
        if let Some(workflows) = &self.inner.workflows {
            workflows.release_held().await;
        }
        if let Some(tasks) = &self.inner.tasks {
            tasks.abandon_running();
        }
        if let Some(actors) = &self.inner.actors {
            actors.abandon_held();
        }

        let stop_by = grace_over + config::RELEASE_MARGIN + DRIVER_STOP_TIMEOUT;
        for (name, _, running) in stops.drivers {
            let abort = running.abort_handle();
            if tokio::time::timeout_at(stop_by, running).await.is_err() {
                tracing::warn!(driver = name, "Driver did not stop in time; aborting it");
                abort.abort();
            }
        }
        if let Some(tasks) = &self.inner.tasks {
            tasks.sessions().close_all();
        }
        if let Some(actor_registration) = stops.actor_registration {
            actor_registration.abort();
        }
        if let Some(re_registration) = stops.re_registration {
            re_registration.abort();
        }
        if let Some((session, running)) = stops.session {
            // The drivers have stopped, and their sources taken back their
            // credit: the engine deregisters the worker as the stream ends.
            session.close();
            let abort = running.abort_handle();
            if tokio::time::timeout(Duration::from_secs(1), running)
                .await
                .is_err()
            {
                abort.abort();
            }
        }
        if let Some((stop, running)) = stops.registration {
            stop.shutdown();
            // Deregistration is bounded by the driver; this bounds the wait
            // for the task as well, so shutdown always ends.
            if tokio::time::timeout(DEREGISTER_TIMEOUT + Duration::from_secs(1), running)
                .await
                .is_err()
            {
                tracing::warn!(
                    identity = %LogText(&self.inner.config.identity),
                    "Worker registration did not stop in time"
                );
            }
        }
    }
}

/// How long a worker with actor handlers waits at start for the engine's
/// answer to its first hello, to report a refusal of its handlers as a start
/// error. An engine that has not answered by then is not waited for.
const FIRST_ANSWER_WAIT: std::time::Duration = std::time::Duration::from_secs(10);

/// Where the worker's session connects, as its other connections do.
fn stream_connect(config: &HostConfig, wire: &Arc<WireMetrics>) -> crate::worker::session::Connect {
    crate::worker::session::Connect {
        server_url: config.connection.url.clone(),
        tls: config.connection.tls.clone(),
        connect_timeout: config.connection.connect_timeout,
        api_key: config.connection.api_key.clone(),
        organization_id: config.connection.organization_id.clone(),
        max_message_bytes: config.connection.max_message_bytes,
        wire: Arc::clone(wire),
        retry: config.stream_retry,
    }
}

/// Register the worker the polling way once `session` falls back to
/// polling, and keep it registered until the returned handle stops it.
fn register_on_fallback(
    session: Arc<crate::worker::session::Session>,
    config: crate::worker::drivers::registration::WorkerRegistrationConfig,
    load: Arc<crate::worker::metrics::WorkerMetrics>,
) -> (ShutdownHandle, JoinHandle<()>) {
    let (stop, mut stopped) = tokio::sync::watch::channel(false);
    let running = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = session.fell_back() => {}
                _ = stopped.wait_for(|stop| *stop) => return,
            }
            let mut registration = match WorkerRegistrationDriver::new(config.clone()).await {
                Ok(registration) => registration.with_metrics(Arc::clone(&load)),
                Err(error) => {
                    tracing::warn!(error = %LogText(&error), "The worker could not be registered after falling back to polling");
                    return;
                }
            };
            let handle = registration.shutdown_handle();
            // Registered while the worker polls: a stream that opens again
            // speaks for the worker, and the driver's shutdown deregisters.
            let back = tokio::select! {
                ended = registration.run() => {
                    if let Err(error) = ended {
                        tracing::warn!(error = %LogText(&error), "Worker registration ended with an error");
                    }
                    return;
                }
                _ = session.back_on_stream() => true,
                _ = stopped.wait_for(|stop| *stop) => false,
            };
            handle.shutdown();
            if let Err(error) = registration.run().await {
                tracing::warn!(error = %LogText(&error), "Worker registration ended with an error");
            }
            if !back {
                return;
            }
        }
    });
    (ShutdownHandle::from_sender(stop), running)
}

/// Who appends to a stream.
enum StreamOwner {
    /// A task attempt, by its token: its run's streams.
    Task(Vec<u8>),
    /// An actor operation: its actor instance's streams.
    Actor {
        service_id: String,
        operation_id: String,
        attempt: i32,
    },
}

/// What an append got from the engine.
struct Appended {
    offsets: Vec<u64>,
    cancel_requested: bool,
}

/// Sends the chunks tasks and actor operations append to their streams, on
/// the worker's connection and with its credentials and codec.
struct StreamWriter {
    client: orcher_proto::orcher::v1::execution_service_client::ExecutionServiceClient<
        crate::transport::instrument::WireChannel,
    >,
    namespace: String,
    identity: String,
    api_key: Option<String>,
    organization_id: Option<String>,
    seal: Option<crate::payload::PayloadSeal>,
    /// The worker session, on the stream transport: writes go on it while
    /// it is open.
    session: Option<Arc<crate::worker::session::Session>>,
}

impl StreamWriter {
    /// How often a write that did not get through is sent again, and the
    /// wait before the first resend, doubled each time.
    const RESENDS: u32 = 4;
    const FIRST_RESEND: Duration = Duration::from_millis(100);

    /// How long a write sent on the session waits for its answer.
    const SESSION_ANSWER: Duration = Duration::from_secs(30);

    async fn connect(
        config: &HostConfig,
        wire: &Arc<WireMetrics>,
        session: Option<Arc<crate::worker::session::Session>>,
    ) -> Result<Self> {
        let channel = crate::transport::channel::connect_channel(
            &config.connection.url,
            config.connection.tls.as_ref(),
            config.connection.connect_timeout,
            wire,
        )
        .await?;
        let max = config.connection.max_message_bytes;
        Ok(Self {
            client:
                orcher_proto::orcher::v1::execution_service_client::ExecutionServiceClient::new(
                    channel,
                )
                .max_decoding_message_size(max)
                .max_encoding_message_size(max),
            namespace: config.connection.namespace.clone(),
            identity: config.identity.clone(),
            api_key: config.connection.api_key.clone(),
            organization_id: config.connection.organization_id.clone(),
            seal: config.connection.payload_seal.clone(),
            session,
        })
    }

    async fn append(
        &self,
        owner: StreamOwner,
        chunks: Vec<crate::proto::host::v1::StreamChunk>,
        sequences: Vec<u64>,
    ) -> Result<Appended> {
        use orcher_proto::orcher::v1 as engine;
        let mut appends = Vec::with_capacity(chunks.len());
        for (chunk, sequence) in chunks.into_iter().zip(sequences) {
            let data = chunk.data.unwrap_or_default();
            let mut bytes = data.data;
            crate::payload::seal::seal(self.seal.as_ref(), &mut bytes)?;
            appends.push(engine::RunStreamAppend {
                stream: chunk.stream,
                sequence,
                data: Some(engine::Payload {
                    data: bytes,
                    metadata: data.metadata,
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        let mut request = engine::AppendRunStreamRequest {
            namespace: self.namespace.clone(),
            identity: self.identity.clone(),
            appends,
            ..Default::default()
        };
        match owner {
            StreamOwner::Task(token) => request.task_token = token,
            StreamOwner::Actor {
                service_id,
                operation_id,
                attempt,
            } => {
                request.actor = Some(engine::ActorWriter {
                    service_id,
                    operation_id,
                    attempt,
                    ..Default::default()
                })
            }
        }
        let mut wait = Self::FIRST_RESEND;
        let mut resends = 0;
        loop {
            let on_session = match &self.session {
                Some(session) => {
                    session
                        .call(
                            &self.namespace,
                            &self.identity,
                            || request.clone(),
                            Self::SESSION_ANSWER,
                        )
                        .await
                }
                None => crate::worker::session::Sent::Unary,
            };
            let answered = match on_session {
                crate::worker::session::Sent::Answered(response) => Ok(response),
                crate::worker::session::Sent::Failed(status) => Err(status),
                crate::worker::session::Sent::Unary => {
                    let call = crate::transport::credentialed_request(
                        request.clone(),
                        self.api_key.as_deref(),
                        self.organization_id.as_deref(),
                    );
                    self.client
                        .clone()
                        .append_run_stream(call)
                        .await
                        .map(tonic::Response::into_inner)
                }
            };
            match answered {
                Ok(response) => {
                    return Ok(Appended {
                        offsets: response.offsets,
                        cancel_requested: response.cancel_requested,
                    });
                }
                // The same chunks with the same numbers: the engine stores
                // each once, however often it is sent.
                Err(status) if resends < Self::RESENDS && resendable(status.code()) => {
                    resends += 1;
                    tokio::time::sleep(wait).await;
                    wait *= 2;
                }
                Err(status) => return Err(crate::wire::status::error(status)),
            }
        }
    }
}

/// Whether a write that failed this way may get through if sent again.
fn resendable(code: tonic::Code) -> bool {
    matches!(
        code,
        tonic::Code::Unavailable | tonic::Code::DeadlineExceeded | tonic::Code::Aborted
    )
}
