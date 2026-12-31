//! The host's work, as encoded protocol messages: the contract every language
//! SDK is written against, Rust's included.
//!
//! Every operation takes and returns the encoded form of an
//! `orcher.kernel.v1` or `orcher.host.v1` message, the same bytes a sidecar
//! or any other runtime exchanges. An SDK decodes and encodes them with
//! generated code of its own, at the protocol version it implements; this
//! crate's public API names no generated type, so a new orcher-proto here
//! changes nothing an SDK compiles against.

use crate::error::Result;
use crate::wire::host as wire;

use super::Host;

/// The [`Host`]'s work as encoded protocol messages. Get one with
/// [`Host::encoded`]; cloning it is cheap and shares the host.
#[derive(Clone, Debug)]
pub struct EncodedHost {
    host: Host,
}

impl Host {
    /// This host's work as encoded protocol messages: the way a language SDK
    /// pulls work and hands back its results.
    pub fn encoded(&self) -> EncodedHost {
        EncodedHost { host: self.clone() }
    }
}

impl EncodedHost {
    /// Starts a worker from an encoded `orcher.host.v1.HostOptions`, which
    /// says both how it runs and what it runs; see [`Host::start`]. Options
    /// left unset take [`HostConfig`](crate::HostConfig)'s defaults.
    pub async fn start(options: &[u8]) -> Result<Self> {
        let (config, registrations) = crate::wire::options::host_options(options)?;
        Ok(Host::start(config, registrations).await?.encoded())
    }

    /// Reads one value of an actor's state: an encoded
    /// `orcher.host.v1.GetState`, answered with an encoded `StateEntry`.
    pub async fn get_actor_state(&self, call: &[u8]) -> Result<Vec<u8>> {
        let (scope, state_key) = crate::wire::options::get_state(call)?;
        let value = self.host.get_actor_state(&scope, &state_key).await?;
        Ok(crate::wire::options::state_entry(value))
    }

    /// Writes one value of an actor's state: an encoded
    /// `orcher.host.v1.SetState`, answered with an encoded `StateWritten`.
    pub async fn set_actor_state(&self, call: &[u8]) -> Result<Vec<u8>> {
        let call = crate::wire::options::set_state(call)?;
        let version = self
            .host
            .set_actor_state(
                &call.scope,
                &call.state_key,
                call.value,
                call.expected_version.as_deref(),
            )
            .await?;
        Ok(crate::wire::options::state_written(version))
    }

    /// Deletes one value of an actor's state: an encoded
    /// `orcher.host.v1.DeleteState`, answered with an encoded `StateDeleted`.
    pub async fn delete_actor_state(&self, call: &[u8]) -> Result<Vec<u8>> {
        let (scope, state_key) = crate::wire::options::delete_state(call)?;
        let deleted = self.host.delete_actor_state(&scope, &state_key).await?;
        Ok(crate::wire::options::state_deleted(deleted))
    }

    /// Lists the keys of an actor's state: an encoded
    /// `orcher.host.v1.ListStateKeys`, answered with an encoded `StateKeys`.
    pub async fn actor_state_keys(&self, call: &[u8]) -> Result<Vec<u8>> {
        let (scope, prefix) = crate::wire::options::list_state_keys(call)?;
        let keys = self.host.actor_state_keys(&scope, &prefix).await?;
        Ok(crate::wire::options::state_keys(keys))
    }

    /// The next workflow activation to run, once there is one: an encoded
    /// `orcher.kernel.v1.RunActivation`, the run's history resolved into the
    /// outcomes its code observes. `None` once the worker has stopped and
    /// every activation it took has been handed over, and at once for a
    /// worker that runs no workflows.
    pub async fn next_activation(&self) -> Option<Vec<u8>> {
        let activation = self.host.next_activation().await?;
        Some(wire::encode(&activation))
    }

    /// Answers an activation with an encoded
    /// `orcher.kernel.v1.RunActivationResult`: every durable call the code
    /// made, or a workflow failure, or a protocol error. An answer the kernel
    /// cannot carry hands the activation back to the engine rather than
    /// failing the run.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
    /// `RunActivationResult`, or for an answer to an activation the host does
    /// not hold (already answered, or the worker stopped), and an error once
    /// the worker has stopped or when it runs no workflows.
    pub async fn complete_activation(&self, answer: &[u8]) -> Result<()> {
        let answer = wire::activation_result(answer)?;
        self.host.complete_activation(answer).await
    }

    /// Hands over the calls the code has made so far in an activation it is
    /// still running, an encoded `orcher.kernel.v1.RunActivationResult` for
    /// the activation whose `commands` are every durable call made so far, in
    /// issue order, as the answer will carry them. Call it when an inline
    /// step (a `RecordValue`) finishes: its result is sent to the engine at
    /// once, ahead of the answer, so a worker that crashes later in the
    /// activation does not run the step again. Calls already handed over are
    /// not sent twice, and the answer still carries every call.
    ///
    /// Nothing is sent, and nothing goes wrong, when the engine does not
    /// record results ahead of the answer, or while the calls do not yet
    /// replay the run's history in full: the answer carries them then, as it
    /// always does. It does not wait for anything to be sent.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
    /// `RunActivationResult` or calls the kernel cannot read, or for an
    /// activation the host does not hold (already answered, or the worker
    /// stopped), and an error when it runs no workflows.
    pub fn checkpoint_activation(&self, progress: &[u8]) -> Result<()> {
        let progress = wire::activation_result(progress)?;
        self.host.checkpoint_activation(progress)
    }

    /// The language SDK dropped the code it held for `run_id` (its cache was
    /// full, the run ended, the code failed): the run's next activation is a
    /// full one. Only for an SDK that keeps live runs
    /// ([`HostConfig::with_live_runs`](crate::HostConfig::with_live_runs)).
    pub fn release_run(&self, run_id: &str) {
        self.host.release_run(run_id);
    }

    /// The language runtime's latest report of how loaded it is, an encoded
    /// `orcher.kernel.v1.Pressure`; see
    /// [`Host::report_pressure`](crate::Host::report_pressure).
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
    /// `Pressure`.
    pub fn report_pressure(&self, pressure: &[u8]) -> Result<()> {
        self.host.report_pressure(wire::pressure(pressure)?);
        Ok(())
    }

    /// What the worker's calls to the engine have done so far, as an encoded
    /// `orcher.host.v1.WireMetrics`; see
    /// [`Host::wire_metrics`](crate::Host::wire_metrics). Never waits, and
    /// still answers after the worker has stopped.
    pub fn wire_metrics(&self) -> Vec<u8> {
        wire::wire_metrics(&self.host.wire_metrics())
    }

    /// The next task to run, once there is one: an encoded
    /// `orcher.host.v1.TaskAssignment`. `None` once the worker has stopped
    /// and every task it took has been handed over, and at once for a worker
    /// that runs no tasks.
    pub async fn next_task(&self) -> Option<Vec<u8>> {
        let task = self.host.next_task().await?;
        Some(wire::encode(&task))
    }

    /// Records a heartbeat for a running task, an encoded
    /// `orcher.host.v1.TaskHeartbeat` carrying the task's token and optional
    /// progress details, and answers with an encoded
    /// `orcher.host.v1.HeartbeatAnswer` saying whether the task has been
    /// asked to cancel. Heartbeats are batched to the engine; this does not
    /// wait for one to be sent.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
    /// `TaskHeartbeat`.
    pub fn heartbeat(&self, heartbeat: &[u8]) -> Result<Vec<u8>> {
        let heartbeat = wire::task_heartbeat(heartbeat)?;
        let answer = self.host.heartbeat(&heartbeat.token, heartbeat.details);
        Ok(wire::encode(&answer))
    }

    /// Waits until the task with `token` is asked to cancel (`true`), or its
    /// outcome is reported (`false`).
    pub async fn task_cancelled(&self, token: &[u8]) -> bool {
        self.host.task_cancelled(token).await
    }

    /// Reports how a task attempt ended, an encoded
    /// `orcher.host.v1.TaskOutcome`: its value, or its failure.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
    /// `TaskOutcome`, an error for an outcome with neither a value nor a
    /// failure, and an error once the worker has stopped or when it runs no
    /// tasks.
    pub async fn complete_task(&self, outcome: &[u8]) -> Result<()> {
        let outcome = wire::task_outcome(outcome)?;
        self.host.complete_task(outcome).await
    }

    /// Appends chunks to a stream, an encoded `orcher.host.v1.StreamAppend`
    /// from a running task or an exclusive actor operation, and answers with
    /// an encoded `orcher.host.v1.StreamAppended`: each chunk's offset, and
    /// whether the task has been asked to cancel. Send each chunk once: the
    /// host numbers the chunks and resends a write that did not get through,
    /// so none is stored twice.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not a
    /// `StreamAppend`, for a writer the host does not hold, and for a shared
    /// actor operation; the engine's error once resending gives up.
    pub async fn append_stream(&self, append: &[u8]) -> Result<Vec<u8>> {
        let append = wire::stream_append(append)?;
        let appended = self.host.append_stream(append).await?;
        Ok(wire::encode(&appended))
    }

    /// The next actor operation to run, once there is one: an encoded
    /// `orcher.host.v1.ActorOperation`. `None` once the worker has stopped,
    /// and at once for a worker that runs no actors.
    pub async fn next_actor_operation(&self) -> Option<Vec<u8>> {
        let operation = self.host.next_actor_operation().await?;
        Some(wire::encode(&operation))
    }

    /// Reports how an actor operation ended, an encoded
    /// `orcher.host.v1.ActorResult`: its value, or its failure with the type
    /// the language gave it.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`](crate::Error::Protocol) for bytes that are not an
    /// `ActorResult` or for a result of an operation the host does not hold,
    /// an error for a result with neither a value nor a failure, and an error
    /// once the worker has stopped or when it runs no actors.
    pub async fn complete_actor_operation(&self, result: &[u8]) -> Result<()> {
        let result = wire::actor_result(result)?;
        self.host.complete_actor_operation(result).await
    }

    /// The host itself, for what does not cross as a protocol message: its
    /// configuration, actor state, metrics and shutdown.
    pub fn host(&self) -> &Host {
        &self.host
    }
}
