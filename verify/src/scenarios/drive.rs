//! Runs the scenarios against an engine, through core's client, and judges
//! each by what a client observes.
//!
//! The judgement is sdk-rust's contract runner's (`contract/src/main.rs`),
//! kind by kind, with two differences that follow from the worker running
//! in another process:
//!
//! - "The workflow has parked" is read from the engine, not from the
//!   catalog's in-process marks: the run is open and waits on a timer or an
//!   event (`pending_timers` or `pending_events` in its description).
//! - What a scenario asserts about the worker's own process
//!   (`expect.observed`) is judged by what it leaves behind where a client
//!   can see it, or not at all; the report says which.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use futures::StreamExt;
use orcher_sdk_core::client::{ActorClient, StartWorkflowOpts, WorkflowClient, WorkflowHandle};
use orcher_sdk_core::{
    ConnectOptions, Connection, Error, WorkflowExecution, WorkflowIdReusePolicy, WorkflowStatus,
};
use serde_json::Value;

use super::workers::{Role, Worker};
use super::{
    json_matches, result_matches, within_bounds, Kind, Outcome, Scenario, Summary, Verdict,
};

/// Where and how to run the scenarios.
#[derive(Debug, Clone)]
pub struct Options {
    /// The engine's gRPC endpoint.
    pub server_url: String,
    /// The namespace, created when missing.
    pub namespace: String,
    /// The task queue the worker under test serves.
    pub task_queue: String,
    /// The SDK whose known gaps apply (`known_gap_sdks`).
    pub sdk: Option<String>,
    /// An API key for an engine that authenticates callers.
    pub api_key: Option<String>,
    /// How long to wait for a workflow to end.
    pub result_timeout: Duration,
    /// How many scenarios run at once.
    pub parallel: usize,
    /// The command that restarts the engine, for `kind: "engine_restart"`.
    pub restart_command: Option<String>,
    /// The command that starts the SDK's contract worker
    /// ([`workers`](super::workers)).
    /// With it, the runner serves `task_queue` with a worker of its own and
    /// runs the scenarios that start workers; without it, the worker under
    /// test already serves `task_queue` and those scenarios are skipped.
    pub worker_command: Option<String>,
}

/// Runs `scenarios` against the engine `options` names, writing a line per
/// scenario and the summary to `out`.
///
/// With `parallel` above one, the scenarios run that many at once in
/// catalog order, except the ones that restart the engine, which run alone
/// at the end. Each scenario is reported in that order, whenever the ones
/// before it have finished.
///
/// # Errors
///
/// An engine that cannot be reached, a namespace that cannot be made, or
/// writing to `out`. A scenario that goes wrong is a failed scenario, not an
/// error.
pub async fn run(
    scenarios: &[&Scenario],
    options: &Options,
    out: &mut impl std::io::Write,
) -> Result<Summary, String> {
    let mut connect =
        ConnectOptions::new(options.server_url.clone()).with_namespace(options.namespace.clone());
    if let Some(key) = &options.api_key {
        connect = connect.with_api_key(key.clone());
    }
    let connection = Connection::connect(connect)
        .await
        .map_err(|e| format!("cannot connect to {}: {e}", options.server_url))?;
    ensure_namespace(&connection, &options.namespace).await?;

    let engine = Engine {
        workflows: connection
            .workflow_client()
            .with_timeout(options.result_timeout + Duration::from_secs(10)),
        actors: connection.actor_client(),
        options,
    };

    // The worker under test, when the runner starts it.
    let worker = match &options.worker_command {
        Some(command) => Some(Worker::start(
            command,
            options,
            &options.task_queue,
            Role::Full,
        )?),
        None => None,
    };

    let parallel = options.parallel.max(1);
    let restarts = |s: &&&Scenario| Kind::named(s.kind.as_deref()) == Some(Kind::EngineRestart);
    let (first, last): (Vec<&&Scenario>, Vec<&&Scenario>) = if parallel > 1 {
        scenarios.iter().partition(|s| !restarts(s))
    } else {
        (scenarios.iter().collect(), Vec::new())
    };

    let mut summary = Summary::default();
    for (batch, width) in [(first, parallel), (last, 1)] {
        let mut verdicts = futures::stream::iter(batch)
            .map(|scenario| {
                let engine = &engine;
                async move { (*scenario, engine.verdict(scenario).await) }
            })
            .buffered(width);
        while let Some((scenario, verdict)) = verdicts.next().await {
            summary
                .report(scenario, &verdict, out)
                .map_err(|e| e.to_string())?;
            out.flush().map_err(|e| e.to_string())?;
        }
    }
    if let Some(worker) = worker {
        worker.stop().await;
    }
    summary
        .finish(scenarios.len(), out)
        .map_err(|e| e.to_string())?;
    Ok(summary)
}

/// Creates `name` unless it exists.
async fn ensure_namespace(connection: &Connection, name: &str) -> Result<(), String> {
    let namespaces = connection.namespace_client();
    if namespaces.get_namespace(name).await.is_ok() {
        return Ok(());
    }
    match namespaces.create_namespace(name, 7).await {
        Ok(_) => Ok(()),
        // Made by someone else in the meantime.
        Err(e) if e.to_string().contains("already exists") => Ok(()),
        Err(e) => Err(format!("cannot create namespace {name:?}: {e}")),
    }
}

/// A key no other scenario of this or another run has: the catalog's
/// workflows and actors keep what they observe under it.
fn fresh_key(prefix: &str) -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    format!(
        "{prefix}-{nanos}-{}",
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// `input` with `key` set on it, as the keyed workflows of the catalog take.
fn keyed(input: &Value, key: &str) -> Value {
    let mut input = if input.is_object() {
        input.clone()
    } else {
        serde_json::json!({})
    };
    input["key"] = Value::String(key.to_string());
    input
}

fn mismatch(what: &str, expected: &Value, actual: &Value) -> String {
    format!("{what}\n    expected: {expected}\n    actual:   {actual}")
}

/// A check's result: `Err` says what failed.
type Check = Result<Outcome, String>;

/// Matches the details of the last heartbeat each task type's code sent, as
/// the engine recorded them, against `expected` (task type to JSON). Judged
/// on the last attempt of each type the run scheduled.
async fn check_heartbeat_details(
    handle: &WorkflowHandle,
    expected: &std::collections::HashMap<String, Value>,
) -> Result<(), String> {
    if expected.is_empty() {
        return Ok(());
    }
    let tasks = handle
        .task_executions()
        .await
        .map_err(|e| format!("reading the run's task executions: {e}"))?;
    let mut task_types: Vec<&String> = expected.keys().collect();
    task_types.sort();
    for task_type in task_types {
        let wanted = &expected[task_type];
        let last = tasks
            .iter()
            .filter(|t| &t.task_type == task_type)
            .max_by_key(|t| t.attempt)
            .ok_or_else(|| format!("the run scheduled no task of type {task_type}"))?;
        let recorded = last.heartbeat_details.as_deref().ok_or_else(|| {
            format!(
                "task {task_type} (attempt {}) has no heartbeat details recorded: \
                 its code's heartbeats did not carry them to the engine",
                last.attempt
            )
        })?;
        let actual: Value = serde_json::from_str(recorded).map_err(|e| {
            format!("task {task_type}'s heartbeat details are not JSON ({e}): {recorded}")
        })?;
        if !json_matches(wanted, &actual) {
            return Err(mismatch(
                &format!("task {task_type}'s heartbeat details mismatch"),
                wanted,
                &actual,
            ));
        }
    }
    Ok(())
}

/// How long a doomed worker's task has to take it down.
const CRASH_WAIT: Duration = Duration::from_secs(30);

/// How much longer than the result timeout a crashed task's workflow is
/// given to complete: the engine must first time the dead attempt out.
const RECOVERY_ALLOWANCE: Duration = Duration::from_secs(120);

/// The task `cancel_queued_task` parks on, which no worker can start yet.
const QUEUED_TASK: &str = "cancel_queued";

/// The task its cancellation handler runs.
const CLEANUP_TASK: &str = "cancel_queued_cleanup";

/// What showed a held scenario's run had got to the replay to be held.
enum Replayed {
    /// Its first child completed.
    Child,
    /// It starts no child: every task it scheduled, this many, completed.
    Tasks(usize),
}

/// How long a run waiting on nothing the engine describes is given to reach
/// its wait, before an event scenario takes it as parked out of sight.
const SETTLE: Duration = Duration::from_secs(3);

/// What became of a run the scenario waits to see parked.
enum Parking {
    /// The engine describes it waiting on a timer or an event.
    Seen,
    /// Open, and waiting on nothing the engine describes, after the settle
    /// time.
    Unseen,
    /// It ended first.
    Ended(WorkflowStatus),
    /// Not parked within the result timeout.
    Never,
}

struct Engine<'a> {
    workflows: WorkflowClient,
    actors: ActorClient,
    options: &'a Options,
}

impl Engine<'_> {
    async fn verdict(&self, scenario: &Scenario) -> Verdict {
        let outcome = match self.check(scenario).await {
            Ok(outcome) => outcome,
            Err(why) => Outcome::Failed(why),
        };
        Verdict::of(
            outcome,
            scenario.applicable_gap(self.options.sdk.as_deref()),
        )
    }

    async fn check(&self, scenario: &Scenario) -> Check {
        if let Some(why) = scenario.needs_workers() {
            if self.options.worker_command.is_none() {
                return Ok(Outcome::Skipped(why.to_string()));
            }
        }
        let kind = Kind::named(scenario.kind.as_deref()).ok_or_else(|| {
            format!(
                "unknown scenario kind {:?}",
                scenario.kind.as_deref().unwrap_or("")
            )
        })?;
        match kind {
            Kind::Workflow => self.workflow(scenario).await,
            Kind::Actor => self.actor(scenario).await,
            Kind::Reset => self.reset(scenario).await,
            Kind::ClientError => self.client_error(scenario).await,
            Kind::Event => self.event(scenario).await,
            Kind::Cancel => self.cancel(scenario).await,
            Kind::WorkflowIdReuse => self.workflow_id_reuse(scenario).await,
            Kind::NonDeterminismHeld => self.held(scenario).await,
            Kind::EngineRestart => self.engine_restart(scenario).await,
            Kind::LongActivation => self.long_activation(scenario).await,
            Kind::CancelQueuedTask => self.cancel_queued_task(scenario).await,
            Kind::WorkerCrash => self.worker_crash(scenario).await,
        }
    }

    fn deadline(&self) -> Duration {
        self.options.result_timeout
    }

    /// Starts `workflow` as `workflow_id` on the worker's queue, its input
    /// as plain JSON.
    async fn start(
        &self,
        workflow: &str,
        input: &Value,
        workflow_id: &str,
        policy: Option<WorkflowIdReusePolicy>,
    ) -> Result<WorkflowHandle, Error> {
        self.start_on(
            &self.options.task_queue,
            workflow,
            input,
            workflow_id,
            policy,
        )
        .await
    }

    /// Starts `workflow` as `workflow_id` on `task_queue`, its input as
    /// plain JSON.
    async fn start_on(
        &self,
        task_queue: &str,
        workflow: &str,
        input: &Value,
        workflow_id: &str,
        policy: Option<WorkflowIdReusePolicy>,
    ) -> Result<WorkflowHandle, Error> {
        let bytes = serde_json::to_vec(input).expect("JSON encodes");
        let mut opts = StartWorkflowOpts::new(workflow_id, workflow, task_queue.to_string(), bytes);
        if let Some(policy) = policy {
            opts = opts.with_id_reuse_policy(policy);
        }
        self.workflows.start_workflow_with_options(opts).await
    }

    async fn result(&self, handle: &WorkflowHandle) -> Result<Value, Error> {
        handle.result_with_timeout::<Value>(self.deadline()).await
    }

    /// Waits until the run is open and waits on a timer or an event, as the
    /// engine describes it: what the catalog's workflows do once they have
    /// parked.
    ///
    /// The engine describes a pending timer, but not a workflow parked on an
    /// event alone. With `settle`, a run still open and seen waiting on
    /// nothing after it is taken as parked out of sight
    /// ([`Parking::Unseen`]); without, it never parks.
    async fn parked(&self, handle: &WorkflowHandle, settle: Option<Duration>) -> Parking {
        let started = Instant::now();
        while started.elapsed() < self.deadline() {
            if let Ok(description) = handle.describe().await {
                if description.status.is_terminal() {
                    return Parking::Ended(description.status);
                }
                if description.status == WorkflowStatus::Running
                    && (description.pending_timers > 0 || description.pending_events > 0)
                {
                    return Parking::Seen;
                }
            }
            if settle.is_some_and(|settle| started.elapsed() >= settle) {
                return Parking::Unseen;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Parking::Never
    }

    /// Start the workflow, wait for its end, and match status, result,
    /// failure message and wall clock.
    async fn workflow(&self, scenario: &Scenario) -> Check {
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("workflow scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("workflow scenario missing `expect`")?;

        let started_at = Instant::now();
        let handle = self
            .start(workflow, &scenario.input, &fresh_key("verify"), None)
            .await
            .map_err(|e| format!("starting workflow {workflow}: {e}"))?;
        let outcome = self.result(&handle).await;

        match (expect.status.as_str(), outcome) {
            ("completed", Ok(result)) => {
                // A durable timer must wait, and not far longer than asked.
                let elapsed_ms = started_at.elapsed().as_millis();
                expect.check_elapsed_bounds(elapsed_ms)?;
                if !result_matches(expect, &result) {
                    return Err(mismatch("result mismatch", &expect.result, &result));
                }
                check_heartbeat_details(&handle, &expect.task_heartbeat_details).await?;
                Ok(Outcome::Passed)
            }
            ("completed", Err(e)) => Err(format!("expected completion but workflow failed: {e}")),
            ("failed", Err(e)) => {
                if let Some(wanted) = expect.error_contains.as_deref() {
                    let surfaced = e.to_string();
                    if !surfaced.contains(wanted) {
                        return Err(format!(
                            "failed as expected, but the message did not survive\n    wanted substring: {wanted}\n    surfaced:         {surfaced}"
                        ));
                    }
                }
                Ok(Outcome::Passed)
            }
            ("failed", Ok(result)) => Err(format!(
                "expected failure but workflow completed with: {result}"
            )),
            (other, _) => Err(format!("unknown expected status '{other}'")),
        }
    }

    /// Run to completion, reset to `reset_to_event_id`, and match what the
    /// successor run returns.
    async fn reset(&self, scenario: &Scenario) -> Check {
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("reset scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("reset scenario missing `expect`")?;
        let target = scenario
            .reset_to_event_id
            .ok_or("reset scenario missing `reset_to_event_id`")?;

        let workflow_id = fresh_key("verify-reset");
        let handle = self
            .start(workflow, &scenario.input, &workflow_id, None)
            .await
            .map_err(|e| format!("starting workflow {workflow}: {e}"))?;
        self.result(&handle)
            .await
            .map_err(|e| format!("original run did not complete: {e}"))?;

        let successor_run = handle
            .reset(target, "orcher-verify reset")
            .await
            .map_err(|e| format!("reset rejected: {e}"))?;
        if successor_run.is_empty() {
            return Err(
                "reset returned an empty execution id (reported success without resetting)"
                    .to_string(),
            );
        }
        let successor = WorkflowHandle::new(
            self.workflows.clone(),
            WorkflowExecution::new(workflow_id, successor_run.clone()),
        );
        let result = self
            .result(&successor)
            .await
            .map_err(|e| format!("successor run {successor_run} did not complete: {e}"))?;

        if expect.status != "completed" {
            return Err(format!(
                "reset scenarios only support an expected status of 'completed', got '{}'",
                expect.status
            ));
        }
        if super::json_matches(&expect.result, &result) {
            Ok(Outcome::Passed)
        } else {
            Err(mismatch(
                "successor result mismatch",
                &expect.result,
                &result,
            ))
        }
    }

    /// For each step, `parallel` concurrent invocations on a fresh key, each
    /// result matched against `expect_each`.
    async fn actor(&self, scenario: &Scenario) -> Check {
        let actor = scenario
            .actor
            .as_deref()
            .ok_or("actor scenario missing `actor`")?;
        let key = fresh_key("verify");
        for step in &scenario.steps {
            // A call carries one argument value, sent as it is (sdk-core#149).
            let payload = serde_json::to_vec(&step.input).expect("JSON encodes");
            let invocations = (0..step.parallel).map(|_| {
                self.actors.invoke_operation(
                    actor.to_string(),
                    key.clone(),
                    step.operation.clone(),
                    payload.clone(),
                    None,
                    None,
                )
            });
            for outcome in futures::future::join_all(invocations).await {
                let bytes =
                    outcome.map_err(|e| format!("invoking operation {}: {e}", step.operation))?;
                let result: Value = serde_json::from_slice(&bytes)
                    .map_err(|e| format!("operation {} returned no JSON: {e}", step.operation))?;
                if !super::json_matches(&step.expect_each, &result) {
                    return Err(mismatch(
                        &format!("result mismatch on {}", step.operation),
                        &step.expect_each,
                        &result,
                    ));
                }
            }
        }
        Ok(Outcome::Passed)
    }

    /// Make the named failing call and match the error code it reports.
    async fn client_error(&self, scenario: &Scenario) -> Check {
        let expected = scenario
            .expect
            .as_ref()
            .and_then(|e| e.error_code.clone())
            .ok_or("client_error scenario missing `expect.error_code`")?;
        let call = scenario
            .client_call
            .as_deref()
            .ok_or("client_error scenario missing `client_call`")?;
        let outcome = match call {
            "status_of_missing_workflow" => self
                .workflows
                .get_workflow_status(fresh_key("verify-missing"), None)
                .await
                .map(|_| ()),
            other => return Err(format!("unknown client_call: {other}")),
        };
        match outcome {
            Ok(()) => Err(format!(
                "expected the call to fail with {expected}, but it succeeded"
            )),
            Err(e) => {
                let actual = e.code().as_str();
                if actual == expected {
                    Ok(Outcome::Passed)
                } else {
                    Err(format!(
                        "expected error code {expected}, got {actual} ({e})"
                    ))
                }
            }
        }
    }

    /// Start the workflow, wait for it to park, wake it with the event by
    /// workflow id alone, and match the result and its bounds.
    async fn event(&self, scenario: &Scenario) -> Check {
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("event scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("event scenario missing `expect`")?;
        let event_name = scenario
            .event_name
            .as_deref()
            .ok_or("event scenario missing `event_name`")?;

        let key = fresh_key("verify");
        let workflow_id = format!("verify-event-{key}");
        let started_at = Instant::now();
        let handle = self
            .start(workflow, &keyed(&scenario.input, &key), &workflow_id, None)
            .await
            .map_err(|e| format!("starting workflow {workflow}: {e}"))?;

        let seen = match self.parked(&handle, Some(SETTLE)).await {
            Parking::Seen => true,
            Parking::Unseen => false,
            Parking::Ended(status) => {
                return Err(format!(
                    "the workflow ended {status:?} before the event (the wait was not reached, or the activation failed)"
                ))
            }
            Parking::Never => {
                return Err(
                    "the workflow never parked (the wait was not reached, or the activation failed)"
                        .to_string(),
                )
            }
        };
        // Let the engine record the parking completion first, so the event
        // wakes a parked workflow rather than meeting its first activation.
        tokio::time::sleep(Duration::from_millis(500)).await;

        // By workflow id alone: a caller holding a business key has no run id.
        self.workflows
            .send_event(
                workflow_id.clone(),
                None,
                event_name,
                scenario.event_payload.clone(),
            )
            .await
            .map_err(|e| format!("sending the event: {e}"))?;

        let result = match self.result(&handle).await {
            Ok(result) => result,
            Err(e) => {
                // Leave no parked run behind.
                let _ = handle.cancel().await;
                return Err(format!("expected completion after the event but got: {e}"));
            }
        };
        expect.check_elapsed_bounds(started_at.elapsed().as_millis())?;
        if !super::json_matches(&expect.result, &result) {
            return Err(mismatch("result mismatch", &expect.result, &result));
        }
        within_bounds(&expect.result_at_most, &result)?;
        Ok(if seen {
            Outcome::Passed
        } else {
            Outcome::PassedInPart(format!(
                "the engine describes no wait on an event, so the workflow was taken as parked once \
                 open for {}s; that the event woke a parked run, rather than reaching its first \
                 activation, is not observed",
                SETTLE.as_secs()
            ))
        })
    }

    /// Start the workflow, cancel it once it has parked, and match how it
    /// ended: cancelled, or completed with a result after cleaning up.
    async fn cancel(&self, scenario: &Scenario) -> Check {
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("cancel scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("cancel scenario missing `expect`")?;

        let key = fresh_key("verify");
        let handle = self
            .start(
                workflow,
                &keyed(&scenario.input, &key),
                &fresh_key("verify-cancel"),
                None,
            )
            .await
            .map_err(|e| format!("starting workflow {workflow}: {e}"))?;

        // The catalog's cancel workflows park on a sleep, which the engine
        // describes; one that is never seen parked fails.
        if !matches!(self.parked(&handle, None).await, Parking::Seen) {
            let _ = handle.cancel().await;
            return Err("the workflow never parked".to_string());
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
        handle
            .cancel()
            .await
            .map_err(|e| format!("cancelling the workflow: {e}"))?;

        match expect.status.as_str() {
            "cancelled" => {
                let until = Instant::now() + self.deadline();
                loop {
                    match handle
                        .status()
                        .await
                        .map_err(|e| format!("reading the status: {e}"))?
                    {
                        WorkflowStatus::Cancelled => return Ok(Outcome::Passed),
                        WorkflowStatus::Running if Instant::now() < until => {
                            tokio::time::sleep(Duration::from_millis(200)).await;
                        }
                        other => {
                            return Err(format!("expected the workflow cancelled, it is {other:?}"))
                        }
                    }
                }
            }
            "completed" => {
                let result = self
                    .result(&handle)
                    .await
                    .map_err(|e| format!("expected completion after cleanup but got: {e}"))?;
                if super::json_matches(&expect.result, &result) {
                    Ok(Outcome::Passed)
                } else {
                    Err(mismatch("result mismatch", &expect.result, &result))
                }
            }
            other => Err(format!(
                "unknown expected status '{other}' for a cancel scenario"
            )),
        }
    }

    /// Start one id, start it again while it runs (refused, naming the
    /// run), let it complete, start it again reusing only after a failure
    /// (refused the same way), then plainly (a new run, which completes).
    async fn workflow_id_reuse(&self, scenario: &Scenario) -> Check {
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("workflow_id_reuse scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("workflow_id_reuse scenario missing `expect`")?;
        let expected_code = expect
            .error_code
            .as_deref()
            .ok_or("workflow_id_reuse scenario missing `expect.error_code`")?;

        let workflow_id = fresh_key("verify-reuse");
        let start = |policy| self.start(workflow, &scenario.input, &workflow_id, policy);
        let refused = |outcome: Result<WorkflowHandle, Error>,
                       in_the_way: &str,
                       when: &str|
         -> Result<(), String> {
            match outcome {
                Ok(handle) => Err(format!(
                    "{when}: the start was accepted as run {:?}",
                    handle.run_id()
                )),
                Err(e) => {
                    let code = e.code().as_str();
                    if code != expected_code {
                        return Err(format!(
                            "{when}: expected {expected_code}, got {code} ({e})"
                        ));
                    }
                    match e {
                        Error::WorkflowAlreadyExists {
                            run_id: Some(ref run_id),
                            ..
                        } if run_id == in_the_way => Ok(()),
                        other => Err(format!(
                            "{when}: the refusal does not name run {in_the_way}: {other:?}"
                        )),
                    }
                }
            }
        };
        let completes = |result: Result<Value, Error>, which: &str| -> Result<(), String> {
            let result = result.map_err(|e| format!("the {which} run did not complete: {e}"))?;
            if super::json_matches(&expect.result, &result) {
                Ok(())
            } else {
                Err(mismatch(
                    &format!("the {which} run's result"),
                    &expect.result,
                    &result,
                ))
            }
        };

        let first = start(None)
            .await
            .map_err(|e| format!("starting workflow {workflow}: {e}"))?;
        let first_run = first.run_id().to_string();
        if first_run.is_empty() {
            return Err("the first start returned no run id".to_string());
        }
        refused(
            start(None).await,
            &first_run,
            "a second start while it runs",
        )?;
        completes(self.result(&first).await, "first")?;
        refused(
            start(Some(WorkflowIdReusePolicy::AllowDuplicateFailedOnly)).await,
            &first_run,
            "reusing only after a failure, once it completed",
        )?;
        let again = start(Some(WorkflowIdReusePolicy::AllowDuplicate))
            .await
            .map_err(|e| format!("starting it again once it completed: {e}"))?;
        if again.run_id() == first_run {
            return Err("the new start reported the first run's id".to_string());
        }
        completes(self.result(&again).await, "second")?;
        Ok(Outcome::Passed)
    }

    /// Start a workflow whose replay names its child differently, and check
    /// the run is held rather than carried on.
    ///
    /// sdk-rust's runner reads, in the worker's process, that the workflow
    /// was replayed and how many times its child ran. A client reads what
    /// those leave in the engine instead: the catalog names the child
    /// `<key>-child-<n>`, `n` counting the parent's activations in the
    /// worker, so the first child is `<key>-child-1`, and a replay let
    /// through would start `<key>-child-2`. Once the first child has
    /// completed (the engine resumes the parent with its result: the replay
    /// under test), the run is watched for `hold_ms`; then it must still be
    /// running and no second child may exist. That the worker did replay it
    /// is not seen, which the report says. The run is terminated after.
    async fn held(&self, scenario: &Scenario) -> Check {
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("held scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("held scenario missing `expect`")?;
        let expected_status = match expect.status.as_str() {
            "running" => WorkflowStatus::Running,
            other => {
                return Err(format!(
                    "unknown expected status '{other}' for a held scenario"
                ))
            }
        };

        let key = fresh_key("verify");
        let handle = self
            .start(
                workflow,
                &keyed(&scenario.input, &key),
                &fresh_key("verify-held"),
                None,
            )
            .await
            .map_err(|e| format!("starting workflow {workflow}: {e}"))?;

        let outcome = async {
            let first_child = format!("{key}-child-1");
            let by = self.replayed(&handle, &first_child).await?;
            tokio::time::sleep(Duration::from_millis(scenario.hold_ms.unwrap_or(5_000))).await;

            let status = handle
                .status()
                .await
                .map_err(|e| format!("reading the status: {e}"))?;
            if status != expected_status {
                let ended = match status {
                    WorkflowStatus::Completed => match handle.result::<Value>().await {
                        Ok(result) => format!(" with {result}"),
                        Err(e) => format!(" ({e})"),
                    },
                    _ => String::new(),
                };
                return Err(format!(
                    "expected the run held {expected_status:?}, it is {status:?}{ended}"
                ));
            }
            match by {
                Replayed::Child => {
                    let second_child = format!("{key}-child-2");
                    match self.workflows.get_workflow_status(&second_child, None).await {
                        Err(Error::WorkflowNotFound { .. }) => {}
                        Ok(status) => {
                            return Err(format!(
                                "a second child {second_child} was started ({status:?}): the replay was let through"
                            ))
                        }
                        Err(e) => return Err(format!("reading the child {second_child}: {e}")),
                    }
                    Ok(Outcome::PassedInPart(format!(
                        "`expect.observed` ({}) is in the worker's process; judged instead by the \
                         first child completing and no second child, `<key>-child-2`, starting. \
                         That the worker replayed the run is not observed.",
                        expect.observed
                    )))
                }
                Replayed::Tasks(before) => {
                    let after = handle
                        .task_executions()
                        .await
                        .map_err(|e| format!("reading the run's task executions: {e}"))?;
                    if after.len() != before {
                        let ran: Vec<String> = after
                            .iter()
                            .map(|t| format!("{} (attempt {}, {})", t.task_type, t.attempt, t.status))
                            .collect();
                        return Err(format!(
                            "the run scheduled tasks after it was held, {before} before and {} \
                             after: the replay was let through. Tasks: {}",
                            after.len(),
                            ran.join(", ")
                        ));
                    }
                    Ok(Outcome::PassedInPart(format!(
                        "`expect.observed` ({}) is in the worker's process; judged instead by the \
                         run's tasks: every task it scheduled completed, and none was scheduled \
                         while it was held. That the worker replayed the run is not observed.",
                        expect.observed
                    )))
                }
            }
        }
        .await;

        let _ = handle.terminate("orcher-verify: held run checked").await;
        outcome
    }

    /// Waits until the run has done the work its code does before the
    /// replay that is to be held: the first child, `first_child`, has
    /// completed, or, for a run that starts no child, every task the run
    /// scheduled has completed and the run, still running, has had nothing
    /// pending for a second. Says which, and for tasks how many there were.
    async fn replayed(
        &self,
        handle: &WorkflowHandle,
        first_child: &str,
    ) -> Result<Replayed, String> {
        let until = Instant::now() + self.deadline();
        let mut quiet_since: Option<(Instant, usize)> = None;
        loop {
            match self.workflows.get_workflow_status(first_child, None).await {
                Ok(WorkflowStatus::Completed) => return Ok(Replayed::Child),
                Ok(WorkflowStatus::Running) | Err(Error::WorkflowNotFound { .. }) => {}
                Ok(other) => {
                    return Err(format!(
                        "the child {first_child} ended {other:?}, not completed"
                    ))
                }
                Err(e) => return Err(format!("reading the child {first_child}: {e}")),
            }
            let tasks = handle.task_executions().await.unwrap_or_default();
            let description = handle.describe().await.ok();
            let quiet = !tasks.is_empty()
                && tasks.iter().all(|t| t.status == "completed")
                && description
                    .is_some_and(|d| d.status == WorkflowStatus::Running && d.pending_tasks == 0);
            quiet_since = match (quiet, quiet_since) {
                (false, _) => None,
                (true, Some((since, n))) if n == tasks.len() => {
                    if since.elapsed() >= Duration::from_secs(1) {
                        return Ok(Replayed::Tasks(n));
                    }
                    Some((since, n))
                }
                (true, _) => Some((Instant::now(), tasks.len())),
            };
            if Instant::now() >= until {
                return Err(format!(
                    "the run never got to the replay: the child {first_child} never completed, \
                     and its tasks never all completed with nothing pending"
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    /// Start the workflow with `workflow_task_timeout_ms`, shorter than the
    /// one activation its code runs in, and expect it to complete with the
    /// result asked for, no sooner than its steps take one after another.
    async fn long_activation(&self, scenario: &Scenario) -> Check {
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("long activation scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("long activation scenario missing `expect`")?;
        let task_timeout_ms = scenario
            .workflow_task_timeout_ms
            .ok_or("long activation scenario missing `workflow_task_timeout_ms`")?;
        if expect.status != "completed" {
            return Err(format!(
                "unknown expected status '{}' for a long activation",
                expect.status
            ));
        }

        let key = fresh_key("verify");
        let input = keyed(&scenario.input, &key);
        let bytes = serde_json::to_vec(&input).expect("JSON encodes");
        let opts = StartWorkflowOpts::new(
            fresh_key("verify-long"),
            workflow,
            self.options.task_queue.clone(),
            bytes,
        )
        .with_task_timeout(Duration::from_millis(task_timeout_ms));
        let started_at = Instant::now();
        let handle = self
            .workflows
            .start_workflow_with_options(opts)
            .await
            .map_err(|e| format!("starting workflow {workflow}: {e}"))?;
        // A run handed out again each time its task timeout passes, every
        // activation running the steps from the first, never completes.
        let result = self
            .result(&handle)
            .await
            .map_err(|e| format!("expected completion but got: {e}"))?;
        if !result_matches(expect, &result) {
            return Err(mismatch("result mismatch", &expect.result, &result));
        }
        let steps = scenario.input.get("steps").and_then(Value::as_u64);
        let step_ms = scenario.input.get("step_ms").and_then(Value::as_u64);
        if let (Some(steps), Some(step_ms)) = (steps, step_ms) {
            let least = u128::from(steps * step_ms);
            let took = started_at.elapsed().as_millis();
            if took < least {
                return Err(format!(
                    "completed in {took}ms, sooner than its {steps} steps of {step_ms}ms one after \
                     another: the steps did not run"
                ));
            }
        }
        Ok(Outcome::PassedInPart(format!(
            "`expect.observed` ({}) is in the worker's process; judged instead by the run \
             completing, with its result, after its task timeout ({task_timeout_ms}ms) had \
             passed. That it took one activation, and ran each step once, is not observed.",
            expect.observed
        )))
    }

    /// Restart the engine with the restart command, then start a workflow
    /// and expect the worker, untouched, to complete it. Skipped without a
    /// restart command: nothing else can restart an engine this did not
    /// start.
    async fn engine_restart(&self, scenario: &Scenario) -> Check {
        let Some(command) = self.options.restart_command.as_deref() else {
            return Ok(Outcome::Skipped(
                "no restart command: pass --restart-command or set ORCHER_CONTRACT_RESTART_CMD"
                    .to_string(),
            ));
        };
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("engine_restart scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("engine_restart scenario missing `expect`")?;

        let status = tokio::process::Command::new("sh")
            .arg("-c")
            .arg(command)
            .status()
            .await
            .map_err(|e| format!("running the restart command: {e}"))?;
        if !status.success() {
            return Err(format!("restart command failed with {status}"));
        }
        // Recovery is the assertion: nothing here touches the worker.
        tokio::time::sleep(Duration::from_secs(5)).await;

        // The runner's own connection may still be the one the restart cut:
        // its first call then fails, and the next reconnects.
        // The worker's recovery is under test, not the runner's.
        let workflow_id = fresh_key("verify-restart");
        let mut attempts = 0;
        let handle = loop {
            attempts += 1;
            match self
                .start(workflow, &scenario.input, &workflow_id, None)
                .await
            {
                Ok(handle) => break handle,
                Err(e) if attempts < 5 && e.is_retryable() => {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
                Err(e) => {
                    return Err(format!(
                        "starting workflow {workflow} after the restart: {e}"
                    ))
                }
            }
        };
        let result = self.result(&handle).await.map_err(|e| {
            format!("the worker never picked the workflow up after the engine restart: {e}")
        })?;
        if super::json_matches(&expect.result, &result) {
            Ok(Outcome::Passed)
        } else {
            Err(mismatch("result mismatch", &expect.result, &result))
        }
    }

    /// The worker command, which a scenario that starts workers needs.
    fn worker_command(&self) -> Result<&str, String> {
        self.options
            .worker_command
            .as_deref()
            .ok_or_else(|| "needs --worker-command".to_string())
    }

    /// A task that kills its worker process is retried on another.
    ///
    /// The workflow runs on a queue of its own, served by a worker started
    /// doomed: its crash task exits the process. Once that process has
    /// ended by itself, whatever its exit status, a second worker is started
    /// on the queue and the workflow must complete there with the result.
    /// Only the engine's heartbeat timeout recovers the attempt that died,
    /// so the wait allows for an engine at its defaults: a minute's timeout
    /// and a thirty-second sweep.
    async fn worker_crash(&self, scenario: &Scenario) -> Check {
        let command = self.worker_command()?;
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("worker_crash scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("worker_crash scenario missing `expect`")?;
        let task_queue = fresh_key("verify-crash");

        let mut doomed = Worker::start(command, self.options, &task_queue, Role::Doomed)?;
        let handle = match self
            .start_on(
                &task_queue,
                workflow,
                &scenario.input,
                &fresh_key("verify"),
                None,
            )
            .await
        {
            Ok(handle) => handle,
            Err(e) => {
                doomed.stop().await;
                return Err(format!("starting workflow {workflow}: {e}"));
            }
        };

        let started = Instant::now();
        while !doomed.exited() {
            if started.elapsed() > CRASH_WAIT {
                doomed.stop().await;
                let _ = handle.cancel().await;
                return Err(format!(
                    "the task never took its worker down: the doomed worker was still running \
                     after {}s",
                    CRASH_WAIT.as_secs()
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }

        let survivor = Worker::start(command, self.options, &task_queue, Role::Full)?;
        let outcome = handle
            .result_with_timeout::<Value>(self.deadline() + RECOVERY_ALLOWANCE)
            .await;
        survivor.stop().await;

        let result = outcome
            .map_err(|e| format!("the task was never retried after its worker died: {e}"))?;
        if json_matches(&expect.result, &result) {
            Ok(Outcome::Passed)
        } else {
            Err(mismatch("result mismatch", &expect.result, &result))
        }
    }

    /// A workflow parked on a task no worker can start yet is cancelled:
    /// the queued task must never start, and the cleanup its cancellation
    /// handler schedules afterwards must run.
    ///
    /// The workflow runs on a queue of its own, served by a worker that runs
    /// no tasks, so the task it schedules waits. Once the engine lists that
    /// task, the run is cancelled, and only then is a worker that runs tasks
    /// started on the queue. What `expect.observed` asserts is read from the
    /// engine's record of the run's tasks: `queued_task_ran`, whether a
    /// worker ever claimed the queued task (`cancel_queued`); `cleanup_ran`, whether the
    /// cleanup (`cancel_queued_cleanup`) completed; and `queued_task_wait`,
    /// how the workflow's wait on the queued task ended, which the workflow
    /// hands its cleanup and the cleanup reports as the details of its
    /// heartbeat.
    async fn cancel_queued_task(&self, scenario: &Scenario) -> Check {
        let command = self.worker_command()?;
        let workflow = scenario
            .workflow
            .as_deref()
            .ok_or("cancel_queued_task scenario missing `workflow`")?;
        let expect = scenario
            .expect
            .as_ref()
            .ok_or("cancel_queued_task scenario missing `expect`")?;
        let task_queue = fresh_key("verify-queued");
        let key = fresh_key("verify");

        let mut workers = vec![Worker::start(
            command,
            self.options,
            &task_queue,
            Role::NoTasks,
        )?];
        let outcome = async {
            let handle = self
                .start_on(
                    &task_queue,
                    workflow,
                    &keyed(&scenario.input, &key),
                    &key,
                    None,
                )
                .await
                .map_err(|e| format!("starting workflow {workflow}: {e}"))?;

            // Parked: the engine lists the queued task, which no worker can
            // start.
            let started = Instant::now();
            loop {
                let tasks = handle.task_executions().await.unwrap_or_default();
                if tasks.iter().any(|t| t.task_type == QUEUED_TASK) {
                    break;
                }
                if started.elapsed() > self.deadline() {
                    let _ = handle.cancel().await;
                    return Err(format!("the workflow never scheduled {QUEUED_TASK}"));
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            // The request comes after the activation that scheduled the task
            // is recorded, as it does for a task queued for real.
            tokio::time::sleep(Duration::from_millis(500)).await;
            handle
                .cancel()
                .await
                .map_err(|e| format!("cancelling the workflow: {e}"))?;
            workers.push(Worker::start(
                command,
                self.options,
                &task_queue,
                Role::Full,
            )?);

            let until = Instant::now() + self.deadline();
            loop {
                match handle.status().await {
                    Ok(WorkflowStatus::Cancelled) => break,
                    Ok(WorkflowStatus::Running) | Err(_) if Instant::now() < until => {
                        tokio::time::sleep(Duration::from_millis(200)).await;
                    }
                    Ok(other) => {
                        return Err(format!("expected the workflow cancelled, it is {other:?}"))
                    }
                    Err(e) => return Err(format!("reading the run's status: {e}")),
                }
            }
            // A queued task the cancellation missed would be claimed by now.
            tokio::time::sleep(Duration::from_secs(1)).await;

            let tasks = handle
                .task_executions()
                .await
                .map_err(|e| format!("reading the run's task executions: {e}"))?;
            // Claimed by a worker: the engine also stamps a task it
            // cancels before it started as started.
            let queued_task_ran = tasks
                .iter()
                .any(|t| t.task_type == QUEUED_TASK && !t.worker_identity.is_empty());
            let cleanup = tasks
                .iter()
                .filter(|t| t.task_type == CLEANUP_TASK && t.status == "completed")
                .max_by_key(|t| t.attempt);
            let queued_task_wait = cleanup
                .and_then(|t| t.heartbeat_details.as_deref())
                .and_then(|details| serde_json::from_str::<Value>(details).ok())
                .and_then(|details| details.get("queued_task_wait").cloned())
                .unwrap_or(Value::Null);
            let observed = serde_json::json!({
                "queued_task_ran": queued_task_ran,
                "queued_task_wait": queued_task_wait,
                "cleanup_ran": cleanup.is_some(),
            });
            if json_matches(&expect.observed, &observed) {
                Ok(Outcome::Passed)
            } else {
                Err(mismatch("observed mismatch", &expect.observed, &observed))
            }
        }
        .await;
        for worker in workers {
            worker.stop().await;
        }
        outcome
    }
}
