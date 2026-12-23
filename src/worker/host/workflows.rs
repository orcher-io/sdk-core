//! Workflow activations, handed to the language by pull, as the kernel
//! protocol's messages.
//!
//! The language asks for its next activation, runs the workflow's code
//! against the resolved history it carries, and answers with every durable
//! call the code made. The kernel resolves the history on the way out
//! ([`crate::kernel::resolve`]) and turns the answer back into
//! commands on the way in ([`crate::kernel::execution_result`]).
//! The language never sees the journal.
//!
//! While the code runs, the language may hand over the calls it has made so
//! far ([`Workflows::checkpoint`]): the results of the inline steps among
//! them are then sent to the engine at once, so a crash later in the
//! activation does not run them again.

use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use crate::kernel;
use crate::proto::kernel::v1::{
    command, run_activation_result, Command as KernelCommand, ProtocolErrorKind, Resolution,
    RunActivation, RunActivationResult,
};
use crate::protocol::Command as BridgeCommand;
use crate::state::replayer::JournalSteps;
use crate::worker::drivers::StepResults;
use crate::worker::poll::scope::PollScope;
use crate::worker::{WorkflowExecutionTask, WorkflowWork, WorkflowWorkResult};
use crate::{Error, Result};
use orcher_proto::orcher::v1::JournalEntry;
use tokio::sync::mpsc;

/// An activation the language holds, and what its answer is sent with.
struct Held {
    /// The engine's id for the run, which the outcome is reported with.
    workflow_id: String,
    /// The id the run's users know it by, which logs name it by.
    client_workflow_id: String,
    run: kernel::RunBinding,
    task_token: Vec<u8>,
    stream_entry_id: Option<String>,
    /// Where finished steps' results go ahead of the answer, and what they
    /// are checked against first; `None` when they go with the answer only.
    ahead: Option<Ahead>,
    /// The last outcome the activation's run has, whether sent whole or as
    /// a continuation; `None` when the run cannot be held past it.
    last: Option<Resolution>,
    /// How far the activation's journal was read, when the language SDK
    /// keeps live runs: where the run's next activation carries on from.
    resolved: Option<kernel::Resolved>,
    /// Set when the activation went out as a continuation.
    continued: Option<Continued>,
    /// Set for a verify activation: its verify token.
    verify_token: Option<String>,
    /// Whether the activation told the SDK to hold the run after answering
    /// it, when the SDK follows the kernel's word on it.
    hold: bool,
    /// When the activation went out, or went out again whole.
    began: std::time::Instant,
    /// How many entries the journal it was resolved from has.
    entries: usize,
}

/// What a continuation was sent in place of.
struct Continued {
    /// The calls the run's code made in its earlier activations, every one
    /// satisfied by now: put ahead of the answer's own, so the answer is
    /// checked against the journal as a full replay's is.
    calls: Vec<KernelCommand>,
    /// The task the continuation was resolved from: the full activation,
    /// sent instead if the SDK no longer holds the run, is resolved from it
    /// only then.
    task: WorkflowExecutionTask,
}

/// A run whose code the language SDK holds suspended between activations.
struct LiveRun {
    /// The last outcome its code has been given.
    last: Resolution,
    /// Every call its code has made, marked satisfied, bare of the payloads
    /// a satisfied call never sends ([`bare`]).
    calls: Vec<KernelCommand>,
    /// How far its journal was read.
    resolved: kernel::Resolved,
    /// When it was last activated.
    activated: std::time::Instant,
}

/// The runs the language SDK holds, as far as the kernel knows: at most as
/// many as the SDK said it keeps.
///
/// An SDK that decides for itself drops the least recently activated run to
/// hold another, and the kernel follows it. One that follows the kernel's
/// word (`Capabilities.kernel_holds_live_runs`) is told which runs to hold
/// and which to drop: the kernel then gives places to runs in turns. A run
/// keeps its place for its turn while it stays active, and gives it to the
/// next run once its turn is over or it has been idle. While every place is
/// taken and no turn is over, the worker polls only for the runs it holds,
/// so the others wait in the engine's queue instead of being replayed whole
/// on every step; once a turn ends it polls for any run, and the engine
/// hands it the one that has waited longest.
struct LiveRuns {
    runs: lru::LruCache<String, LiveRun>,
    /// Set when the SDK follows the kernel's word on which runs it holds.
    told: Option<Told>,
}

/// What the kernel keeps of an SDK it tells which runs to hold.
struct Told {
    max: usize,
    /// How long a held run goes unactivated before its place may go to
    /// another.
    idle_after: std::time::Duration,
    /// Runs told to hold, whose activations have not been answered yet.
    reserved: HashSet<String>,
    /// Runs no longer held that the SDK has not been told of yet.
    released: Vec<String>,
    /// The shortest turn a run holds its place for.
    turn: std::time::Duration,
    /// The turns of the runs that hold a place.
    turns: HashMap<String, Turn>,
    /// Where the runs the driver's polls are restricted to are set: `None`
    /// when they never are.
    scope: Option<Arc<PollScope>>,
    /// What replays and steps have cost here.
    costs: Costs,
}

/// What a replay costs for each journal entry, and what a held run's step
/// costs, here: running averages over the activations answered.
#[derive(Default)]
struct Costs {
    /// Seconds for each entry of a full activation's journal.
    per_entry: Option<f64>,
    /// Seconds for a continuation.
    step: Option<f64>,
}

impl Costs {
    /// How much a new measurement moves an average.
    const WEIGHT: f64 = 0.125;

    fn learn(average: &mut Option<f64>, seconds: f64) {
        *average = Some(match *average {
            Some(before) => before + (seconds - before) * Self::WEIGHT,
            None => seconds,
        });
    }

    /// An answer to a full activation of `entries` journal entries, or to
    /// a continuation, came `took` after it went out.
    fn answered(&mut self, entries: usize, continued: bool, took: std::time::Duration) {
        let seconds = took.as_secs_f64();
        if continued {
            Self::learn(&mut self.step, seconds);
        } else if entries > 0 {
            Self::learn(&mut self.per_entry, seconds / entries as f64);
        }
    }

    /// The longest journal a run not held may have to be taken while every
    /// place is taken: one that replays for about what a held run's step
    /// costs, so the replay at most doubles that step. 0 until both are
    /// known.
    fn journal_up_to(&self) -> u32 {
        match (self.per_entry, self.step) {
            (Some(per_entry), Some(step)) if per_entry > 0.0 => {
                (step / per_entry).min(f64::from(u32::MAX)) as u32
            }
            _ => 0,
        }
    }
}

/// How a told SDK's places go to runs; see [`Workflows::telling_which_runs_to_hold`].
pub(crate) struct Places {
    /// How long a held run goes unactivated before its place may go to
    /// another, whatever its turn.
    pub(crate) idle_after: std::time::Duration,
    /// The shortest turn a run holds its place for while others wait.
    pub(crate) turn: std::time::Duration,
    /// Where to restrict the driver's polls to the held runs while every
    /// place is taken; `None` leaves them unrestricted.
    pub(crate) scope: Option<Arc<PollScope>>,
}

/// A run's turn with a place: from when it took the place, or last paid for
/// a replay to keep it.
#[derive(Clone, Copy)]
struct Turn {
    since: std::time::Instant,
    length: std::time::Duration,
}

/// A run's turn is this many times as long as the replay that started it,
/// so replay costs at most about a tenth of a place's time.
const TURN_PER_REPLAY: u32 = 10;

impl Told {
    /// When `run`, held, may give its place to another: once its turn is
    /// over, or once it has gone `idle_after` without an activation.
    fn place_ends(&self, run_id: &str, run: &LiveRun) -> std::time::Instant {
        let idle = run.activated + self.idle_after;
        let turn = self
            .turns
            .get(run_id)
            .map_or(run.activated + self.turn, |turn| turn.since + turn.length);
        idle.min(turn)
    }

    /// A run that just paid for a replay holds its place from now, for ten
    /// times as long as the replay took, and never less than a turn.
    fn start_turn(&mut self, run_id: &str, replay: std::time::Duration) {
        let length = replay.saturating_mul(TURN_PER_REPLAY).max(self.turn);
        self.turns.insert(
            run_id.to_string(),
            Turn {
                since: std::time::Instant::now(),
                length,
            },
        );
    }
}

impl LiveRuns {
    /// Whether the run `run_id`, which was held until now if `was_held`,
    /// is to be held after its activation, reserving its place if so: a run
    /// held keeps its place, a new one takes a free place or that of the held
    /// run whose turn ended first, once one has, and is otherwise not held.
    fn admit(&mut self, run_id: &str, was_held: bool) -> bool {
        let LiveRuns { runs, told } = self;
        let Some(told) = told else {
            return false;
        };
        if was_held || told.reserved.contains(run_id) {
            told.reserved.insert(run_id.to_string());
            return true;
        }
        if runs.len() + told.reserved.len() < told.max {
            told.reserved.insert(run_id.to_string());
            told.start_turn(run_id, std::time::Duration::ZERO);
            return true;
        }
        let now = std::time::Instant::now();
        let over = runs
            .iter()
            .map(|(held, run)| (told.place_ends(held, run), held))
            .filter(|(ends, _)| *ends <= now)
            .min_by_key(|(ends, _)| *ends)
            .map(|(_, held)| held.clone());
        let Some(over) = over else {
            return false;
        };
        runs.pop(&over);
        let_go_of_journal(&over);
        told.turns.remove(&over);
        told.released.push(over);
        told.reserved.insert(run_id.to_string());
        told.start_turn(run_id, std::time::Duration::ZERO);
        true
    }

    /// Restricts the driver's polls to the runs held while every place is
    /// taken and no held run's turn is over yet, until the first one ends;
    /// otherwise lets them take any run.
    fn scope_polls(&self) {
        let Some(told) = &self.told else {
            return;
        };
        let Some(scope) = &told.scope else {
            return;
        };
        if self.runs.len() + told.reserved.len() < told.max {
            scope.open();
            return;
        }
        let now = std::time::Instant::now();
        // With every held run in an activation, none can give its place
        // before its answer: a turn from now is when to look again.
        let until = self
            .runs
            .iter()
            .map(|(held, run)| told.place_ends(held, run))
            .min()
            .unwrap_or(now + told.turn);
        if until <= now {
            scope.open();
            return;
        }
        let held = self
            .runs
            .iter()
            .map(|(held, _)| held.clone())
            .chain(told.reserved.iter().cloned())
            .collect();
        scope.hold_only(held, told.costs.journal_up_to(), until);
    }
}

/// An activation's step results sent ahead of its answer.
struct Ahead {
    sink: StepResults,
    /// The journal the activation was handed, until the first checkpoint
    /// reads its steps.
    journal: Arc<Vec<JournalEntry>>,
    steps: Option<JournalSteps>,
    /// The steps whose results have been handed over to be sent.
    sent: HashSet<String>,
}

/// The host's side of the workflow driver.
pub(crate) struct Workflows {
    namespace: String,
    work: tokio::sync::Mutex<Inbox>,
    results: mpsc::Sender<WorkflowWorkResult>,
    held: Mutex<HashMap<Vec<u8>, Held>>,
    /// `None` unless the language SDK keeps live runs.
    live: Option<Mutex<LiveRuns>>,
    /// Full activations to hand the language again, of continuations it
    /// could not take.
    again: mpsc::UnboundedSender<RunActivation>,
}

/// Where activations come from: new work, and full activations sent again.
struct Inbox {
    work: mpsc::Receiver<WorkflowWork>,
    again: mpsc::UnboundedReceiver<RunActivation>,
}

impl Workflows {
    pub(crate) fn new(
        namespace: String,
        work: mpsc::Receiver<WorkflowWork>,
        results: mpsc::Sender<WorkflowWorkResult>,
    ) -> Self {
        let (again, again_rx) = mpsc::unbounded_channel();
        Self {
            namespace,
            work: tokio::sync::Mutex::new(Inbox {
                work,
                again: again_rx,
            }),
            results,
            held: Mutex::new(HashMap::new()),
            live: None,
            again,
        }
    }

    /// Sends continuations of the runs the language SDK holds, up to
    /// `max_runs` of them; 0 sends full activations only.
    pub(crate) fn with_live_runs(mut self, max_runs: usize) -> Self {
        self.live = NonZeroUsize::new(max_runs).map(|max| {
            Mutex::new(LiveRuns {
                runs: lru::LruCache::new(max),
                told: None,
            })
        });
        self
    }

    /// The language SDK holds a run only when told, and drops the runs it is
    /// told to (`Capabilities.kernel_holds_live_runs`): the kernel decides
    /// which runs it holds, giving places to runs in turns as `places` says.
    /// Without live runs it changes nothing.
    pub(crate) fn telling_which_runs_to_hold(self, places: Places) -> Self {
        if let Some(live) = &self.live {
            let mut live = live.lock().unwrap_or_else(|e| e.into_inner());
            let max = live.runs.cap().get();
            let Places {
                idle_after,
                turn,
                scope,
            } = places;
            live.told = Some(Told {
                max,
                idle_after,
                reserved: HashSet::new(),
                released: Vec::new(),
                turn,
                turns: HashMap::new(),
                scope,
                costs: Costs::default(),
            });
        }
        self
    }

    /// Whether the SDK follows the kernel's word on which runs it holds.
    fn is_telling(&self) -> bool {
        self.live.as_ref().is_some_and(|live| {
            live.lock()
                .unwrap_or_else(|e| e.into_inner())
                .told
                .is_some()
        })
    }

    /// The language SDK dropped what it held of `run_id`: its next
    /// activation is a full one.
    pub(crate) fn release(&self, run_id: &str) {
        if let Some(live) = &self.live {
            let mut live = live.lock().unwrap_or_else(|e| e.into_inner());
            live.runs.pop(run_id);
            let_go_of_journal(run_id);
            if let Some(told) = &mut live.told {
                if !told.reserved.contains(run_id) {
                    told.turns.remove(run_id);
                }
            }
            live.scope_polls();
        }
    }

    /// Remembers what the language SDK holds of a run after it answered
    /// an activation with `answer`, or forgets the run when it holds none.
    ///
    /// `earlier` are the calls the run's code made in its earlier
    /// activations, already bare, when `answer` answers a continuation:
    /// only the answer's own calls are bared, and they are kept after them.
    ///
    /// `hold` is whether the SDK was told to hold the run, when it follows
    /// the kernel's word on it: one not told holds nothing of it.
    /// `replayed` is how long the answer took, when the activation was a
    /// full one: a run held after it starts its turn with its place then.
    #[allow(clippy::too_many_arguments)]
    fn keep_live(
        &self,
        run_id: &str,
        last: Option<Resolution>,
        resolved: Option<kernel::Resolved>,
        answer: &RunActivationResult,
        earlier: Option<&[KernelCommand]>,
        hold: bool,
        replayed: Option<std::time::Duration>,
    ) {
        let Some(live) = &self.live else {
            return;
        };
        let mut live = live.lock().unwrap_or_else(|e| e.into_inner());
        let told = match &mut live.told {
            Some(told) => {
                told.reserved.remove(run_id);
                true
            }
            None => false,
        };
        let (last, resolved) = if told && !hold {
            (None, None)
        } else {
            (last, resolved)
        };
        let (calls, last, resolved) = match (&answer.outcome, last, resolved) {
            (
                Some(run_activation_result::Outcome::Commands(commands)),
                Some(last),
                Some(resolved),
            ) if !commands.commands.iter().any(ends_the_run) => {
                let earlier = earlier.unwrap_or_default();
                let mut calls = Vec::with_capacity(earlier.len() + commands.commands.len());
                calls.extend_from_slice(earlier);
                calls.extend(commands.commands.iter().map(bare));
                (calls, last, resolved)
            }
            // Code that failed or ended the run is not held by an SDK, and
            // one whose last outcome may move is not resumed after it.
            _ => {
                live.runs.pop(run_id);
                let_go_of_journal(run_id);
                if let Some(told) = &mut live.told {
                    told.turns.remove(run_id);
                }
                live.scope_polls();
                return;
            }
        };
        if let (Some(told), Some(replayed)) = (&mut live.told, replayed) {
            told.start_turn(run_id, replayed);
        }
        hold_journal(run_id);
        let dropped = live.runs.push(
            run_id.to_string(),
            LiveRun {
                last,
                calls,
                resolved,
                activated: std::time::Instant::now(),
            },
        );
        if let Some((dropped, _)) = dropped.filter(|(dropped, _)| dropped != run_id) {
            let_go_of_journal(&dropped);
            // Places are reserved for the runs told to hold, so none is
            // pushed out; if one were, the SDK is told to drop it.
            if let Some(told) = &mut live.told {
                told.turns.remove(&dropped);
                told.released.push(dropped);
            }
        }
        live.scope_polls();
    }

    /// The next activation, once there is one; `None` once the driver has
    /// stopped and handed over everything it took.
    pub(crate) async fn next(&self) -> Option<RunActivation> {
        let mut work = {
            let mut inbox = self.work.lock().await;
            let Inbox { work, again } = &mut *inbox;
            tokio::select! {
                biased;
                Some(again) = again.recv() => return Some(again),
                work = work.recv() => work?,
            }
        };
        // A run the SDK holds where its last activation left it gets a
        // continuation: the outcomes its journal added since, read from
        // where that activation's reading ended. One the SDK holds that is
        // sent a full activation is forgotten here, as the SDK drops it on
        // receiving one.
        // A verify activation (a release check's) is always a full one, and
        // its run is never held after it.
        let verify = work.task.verify_token.is_some();
        let live_run = self.live.as_ref().and_then(|live| {
            live.lock()
                .unwrap_or_else(|e| e.into_inner())
                .runs
                .pop(&work.task.execution.run_id)
        });
        let was_held = live_run.is_some();
        let (mut activation, resolved, earlier) =
            match live_run.filter(|_| !verify).and_then(|held| {
                let LiveRun {
                    last,
                    calls,
                    resolved,
                    ..
                } = held;
                kernel::resolve_after(&work.task, &self.namespace, resolved)
                    .map(|(activation, resolved)| (activation, resolved, (last, calls)))
            }) {
                Some((activation, resolved, earlier)) => (activation, resolved, Some(earlier)),
                None => {
                    let (activation, resolved) =
                        kernel::resolve_through(&work.task, &self.namespace);
                    (activation, resolved, None)
                }
            };
        // An update not yet journaled is resolved last, but is journaled
        // wherever the engine puts its answer: the outcomes after it may
        // then be numbered otherwise, so its run is not resumed after it.
        let last = if work.task.updates.is_empty() && !verify {
            activation
                .resolutions
                .iter()
                .max_by_key(|resolution| resolution.sequence)
                .cloned()
                .or_else(|| earlier.as_ref().map(|(last, _)| last.clone()))
        } else {
            None
        };
        // An SDK that follows the kernel's word is told whether to hold this
        // run after answering, and which runs it holds to drop first.
        let hold = match &self.live {
            Some(live) if !verify => {
                let mut live = live.lock().unwrap_or_else(|e| e.into_inner());
                let hold = last.is_some() && live.admit(&work.task.execution.run_id, was_held);
                if let Some(told) = &mut live.told {
                    activation.hold = hold;
                    activation.release_runs = std::mem::take(&mut told.released);
                }
                live.scope_polls();
                hold
            }
            _ => false,
        };
        // The patch rule reads the steps the journal records.
        let run = resolved.binding(&work.task);
        let continued = earlier.map(|(last, calls)| {
            activation.continues = true;
            activation.resumes_after = last.sequence;
            Continued {
                calls,
                task: work.task.clone(),
            }
        });
        // Nothing of a verify activation is recorded, ahead of its answer or
        // with it.
        let ahead = work
            .step_results
            .take()
            .filter(|_| !verify)
            .map(|sink| Ahead {
                sink,
                journal: work.task.journal.clone(),
                steps: None,
                sent: HashSet::new(),
            });
        self.held_activations().insert(
            activation.activation_id.clone(),
            Held {
                workflow_id: work.task.execution.workflow_id.clone(),
                client_workflow_id: work.task.client_workflow_id.clone(),
                run,
                task_token: work.task.task_token.clone(),
                stream_entry_id: work.stream_entry_id.clone(),
                ahead,
                last,
                resolved: (self.live.is_some() && !verify).then_some(resolved),
                continued,
                verify_token: work.task.verify_token.clone(),
                hold,
                began: std::time::Instant::now(),
                entries: work.task.journal.len(),
            },
        );
        Some(activation)
    }

    /// Sends the language's answer to an activation it holds.
    ///
    /// An answer the kernel cannot carry is not the run's failure: the
    /// activation is handed back to the engine, for this or another worker.
    pub(crate) async fn complete(&self, mut answer: RunActivationResult) -> Result<()> {
        let Some(mut held) = self.held_activations().remove(&answer.activation_id) else {
            return Err(Error::Protocol(
                "no activation with this id is held: it was already answered, or the worker \
                 stopped"
                    .to_string(),
            ));
        };
        let mut earlier = None;
        if let Some(continued) = held.continued.take() {
            if not_held(&answer) {
                // The SDK no longer holds the run: it gets the whole of it,
                // as from a worker that never held it. The engine sees
                // nothing of this.
                self.release(&held.run.run_id);
                let mut full = kernel::resolve(&continued.task, &self.namespace);
                // Its place stays reserved: told to hold it, the SDK holds
                // it after the full activation.
                full.hold = held.hold && self.is_telling();
                held.began = std::time::Instant::now();
                self.held_activations()
                    .insert(full.activation_id.clone(), held);
                return self.again.send(full).map_err(|_| {
                    Error::WorkerError("the workflow driver has stopped".to_string())
                });
            }
            earlier = Some(continued.calls);
        }
        if let Some(live) = &self.live {
            if let Some(told) = &mut live.lock().unwrap_or_else(|e| e.into_inner()).told {
                told.costs
                    .answered(held.entries, earlier.is_some(), held.began.elapsed());
            }
        }
        // Kept from the answer's own calls, before the earlier ones join them.
        self.keep_live(
            &held.run.run_id,
            held.last.take(),
            held.resolved.take(),
            &answer,
            earlier.as_deref(),
            held.hold,
            // A full activation replayed the run's journal: what that cost
            // sets the turn it earns.
            earlier.is_none().then(|| held.began.elapsed()),
        );
        let old_branch_patches = old_branch_patches(&answer);
        if let Some(earlier) = earlier {
            put_ahead(&mut answer, earlier);
        }
        let result = kernel::execution_result(&held.run, answer);
        self.results
            .send(WorkflowWorkResult {
                workflow_id: held.workflow_id,
                client_workflow_id: held.client_workflow_id,
                run_id: held.run.run_id,
                task_token: held.task_token,
                stream_entry_id: held.stream_entry_id,
                result,
                old_branch_patches,
                verify_token: held.verify_token,
            })
            .await
            .map_err(|_| Error::WorkerError("the workflow driver has stopped".to_string()))
    }

    /// The calls the code has made so far in an activation it still runs, as
    /// an answer carrying them (`commands`, in issue order). The results of
    /// the inline steps among them not handed over before are sent to the
    /// engine now, with a renewal of the activation's claim, so a crash later
    /// in the activation does not run those steps again.
    ///
    /// Nothing is sent while the calls do not replay the run's history in
    /// full, as the answer's would be checked: code still replaying it, or no
    /// longer able to. Nor once they record a new patch marker, which the
    /// answer carries with the steps after it. Nor when the engine does not record results ahead of
    /// an answer, or the activation's claim is not renewed: the answer then
    /// carries them, as it always does.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] for an activation the host does not hold, or calls
    /// the kernel cannot read.
    pub(crate) fn checkpoint(&self, mut progress: RunActivationResult) -> Result<()> {
        let mut held = self.held_activations();
        let Some(activation) = held.get_mut(&progress.activation_id) else {
            return Err(Error::Protocol(
                "no activation with this id is held: it was already answered, or the worker \
                 stopped"
                    .to_string(),
            ));
        };
        let Some(ahead) = activation.ahead.as_mut() else {
            return Ok(());
        };
        if let Some(continued) = &activation.continued {
            put_ahead(&mut progress, continued.calls.clone());
        }
        let so_far = kernel::execution_result(&activation.run, progress)?;
        // A new patch marker goes with the answer, in the same completion as
        // the steps it guards. A step result sent ahead of it would leave a
        // run that crashes now with a step of the patch's new path in
        // history and no marker, which a replay would put on the old path.
        //
        // Nor ahead of a command the engine records no step for, which
        // replay could not issue again: an event sent, or a cancellation of
        // a child, another run or a timer. An SDK may issue one inside an
        // inline step (Rust's `ChildWorkflowHandle::send_event` does), and a
        // run that crashed with the step's result recorded and the command
        // not sent would skip the step on replay and never send it.
        if so_far.commands.iter().any(|command| {
            matches!(
                command,
                BridgeCommand::RecordPatch(_)
                    | BridgeCommand::SendEvent(_)
                    | BridgeCommand::CancelChildWorkflow(_)
                    | BridgeCommand::RequestCancellation(_)
                    | BridgeCommand::CancelTimer(_)
            )
        }) {
            return Ok(());
        }
        let unsent: Vec<BridgeCommand> = so_far
            .commands
            .iter()
            .filter(|command| {
                matches!(command, BridgeCommand::RecordStepResult(step)
                    if !ahead.sent.contains(&step.step_name))
            })
            .cloned()
            .collect();
        if unsent.is_empty() {
            return Ok(());
        }
        let journal = &ahead.journal;
        let steps = ahead
            .steps
            .get_or_insert_with(|| JournalSteps::from_journal(journal));
        if !steps.replayed_in_full(&so_far) || !steps.check_activation(&so_far).is_empty() {
            return Ok(());
        }
        let names: Vec<String> = unsent
            .iter()
            .filter_map(|command| match command {
                BridgeCommand::RecordStepResult(step) => Some(step.step_name.clone()),
                _ => None,
            })
            .collect();
        if ahead.sink.send(unsent) {
            ahead.sent.extend(names);
        } else {
            // Not to be sent ahead after all: the answer carries them.
            activation.ahead = None;
        }
        Ok(())
    }

    /// How many activations the language holds.
    pub(crate) fn held(&self) -> usize {
        self.held_activations().len()
    }

    /// Hands every activation the language still holds back to the engine,
    /// when the worker stops, for another worker to run at once.
    pub(crate) async fn release_held(&self) {
        let held = std::mem::take(&mut *self.held_activations());
        if !held.is_empty() {
            tracing::warn!(
                count = held.len(),
                "Workflow activations unanswered at shutdown; handing them back"
            );
        }
        // A verify activation is not handed back: the engine offers it
        // again once its lease runs out.
        for held in held
            .into_values()
            .filter(|held| held.verify_token.is_none())
        {
            let _ = self
                .results
                .send(WorkflowWorkResult {
                    workflow_id: held.workflow_id,
                    client_workflow_id: held.client_workflow_id,
                    run_id: held.run.run_id,
                    task_token: held.task_token,
                    stream_entry_id: held.stream_entry_id,
                    result: Err(Error::Protocol(
                        "the worker stopped before the activation was answered".to_string(),
                    )),
                    old_branch_patches: Vec::new(),
                    verify_token: held.verify_token,
                })
                .await;
        }
    }

    fn held_activations(&self) -> std::sync::MutexGuard<'_, HashMap<Vec<u8>, Held>> {
        self.held
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }
}

/// The language SDK holds `run_id`'s code: the process keeps its journal,
/// so its next activation can carry only the new entries.
fn hold_journal(run_id: &str) {
    if let Some(histories) = crate::wire::history::RunHistories::of_process_if_any() {
        histories.hold(run_id);
    }
}

/// The language SDK no longer holds `run_id`'s code.
fn let_go_of_journal(run_id: &str) {
    if let Some(histories) = crate::wire::history::RunHistories::of_process_if_any() {
        histories.let_go(run_id);
    }
}

/// Whether `answer` says the SDK does not hold the run a continuation is for.
/// The patch ids whose `patched` call answered false in `answer`, each once,
/// in the order they were first asked: the old branches the run takes.
fn old_branch_patches(answer: &RunActivationResult) -> Vec<String> {
    let Some(run_activation_result::Outcome::Commands(commands)) = &answer.outcome else {
        return Vec::new();
    };
    let mut asked: Vec<&str> = Vec::new();
    let mut old = Vec::new();
    for call in &commands.commands {
        if let Some(command::What::Patch(patch)) = &call.what {
            if asked.contains(&patch.patch_id.as_str()) {
                continue;
            }
            asked.push(&patch.patch_id);
            if !patch.taken {
                old.push(patch.patch_id.clone());
            }
        }
    }
    old
}

fn not_held(answer: &RunActivationResult) -> bool {
    matches!(
        &answer.outcome,
        Some(run_activation_result::Outcome::ProtocolError(error))
            if error.kind == ProtocolErrorKind::RunNotHeld as i32
    )
}

/// Puts `earlier`, the calls a run's code made in earlier activations, ahead
/// of the calls `answer` carries, so the kernel reads it as a full replay's
/// answer.
fn put_ahead(answer: &mut RunActivationResult, mut earlier: Vec<KernelCommand>) {
    let join = |now: &mut Vec<KernelCommand>, earlier: Vec<KernelCommand>| {
        let mut all = earlier;
        all.append(now);
        *now = all;
    };
    // An answer carries its calls in one place or the other: those of its
    // commands, or those made before it failed. Both are joined if both
    // are set, the first to a copy.
    let both = matches!(
        answer.outcome,
        Some(run_activation_result::Outcome::Commands(_))
    ) && answer.calls_before_failure.is_some();
    if let Some(run_activation_result::Outcome::Commands(commands)) = &mut answer.outcome {
        let these = if both {
            earlier.clone()
        } else {
            std::mem::take(&mut earlier)
        };
        join(&mut commands.commands, these);
    }
    if let Some(calls) = &mut answer.calls_before_failure {
        join(&mut calls.commands, earlier);
    }
}

/// `call` as a satisfied call, bare of the payloads it would send were it
/// new: what the kernel reads of a call answered from history is its kind,
/// its step, what it ran or started, and a patch's answer.
fn bare(call: &KernelCommand) -> KernelCommand {
    use crate::proto::kernel::v1::{RecordValue, RunTask, SendEvent, StartChild, UpsertLabels};
    let what = call.what.as_ref().map(|what| match what {
        command::What::RunTask(task) => command::What::RunTask(RunTask {
            task_type: task.task_type.clone(),
            ..Default::default()
        }),
        command::What::StartChild(child) => command::What::StartChild(StartChild {
            workflow_id: child.workflow_id.clone(),
            workflow_type: child.workflow_type.clone(),
            ..Default::default()
        }),
        command::What::SendEvent(event) => command::What::SendEvent(SendEvent {
            name: event.name.clone(),
            ..Default::default()
        }),
        command::What::RecordValue(_) => command::What::RecordValue(RecordValue::default()),
        command::What::UpsertLabels(_) => command::What::UpsertLabels(UpsertLabels::default()),
        other => other.clone(),
    });
    KernelCommand {
        seq: call.seq,
        step_id: call.step_id.clone(),
        satisfied: true,
        what,
        ..Default::default()
    }
}

/// Whether `call` ends the run, which leaves the SDK nothing to hold.
fn ends_the_run(call: &KernelCommand) -> bool {
    matches!(
        call.what,
        Some(
            command::What::CompleteRun(_)
                | command::What::FailRun(_)
                | command::What::EndCancelled(_)
                | command::What::RestartFresh(_)
        )
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kernel::resolve;
    use crate::proto::kernel::v1::{
        command, run_activation_result, ActivationMode, Command, Commands, Patch, RunTask,
    };
    use crate::types::WorkflowExecution;
    use crate::worker::WorkflowExecutionTask;
    use orcher_proto::orcher::v1::journal_entry::Attributes;
    use orcher_proto::orcher::v1::{EntryType, TaskScheduledEventAttributes};

    /// A run handed over with a sink for results sent ahead is still held to
    /// the steps its history records: a patch asked before them answers
    /// false, and that answer is accepted.
    #[tokio::test]
    async fn a_run_with_results_sent_ahead_keeps_its_recorded_steps_for_the_patch_rule() {
        let (work_tx, work_rx) = mpsc::channel(1);
        let (results_tx, mut results_rx) = mpsc::channel(1);
        let workflows = Workflows::new("default".into(), work_rx, results_tx);
        let scheduled = JournalEntry {
            entry_id: 2,
            entry_type: EntryType::TaskScheduled as i32,
            attributes: Some(Attributes::TaskScheduled(TaskScheduledEventAttributes {
                task_id: "charge_1".into(),
                task_type: "charge".into(),
                ..Default::default()
            })),
            ..Default::default()
        };
        let task = WorkflowExecutionTask {
            execution: WorkflowExecution::new("engine-id", "run-1"),
            client_workflow_id: "order-7".into(),
            workflow_type: "checkout".into(),
            task_queue: "orders".into(),
            input: serde_json::json!({}),
            journal: vec![scheduled].into(),
            started_event_id: 1,
            previous_started_event_id: 0,
            attempt: 1,
            task_token: b"act-1".to_vec(),
            stream_entry_id: None,
            queries: vec![],
            updates: vec![],
            step_ids: None,
            history_lineage: String::new(),
            journal_extended: false,
            verify_token: None,
            candidate_from: None,
        };
        work_tx
            .send(WorkflowWork {
                task,
                stream_entry_id: None,
                step_results: Some(StepResults::nowhere()),
            })
            .await
            .unwrap();
        let activation = workflows.next().await.unwrap();
        assert_eq!(activation.recorded_steps, vec!["charge_1".to_string()]);

        let answer = RunActivationResult {
            activation_id: activation.activation_id,
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands: vec![
                    Command {
                        what: Some(command::What::Patch(Patch {
                            patch_id: "v2".into(),
                            taken: false,
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                    Command {
                        satisfied: true,
                        step_id: "charge_1".into(),
                        what: Some(command::What::RunTask(RunTask {
                            task_type: "charge".into(),
                            ..Default::default()
                        })),
                        ..Default::default()
                    },
                ],
                ..Default::default()
            })),
            ..Default::default()
        };
        workflows.complete(answer).await.unwrap();
        let sent = results_rx.recv().await.unwrap();
        assert!(sent.result.is_ok(), "{:?}", sent.result.err());
    }

    /// A run's journal so far: started, then each step scheduled and,
    /// for the first `completed` of them, completed.
    fn journal(steps: &[&str], completed: usize) -> Vec<JournalEntry> {
        use orcher_proto::orcher::v1::{
            StepCompletedEventAttributes, WorkflowExecutionStartedEventAttributes,
        };
        let mut journal = vec![JournalEntry {
            entry_id: 1,
            entry_type: EntryType::WorkflowExecutionStarted as i32,
            attributes: Some(Attributes::WorkflowExecutionStarted(
                WorkflowExecutionStartedEventAttributes::default(),
            )),
            ..Default::default()
        }];
        for (n, step) in steps.iter().enumerate() {
            let id = journal.len() as i64 + 1;
            journal.push(JournalEntry {
                entry_id: id,
                entry_type: EntryType::TaskScheduled as i32,
                attributes: Some(Attributes::TaskScheduled(TaskScheduledEventAttributes {
                    task_id: step.to_string(),
                    task_type: "charge".into(),
                    ..Default::default()
                })),
                ..Default::default()
            });
            if n < completed {
                journal.push(JournalEntry {
                    entry_id: id + 1,
                    entry_type: EntryType::StepCompleted as i32,
                    attributes: Some(Attributes::StepCompleted(StepCompletedEventAttributes {
                        step_name: step.to_string(),
                        ..Default::default()
                    })),
                    ..Default::default()
                });
            }
        }
        journal
    }

    fn work(token: &str, journal: Vec<JournalEntry>, extended: bool) -> WorkflowWork {
        WorkflowWork {
            task: WorkflowExecutionTask {
                execution: WorkflowExecution::new("engine-id", "run-1"),
                client_workflow_id: "order-7".into(),
                workflow_type: "checkout".into(),
                task_queue: "orders".into(),
                input: serde_json::json!({}),
                journal: journal.into(),
                started_event_id: 1,
                previous_started_event_id: 0,
                attempt: 1,
                task_token: token.as_bytes().to_vec(),
                stream_entry_id: None,
                queries: vec![],
                updates: vec![],
                step_ids: None,
                history_lineage: String::new(),
                journal_extended: extended,
                verify_token: None,
                candidate_from: None,
            },
            stream_entry_id: None,
            step_results: None,
        }
    }

    fn charge(step: &str, satisfied: bool) -> Command {
        Command {
            satisfied,
            step_id: step.into(),
            what: Some(command::What::RunTask(RunTask {
                task_type: "charge".into(),
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    fn calls(activation: &RunActivation, commands: Vec<Command>) -> RunActivationResult {
        RunActivationResult {
            activation_id: activation.activation_id.clone(),
            outcome: Some(run_activation_result::Outcome::Commands(Commands {
                commands,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    struct Driver {
        work: mpsc::Sender<WorkflowWork>,
        results: mpsc::Receiver<WorkflowWorkResult>,
        workflows: Workflows,
    }

    fn driver(max_live_runs: usize) -> Driver {
        let (work, work_rx) = mpsc::channel(4);
        let (results_tx, results) = mpsc::channel(4);
        let workflows =
            Workflows::new("default".into(), work_rx, results_tx).with_live_runs(max_live_runs);
        Driver {
            work,
            results,
            workflows,
        }
    }

    impl Driver {
        async fn activate(&self, work: WorkflowWork) -> RunActivation {
            self.work.send(work).await.unwrap();
            self.workflows.next().await.unwrap()
        }

        /// Answers `activation` with `commands` and returns what the engine
        /// is sent: the new commands and the steps reached.
        async fn answer(
            &mut self,
            activation: &RunActivation,
            commands: Vec<Command>,
        ) -> crate::protocol::ExecutionResult {
            self.workflows
                .complete(calls(activation, commands))
                .await
                .unwrap();
            self.results.recv().await.unwrap().result.unwrap()
        }

        /// The run's first activation, answered by scheduling `charge_1`;
        /// then its second, after `charge_1` completed.
        async fn second_activation(&mut self, extended: bool) -> RunActivation {
            let first = self.activate(work("act-1", journal(&[], 0), false)).await;
            assert!(!first.continues);
            self.answer(&first, vec![charge("charge_1", false)]).await;
            self.activate(work("act-2", journal(&["charge_1"], 1), extended))
                .await
        }
    }

    /// A run the SDK holds is sent only the outcomes after the last one its
    /// code was given, and its answer, which carries only the calls made
    /// since, is read as a full replay's: every step reached, in order.
    #[tokio::test]
    async fn a_held_run_is_continued_and_its_answer_read_as_a_full_replay() {
        let mut driver = driver(8);
        let second = driver.second_activation(true).await;
        let full = resolve(
            &work("act-2", journal(&["charge_1"], 1), true).task,
            "default",
        );
        assert!(second.continues);
        assert_eq!(second.resumes_after, 1);
        assert_eq!(second.resolutions, full.resolutions[1..].to_vec());

        let sent = driver
            .answer(&second, vec![charge("charge_2", false)])
            .await;
        assert_eq!(
            sent.reached_steps,
            Some(vec!["charge_1".to_string(), "charge_2".to_string()])
        );
        assert_eq!(sent.commands.len(), 1, "{:?}", sent.commands);

        // And the run is held on: the next is a continuation too.
        let third = driver
            .activate(work("act-3", journal(&["charge_1", "charge_2"], 2), true))
            .await;
        assert!(third.continues);
        assert_eq!(third.resumes_after, 2);
        assert_eq!(third.resolutions.len(), 1);
        let sent = driver.answer(&third, vec![]).await;
        assert_eq!(
            sent.reached_steps,
            Some(vec!["charge_1".to_string(), "charge_2".to_string()])
        );
    }

    /// A verify activation (a release check's) is always a full one: a run
    /// the SDK holds is dropped, not continued, and the verified run is not
    /// held after it. Its answer names the patches that took the old branch.
    #[tokio::test]
    async fn a_verify_activation_is_whole_and_leaves_nothing_held() {
        let mut driver = driver(8);
        let first = driver.activate(work("act-1", journal(&[], 0), false)).await;
        driver.answer(&first, vec![charge("charge_1", false)]).await;

        let mut verify = work("check-1", journal(&["charge_1"], 1), true);
        verify.task.verify_token = Some("check-1".into());
        let activation = driver.activate(verify).await;
        assert!(!activation.continues);
        assert_eq!(activation.mode(), ActivationMode::Verify);
        assert_eq!(activation.resolutions.len(), 2);

        let patch = |id: &str, taken: bool| Command {
            what: Some(command::What::Patch(Patch {
                patch_id: id.into(),
                taken,
                ..Default::default()
            })),
            ..Default::default()
        };
        driver
            .workflows
            .complete(calls(
                &activation,
                vec![
                    patch("fraud-check", false),
                    charge("charge_1", true),
                    patch("fraud-check", false),
                    charge("charge_2", false),
                ],
            ))
            .await
            .unwrap();
        let answered = driver.results.recv().await.unwrap();
        assert_eq!(answered.old_branch_patches, vec!["fraud-check".to_string()]);

        // Nothing of the run is held: its next activation is a full one.
        let next = driver
            .activate(work("act-3", journal(&["charge_1"], 1), true))
            .await;
        assert!(!next.continues);
        assert_eq!(next.mode(), ActivationMode::Normal);
    }

    /// Without live runs, or with a journal sent whole, every activation is
    /// a full one.
    #[tokio::test]
    async fn a_run_is_sent_whole_without_live_runs_or_an_extended_journal() {
        let mut off = driver(0);
        assert!(!off.second_activation(true).await.continues);
        let mut whole = driver(8);
        let second = whole.second_activation(false).await;
        assert!(!second.continues);
        assert_eq!(second.resolutions.len(), 2);
        // A full activation makes the SDK drop the run: it is answered as a
        // full replay, and held from there.
        whole
            .answer(
                &second,
                vec![charge("charge_1", true), charge("charge_2", false)],
            )
            .await;
        let third = whole
            .activate(work("act-3", journal(&["charge_1", "charge_2"], 2), true))
            .await;
        assert!(third.continues);
    }

    /// Code that failed or ended its run is not held: the run's next
    /// activation is a full one.
    #[tokio::test]
    async fn a_run_whose_code_failed_or_ended_is_sent_whole_next() {
        use crate::proto::kernel::v1::{CompleteRun, Failure};
        for answer in [
            RunActivationResult {
                outcome: Some(run_activation_result::Outcome::WorkflowFailed(Failure {
                    message: "boom".into(),
                    ..Default::default()
                })),
                ..Default::default()
            },
            calls(
                &RunActivation::default(),
                vec![Command {
                    what: Some(command::What::CompleteRun(CompleteRun::default())),
                    ..Default::default()
                }],
            ),
        ] {
            let mut driver = driver(8);
            let first = driver.activate(work("act-1", journal(&[], 0), false)).await;
            driver
                .workflows
                .complete(RunActivationResult {
                    activation_id: first.activation_id.clone(),
                    ..answer
                })
                .await
                .unwrap();
            driver.results.recv().await.unwrap();
            let second = driver
                .activate(work("act-2", journal(&["charge_1"], 1), true))
                .await;
            assert!(!second.continues);
        }
    }

    /// A run the SDK released, or whose last outcome is no longer where it
    /// was, is sent whole.
    #[tokio::test]
    async fn a_released_or_moved_run_is_sent_whole() {
        let mut released = driver(8);
        let first = released
            .activate(work("act-1", journal(&[], 0), false))
            .await;
        released
            .answer(&first, vec![charge("charge_1", false)])
            .await;
        released.workflows.release("run-1");
        let second = released
            .activate(work("act-2", journal(&["charge_1"], 1), true))
            .await;
        assert!(!second.continues);

        // The second activation's last outcome, charge_1's, is not where it
        // was in the third: something of the run happened elsewhere.
        let mut moved = driver(8);
        let second = moved.second_activation(true).await;
        moved.answer(&second, vec![charge("charge_2", false)]).await;
        let mut elsewhere = journal(&["charge_2"], 1);
        for entry in &mut elsewhere {
            entry.entry_id += 10;
        }
        let third = moved.activate(work("act-3", elsewhere, true)).await;
        assert!(!third.continues);
    }

    /// A continuation the SDK answers with RUN_NOT_HELD is sent again whole,
    /// under the same id, and its answer goes to the engine as usual.
    #[tokio::test]
    async fn a_continuation_of_a_run_not_held_is_sent_again_whole() {
        use crate::proto::kernel::v1::ProtocolError;
        let mut driver = driver(8);
        let second = driver.second_activation(true).await;
        assert!(second.continues);
        driver
            .workflows
            .complete(RunActivationResult {
                activation_id: second.activation_id.clone(),
                outcome: Some(run_activation_result::Outcome::ProtocolError(
                    ProtocolError {
                        kind: ProtocolErrorKind::RunNotHeld as i32,
                        ..Default::default()
                    },
                )),
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(
            driver.results.try_recv().is_err(),
            "nothing reaches the engine"
        );
        let again = driver.workflows.next().await.unwrap();
        assert!(!again.continues);
        assert_eq!(again.activation_id, second.activation_id);
        assert_eq!(again.resolutions.len(), 2);
        let sent = driver
            .answer(
                &again,
                vec![charge("charge_1", true), charge("charge_2", false)],
            )
            .await;
        assert_eq!(
            sent.reached_steps,
            Some(vec!["charge_1".to_string(), "charge_2".to_string()])
        );
    }

    /// An activation carrying an update not yet journaled leaves its run
    /// held after it by no outcome: the next activation is a full one.
    #[tokio::test]
    async fn a_run_given_an_unjournaled_update_is_sent_whole_next() {
        let mut driver = driver(8);
        let mut first = work("act-1", journal(&[], 0), false);
        first.task.updates = vec![orcher_proto::orcher::v1::UpdateRequest {
            update_id: "u1".into(),
            update_type: "rename".into(),
            ..Default::default()
        }];
        let first = driver.activate(first).await;
        driver.answer(&first, vec![charge("charge_1", false)]).await;
        let second = driver
            .activate(work("act-2", journal(&["charge_1"], 1), true))
            .await;
        assert!(!second.continues);
    }

    /// The SDK holds at most as many runs as it said: the least recently
    /// activated one is forgotten first.
    #[tokio::test]
    async fn the_least_recently_activated_run_is_forgotten_first() {
        let mut driver = driver(1);
        let first = driver.activate(work("act-1", journal(&[], 0), false)).await;
        driver.answer(&first, vec![charge("charge_1", false)]).await;
        let mut other = work("other-1", journal(&[], 0), false);
        other.task.execution = WorkflowExecution::new("engine-id-2", "run-2");
        let other = driver.activate(other).await;
        driver.answer(&other, vec![]).await;
        let second = driver
            .activate(work("act-2", journal(&["charge_1"], 1), true))
            .await;
        assert!(!second.continues);
    }

    /// `work`, for the run `run_id`.
    fn work_for(
        run_id: &str,
        token: &str,
        journal: Vec<JournalEntry>,
        extended: bool,
    ) -> WorkflowWork {
        let mut work = work(token, journal, extended);
        work.task.execution = WorkflowExecution::new("engine-id", run_id);
        work
    }

    /// A driver whose SDK follows the kernel's word on which runs it holds,
    /// and whose held runs keep their places while active.
    fn telling_driver(max_live_runs: usize, idle_after: std::time::Duration) -> Driver {
        turning_driver(
            max_live_runs,
            idle_after,
            std::time::Duration::from_secs(3600),
        )
        .0
    }

    /// A driver whose SDK follows the kernel's word on which runs it holds,
    /// giving places in turns of at least `turn`, and where it restricts
    /// the driver's polls.
    fn turning_driver(
        max_live_runs: usize,
        idle_after: std::time::Duration,
        turn: std::time::Duration,
    ) -> (Driver, Arc<PollScope>) {
        let (work, work_rx) = mpsc::channel(4);
        let (results_tx, results) = mpsc::channel(4);
        let scope = Arc::new(PollScope::default());
        let workflows = Workflows::new("default".into(), work_rx, results_tx)
            .with_live_runs(max_live_runs)
            .telling_which_runs_to_hold(Places {
                idle_after,
                turn,
                scope: Some(Arc::clone(&scope)),
            });
        (
            Driver {
                work,
                results,
                workflows,
            },
            scope,
        )
    }

    /// With more runs active than it holds, an SDK told which runs to hold
    /// keeps the ones it holds while they stay active: the runs over the
    /// limit are told not to hold, and the held ones go on as continuations,
    /// instead of each new run pushing out the next one due.
    #[tokio::test]
    async fn told_which_runs_to_hold_it_keeps_its_held_runs_while_active() {
        let mut driver = telling_driver(2, std::time::Duration::from_secs(3600));
        let runs = ["run-a", "run-b", "run-c"];
        // Round one: each run starts and schedules its first step.
        let mut told = Vec::new();
        for run in runs {
            let first = driver
                .activate(work_for(run, "act-1", journal(&[], 0), false))
                .await;
            told.push(first.hold);
            driver.answer(&first, vec![charge("charge_1", false)]).await;
        }
        assert_eq!(told, [true, true, false], "two places, taken in turn");

        // Round two, round-robin: the held runs continue, the third is sent
        // whole and still not held.
        let mut continued = Vec::new();
        for run in runs {
            let next = driver
                .activate(work_for(run, "act-2", journal(&["charge_1"], 1), true))
                .await;
            continued.push((next.continues, next.hold));
            assert!(next.release_runs.is_empty());
            driver.answer(&next, vec![charge("charge_2", false)]).await;
        }
        assert_eq!(continued, [(true, true), (true, true), (false, false)]);
    }

    /// The load test's shape: fifty runs active, round-robin, with twenty
    /// places. The twenty runs held first keep their places every round and
    /// go on as continuations; the other thirty are sent whole and never
    /// push a held run out, so no round trades places.
    #[tokio::test]
    async fn fifty_active_runs_with_twenty_places_keep_the_same_twenty_held() {
        let mut driver = telling_driver(20, std::time::Duration::from_secs(3600));
        let runs: Vec<String> = (0..50).map(|n| format!("run-{n}")).collect();
        let mut held_first: Vec<String> = Vec::new();
        for round in 1..=5usize {
            let steps: Vec<String> = (1..round).map(|n| format!("charge_{n}")).collect();
            let steps: Vec<&str> = steps.iter().map(String::as_str).collect();
            let mut continued = Vec::new();
            for run in &runs {
                let token = format!("act-{round}");
                let next = driver
                    .activate(work_for(
                        run,
                        &token,
                        journal(&steps, steps.len()),
                        round > 1,
                    ))
                    .await;
                assert!(next.release_runs.is_empty(), "no run is pushed out");
                if round == 1 && next.hold {
                    held_first.push(run.clone());
                }
                if next.continues {
                    continued.push(run.clone());
                }
                let mut calls: Vec<Command> = if next.continues {
                    Vec::new()
                } else {
                    steps.iter().map(|step| charge(step, true)).collect()
                };
                calls.push(charge(&format!("charge_{round}"), false));
                driver.answer(&next, calls).await;
            }
            if round > 1 {
                assert_eq!(continued, held_first, "round {round}");
            }
        }
        assert_eq!(held_first, runs[..20]);
    }

    /// A held run that has gone idle gives its place to a new run, and the
    /// SDK is told to drop it on the activation that takes its place.
    #[tokio::test]
    async fn an_idle_held_run_gives_its_place_and_is_released() {
        let mut driver = telling_driver(1, std::time::Duration::ZERO);
        let first = driver
            .activate(work_for("run-a", "act-1", journal(&[], 0), false))
            .await;
        assert!(first.hold);
        driver.answer(&first, vec![charge("charge_1", false)]).await;

        let other = driver
            .activate(work_for("run-b", "act-1", journal(&[], 0), false))
            .await;
        assert!(other.hold, "run-a was idle: its place goes to run-b");
        assert_eq!(other.release_runs, ["run-a"]);
        driver.answer(&other, vec![charge("charge_1", false)]).await;

        // run-a, released, is sent whole.
        let again = driver
            .activate(work_for("run-a", "act-2", journal(&["charge_1"], 1), true))
            .await;
        assert!(!again.continues);
    }

    /// An activation that ends its run, or whose answer fails, leaves its
    /// place free for the next run.
    #[tokio::test]
    async fn a_run_that_ends_frees_its_place() {
        let mut driver = telling_driver(1, std::time::Duration::from_secs(3600));
        let first = driver
            .activate(work_for("run-a", "act-1", journal(&[], 0), false))
            .await;
        assert!(first.hold);
        let complete = Command {
            what: Some(command::What::CompleteRun(Default::default())),
            ..Default::default()
        };
        driver.answer(&first, vec![complete]).await;
        let other = driver
            .activate(work_for("run-b", "act-1", journal(&[], 0), false))
            .await;
        assert!(other.hold);
        assert!(other.release_runs.is_empty());
    }

    /// Once a held run's turn is over, its place goes to the next run that
    /// comes, and the SDK is told to drop it; places go round, whichever run
    /// is still active.
    #[tokio::test]
    async fn places_go_to_runs_in_turns() {
        let hour = std::time::Duration::from_secs(3600);
        let (mut driver, _) = turning_driver(2, hour, std::time::Duration::ZERO);
        let mut held = Vec::new();
        let mut released = Vec::new();
        for run in ["run-a", "run-b", "run-c"] {
            // Past the turns earned by the replays before, however short.
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            let first = driver
                .activate(work_for(run, "act-1", journal(&[], 0), false))
                .await;
            held.push(first.hold);
            released.extend(first.release_runs.clone());
            driver.answer(&first, vec![charge("charge_1", false)]).await;
        }
        assert_eq!(held, [true, true, true], "each run gets a turn");
        assert_eq!(released, ["run-a"], "the turn that ended first gives way");

        // run-a, released, is sent whole and takes the place whose turn
        // ended first after it: run-b's.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        let again = driver
            .activate(work_for("run-a", "act-2", journal(&["charge_1"], 1), true))
            .await;
        assert!(!again.continues);
        assert!(again.hold);
        assert_eq!(again.release_runs, ["run-b"]);
    }

    /// While every place is taken and no turn is over, polls take only the
    /// held runs, until the first turn ends; with a place free, any run.
    #[tokio::test]
    async fn polls_take_only_held_runs_while_every_place_is_taken() {
        let hour = std::time::Duration::from_secs(3600);
        let turn = std::time::Duration::from_millis(300);
        let (mut driver, scope) = turning_driver(2, hour, turn);

        let a = driver
            .activate(work_for("run-a", "a-1", journal(&[], 0), false))
            .await;
        assert!(scope.now().is_none(), "a place is free");
        let b = driver
            .activate(work_for("run-b", "b-1", journal(&[], 0), false))
            .await;
        // Both held runs are in an activation: polls wait for them, a turn
        // at most.
        let held = scope.now().expect("every place is taken");
        let (mut runs, left) = (held.runs, held.left);
        runs.sort();
        assert_eq!(runs, ["run-a", "run-b"]);
        assert!(left <= turn);

        driver.answer(&a, vec![charge("charge_1", false)]).await;
        driver.answer(&b, vec![charge("charge_1", false)]).await;
        let left = scope.now().expect("no turn is over yet").left;
        assert!(left <= turn && left > std::time::Duration::ZERO);

        // Once the first turn ends, polls take any run, and the one that
        // comes takes run-a's place.
        tokio::time::sleep(turn + std::time::Duration::from_millis(50)).await;
        assert!(scope.now().is_none(), "run-a's turn is over");
        let c = driver
            .activate(work_for("run-c", "act-1", journal(&[], 0), false))
            .await;
        assert!(c.hold);
        assert_eq!(c.release_runs, ["run-a"]);

        // A run that ends frees its place, and polls take any run again.
        let complete = Command {
            what: Some(command::What::CompleteRun(Default::default())),
            ..Default::default()
        };
        driver.answer(&c, vec![complete]).await;
        assert!(scope.now().is_none(), "run-c's place is free");
    }

    /// A run's turn is ten times its replay: a run whose full activation
    /// took a while keeps its place past the shortest turn.
    #[test]
    fn a_turn_repays_the_replay_that_started_it() {
        let mut told = Told {
            max: 1,
            idle_after: std::time::Duration::from_secs(3600),
            reserved: HashSet::new(),
            released: Vec::new(),
            turn: std::time::Duration::from_secs(5),
            turns: HashMap::new(),
            scope: None,
            costs: Costs::default(),
        };
        told.start_turn("short", std::time::Duration::from_millis(100));
        told.start_turn("long", std::time::Duration::from_secs(2));
        assert_eq!(
            told.turns["short"].length,
            std::time::Duration::from_secs(5)
        );
        assert_eq!(
            told.turns["long"].length,
            std::time::Duration::from_secs(20)
        );
    }

    /// A run not held is let through while full only if its journal
    /// replays for about what a held run's step costs.
    #[test]
    fn runs_cheap_to_replay_are_let_through() {
        let mut costs = Costs::default();
        assert_eq!(costs.journal_up_to(), 0, "nothing known yet");
        // 600 entries replayed in 60 ms: 100 µs each.
        costs.answered(600, false, std::time::Duration::from_millis(60));
        assert_eq!(costs.journal_up_to(), 0, "a step's cost not known yet");
        // A held run's step takes 4 ms: up to 40 entries replay for as much.
        costs.answered(600, true, std::time::Duration::from_millis(4));
        assert_eq!(costs.journal_up_to(), 40);
        // An empty journal teaches nothing of a replay's cost.
        costs.answered(0, false, std::time::Duration::from_secs(1));
        assert_eq!(costs.journal_up_to(), 40);
    }

    /// An SDK that decides for itself is never told to hold or drop a run.
    #[tokio::test]
    async fn an_sdk_that_decides_for_itself_is_told_nothing() {
        let mut driver = driver(1);
        let first = driver
            .activate(work_for("run-a", "act-1", journal(&[], 0), false))
            .await;
        driver.answer(&first, vec![charge("charge_1", false)]).await;
        let other = driver
            .activate(work_for("run-b", "act-1", journal(&[], 0), false))
            .await;
        assert!(!first.hold && !other.hold);
        assert!(other.release_runs.is_empty());
    }
}
