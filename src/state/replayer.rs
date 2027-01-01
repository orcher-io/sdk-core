//! Replay of a workflow's execution journal.
//!
//! The replayer checks a workflow's execution journal (the event-sourced history of
//! the run) entry by entry, and reports anything in it that would stop a replay from
//! reproducing the original run.
//!
//! ## Determinism
//!
//! The replayer:
//! - replays entries in order to rebuild state;
//! - flags entry IDs that are out of sequence or duplicated;
//! - flags entries the state machine cannot apply;
//! - compares the commands the workflow code issues with the steps the journal recorded
//!   ([`Replayer::replay_with_commands`], [`Replayer::check_commands`]).
//!
//! A step is identified by the id the workflow code gives it: a task's `task_id`, a timer's
//! `timer_id`, a child workflow's `workflow_id`. The engine matches commands to what it already
//! has by that id alone, so a step id reused for different work is served the old work's
//! result. That is what the comparison catches.
//!
//! ## Recorded steps the code no longer reaches
//!
//! The steps a journal *recorded* are the commands the workflow code itself gave, as the
//! engine journaled them: `TaskScheduled` (a task), `TimerStarted` (a timer, including the
//! deadline of a wait for an event) and `ChildWorkflowExecutionStarted` (a child workflow).
//! Nothing else in a journal is a recorded step. Events received, timers fired, task and child
//! outcomes, inline closure and side-effect results (`StepCompleted`), cancellation requests,
//! updates and queries are what the workflow was handed, not what it commanded, and the code
//! may legitimately leave any of them unread.
//!
//! Replayed against its journal, deterministic code reaches every recorded step again: it
//! takes the step's outcome from the journal, or, for one still open, issues it again. An
//! activation in which the language SDK reports the steps it reached
//! ([`ExecutionResult::reached_steps`](crate::protocol::ExecutionResult::reached_steps)) is held
//! to that: if a recorded step was not reached, and the activation issues a step the journal
//! never recorded or ends the workflow, the code no longer does what it did when the journal
//! was written, and continuing would run a different workflow on top of the old one's history.
//! A run whose journal records a cancellation request is not held to it, since a language SDK
//! may stop the code short on cancellation.

use crate::error::{Error, Result};
use crate::log_text::LogText;
use crate::protocol::result::AnsweredKind;
use crate::protocol::{Command, ExecutionResult};
use crate::state::journal::JournalSequence;
use crate::types::WorkflowExecution;
use orcher_proto::orcher::v1::{journal_entry::Attributes, EntryType, JournalEntry};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::time::Duration;

/// The failure type of a workflow activation whose commands do not match its
/// journal.
///
/// Such an activation is not applied: the worker logs the violation and
/// hands the activation back to the engine to be tried again after a pause,
/// so the run stays open until code that replays its journal picks it up.
pub const NON_DETERMINISM_FAILURE_TYPE: &str = "NonDeterminismError";

/// What a [`DeterminismViolation`] is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ViolationKind {
    /// The journal itself is malformed: an entry out of sequence, an entry id
    /// seen twice, an entry that cannot be processed.
    Journal,
    /// The workflow code, replayed against the journal, issued commands that
    /// do not match the steps the journal recorded: the code changed
    /// incompatibly since the journal was written, or it is not deterministic.
    NonDeterminism,
}

/// Which of the workflow code's commands are given to
/// [`Replayer::check_commands`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CommandCoverage {
    /// Every command the workflow code issued, in order, including those for
    /// steps the journal already resolved: what a replay harness records by
    /// running the code once against the whole journal.
    ///
    /// Compared step by step with the journal, so a step changed, removed,
    /// added or moved within the replayed part is found. Steps issued past
    /// the last one the journal recorded are new work, and fine.
    Complete,
    /// Only the commands of one activation: a language SDK issues nothing
    /// for a step the journal already resolved, so an activation carries the
    /// steps still open and the new ones.
    ///
    /// Only a step whose id the journal already recorded can be checked, and
    /// only against what the journal recorded for it. An activation that also
    /// reports the steps the code reached is checked further by
    /// [`Replayer::check_activation`].
    Activation,
}

/// How serious a determinism violation is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ViolationSeverity {
    /// May not affect correctness, but should be reviewed.
    Warning,
    /// A determinism violation that may make execution incorrect. Replay continues unless
    /// strict mode is on.
    Error,
    /// A severe violation. Replay stops and the result is marked unsuccessful.
    Critical,
}

/// A determinism problem found while replaying a journal.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct DeterminismViolation {
    /// What the violation is about.
    pub kind: ViolationKind,

    /// How serious the violation is.
    pub severity: ViolationSeverity,

    /// ID of the journal entry where the violation was found.
    pub event_id: i64,

    /// The id of the step the violation is about, when it is about one.
    pub step_id: Option<String>,

    /// Human-readable description.
    pub description: String,

    /// The expected value, where one applies.
    pub expected: Option<String>,

    /// The value actually found, where one applies.
    pub actual: Option<String>,

    /// What differed between the journal and the workflow code, for a
    /// non-determinism violation that knows.
    pub difference: Option<Difference>,
}

/// What differed between a journal and the workflow code replaying it.
///
/// Determinism compares what makes two calls the same durable operation and
/// never their payloads, so these are the only ways a replay can differ.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Difference {
    /// A task where the journal has a timer, or any other kind of step.
    Kind,
    /// Another step id at the same place.
    StepId,
    /// A task of another type.
    TaskType,
    /// A child workflow of another type.
    WorkflowType,
    /// A timer of another length.
    Duration,
    /// The journal's steps, reached in another order.
    Order,
    /// A step the journal recorded that the code no longer reaches.
    Unreached,
    /// A step issued where the journal records the workflow ending.
    Ended,
}

impl fmt::Display for Difference {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Kind => "kind of step",
            Self::StepId => "step id",
            Self::TaskType => "task type",
            Self::WorkflowType => "child workflow type",
            Self::Duration => "timer duration",
            Self::Order => "order of steps",
            Self::Unreached => "steps reached",
            Self::Ended => "end of the workflow",
        })
    }
}

/// What determinism compares for each kind of step, besides its kind: the
/// fields that make two calls the same durable operation. Payloads (inputs,
/// results, headers), retry policies, queues and timeouts other than a
/// timer's are never compared, so changing them does not break a running
/// workflow; changing anything listed here does. Ship such a change as a new
/// workflow release. This table changes only with the protocol version
/// (`docs/kernel-protocol-v1.md` §8.2).
const COMPARED: &[(StepKind, &[Difference])] = &[
    (StepKind::Task, &[Difference::StepId, Difference::TaskType]),
    (StepKind::Timer, &[Difference::StepId, Difference::Duration]),
    (
        StepKind::ChildWorkflow,
        &[Difference::StepId, Difference::WorkflowType],
    ),
];

impl DeterminismViolation {
    /// Creates a violation of the journal's own consistency, with no expected or actual value.
    pub fn new(severity: ViolationSeverity, event_id: i64, description: impl Into<String>) -> Self {
        Self {
            kind: ViolationKind::Journal,
            severity,
            event_id,
            step_id: None,
            description: description.into(),
            expected: None,
            actual: None,
            difference: None,
        }
    }

    /// Creates a violation of the journal's own consistency that records the expected and
    /// actual values.
    pub fn with_values(
        severity: ViolationSeverity,
        event_id: i64,
        description: impl Into<String>,
        expected: impl Into<String>,
        actual: impl Into<String>,
    ) -> Self {
        Self {
            expected: Some(expected.into()),
            actual: Some(actual.into()),
            ..Self::new(severity, event_id, description)
        }
    }

    /// Creates a non-determinism violation: at `step_id`, recorded by journal
    /// entry `event_id`, the journal holds `expected` and the workflow code
    /// issued `actual`.
    pub fn non_determinism(
        event_id: i64,
        step_id: impl Into<String>,
        description: impl Into<String>,
        expected: impl Into<String>,
        actual: impl Into<String>,
    ) -> Self {
        Self {
            kind: ViolationKind::NonDeterminism,
            step_id: Some(step_id.into()),
            ..Self::with_values(
                ViolationSeverity::Critical,
                event_id,
                description,
                expected,
                actual,
            )
        }
    }

    /// Records what differed.
    pub fn with_difference(mut self, difference: Difference) -> Self {
        self.difference = Some(difference);
        self
    }
}

impl fmt::Display for DeterminismViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.description)?;
        if let (Some(expected), Some(actual)) = (&self.expected, &self.actual) {
            write!(f, ": expected {expected}, actual {actual}")?;
        }
        Ok(())
    }
}

/// The kinds of step compared with the journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum StepKind {
    Task,
    Timer,
    ChildWorkflow,
}

/// A step, as the journal recorded it or as the workflow code issued it.
#[derive(Debug, Clone)]
struct Step {
    kind: StepKind,
    id: String,
    /// The task type or child workflow type, where it is known.
    work_type: Option<String>,
    /// A timer's duration, where it is known: a timer of another length at
    /// the same step is a different decision.
    duration: Option<Duration>,
    /// The journal entry that recorded it; 0 for one the code issued.
    entry_id: i64,
}

impl Step {
    fn from_command(command: &Command) -> Option<Self> {
        let (kind, id, work_type, duration) = match command {
            Command::ScheduleTask(cmd) => {
                (StepKind::Task, &cmd.task_id, Some(&cmd.task_type), None)
            }
            Command::StartTimer(cmd) => (StepKind::Timer, &cmd.timer_id, None, Some(cmd.duration)),
            Command::StartChildWorkflow(cmd) => (
                StepKind::ChildWorkflow,
                &cmd.workflow_id,
                Some(&cmd.workflow_type),
                None,
            ),
            _ => return None,
        };
        Some(Self {
            kind,
            id: id.clone(),
            work_type: work_type.cloned(),
            duration,
            entry_id: 0,
        })
    }

    /// The first of the compared fields ([`COMPARED`]) in which `issued`
    /// differs from this recorded step. A value the journal or the code does
    /// not carry is not held against the code.
    fn first_difference(&self, issued: &Step) -> Option<Difference> {
        if self.kind != issued.kind {
            return Some(Difference::Kind);
        }
        let compared = COMPARED
            .iter()
            .find(|(kind, _)| *kind == self.kind)
            .map(|(_, fields)| *fields)
            .unwrap_or(&[]);
        compared.iter().copied().find(|field| match field {
            Difference::StepId => self.id != issued.id,
            Difference::TaskType | Difference::WorkflowType => {
                matches!((&self.work_type, &issued.work_type), (Some(r), Some(i)) if r != i)
            }
            // At the precision the engine records a timer in: whole
            // milliseconds, so a duration with a finer part is not held
            // against the code.
            Difference::Duration => matches!(
                (self.duration, issued.duration),
                (Some(r), Some(i)) if r.as_millis() != i.as_millis()
            ),
            _ => false,
        })
    }
}

impl fmt::Display for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (what, typed) = match self.kind {
            StepKind::Task => ("task", "of type"),
            StepKind::Timer => ("timer", ""),
            StepKind::ChildWorkflow => ("child workflow", "of type"),
        };
        write!(f, "{what} {:?}", self.id)?;
        if let Some(work_type) = &self.work_type {
            write!(f, " {typed} {work_type:?}")?;
        }
        if let Some(duration) = self.duration {
            write!(f, " for {duration:?}")?;
        }
        Ok(())
    }
}

/// The steps a journal recorded, ready to compare commands with.
#[derive(Debug, Clone, Default)]
pub(crate) struct JournalSteps {
    /// Tasks and timers, in the order the journal recorded them: the engine
    /// journals them as it processes each command, in command order.
    ordered: Vec<Step>,
    /// Every recorded step, children included, in journal order, the first
    /// record of each.
    recorded: Vec<Step>,
    /// Every recorded step by kind and id, the first record of each.
    by_id: HashMap<(StepKind, String), Step>,
    /// The journal records that the workflow completed.
    completed: Option<i64>,
    /// The journal records a request to cancel the workflow.
    cancel_requested: bool,
}

impl JournalSteps {
    pub(crate) fn from_journal(journal: &[JournalEntry]) -> Self {
        let mut steps = Self::default();
        steps.extend(journal);
        steps
    }

    /// Adds the steps of `entries`, the entries that follow those these
    /// steps were read from.
    pub(crate) fn extend(&mut self, entries: &[JournalEntry]) {
        let steps = self;
        for entry in entries {
            let step = match &entry.attributes {
                Some(Attributes::TaskScheduled(attrs)) => Step {
                    kind: StepKind::Task,
                    id: attrs.task_id.clone(),
                    work_type: Some(attrs.task_type.clone()).filter(|t| !t.is_empty()),
                    duration: None,
                    entry_id: entry.entry_id,
                },
                Some(Attributes::TimerStarted(attrs)) => Step {
                    kind: StepKind::Timer,
                    id: attrs.timer_id.clone(),
                    work_type: None,
                    duration: attrs.start_to_fire_timeout.as_ref().and_then(|d| {
                        Some(
                            Duration::from_secs(u64::try_from(d.seconds).ok()?)
                                + Duration::from_nanos(u64::try_from(d.nanos).ok()?),
                        )
                    }),
                    entry_id: entry.entry_id,
                },
                // Not in `ordered`: what a worker reads of a child is its
                // start, journaled when the child starts rather than where
                // its command stood among the others. "unknown" stands for a
                // type the engine did not record.
                Some(Attributes::ChildWorkflowExecutionStarted(attrs)) => Step {
                    kind: StepKind::ChildWorkflow,
                    id: attrs.workflow_id.clone(),
                    work_type: Some(attrs.workflow_type.clone())
                        .filter(|t| !t.is_empty() && t != "unknown"),
                    duration: None,
                    entry_id: entry.entry_id,
                },
                _ => {
                    if entry.entry_type == EntryType::WorkflowExecutionCompleted as i32 {
                        steps.completed.get_or_insert(entry.entry_id);
                    }
                    if entry.entry_type == EntryType::WorkflowExecutionCancelRequested as i32 {
                        steps.cancel_requested = true;
                    }
                    continue;
                }
            };
            if step.id.is_empty() {
                continue;
            }
            let key = (step.kind, step.id.clone());
            if steps.by_id.contains_key(&key) {
                continue;
            }
            if step.kind != StepKind::ChildWorkflow {
                steps.ordered.push(step.clone());
            }
            steps.recorded.push(step.clone());
            steps.by_id.insert(key, step);
        }
    }

    /// Check one activation's result: its commands as
    /// [`CommandCoverage::Activation`], and, when the language SDK reported the
    /// steps the code reached, that it did not leave a recorded step behind;
    /// see the [module documentation](self).
    pub(crate) fn check_activation(&self, result: &ExecutionResult) -> Vec<DeterminismViolation> {
        let mut violations = self.check(&result.commands, CommandCoverage::Activation);
        if violations.is_empty() {
            violations.extend(self.answered_for_other_work(result));
        }
        if violations.is_empty() {
            violations.extend(self.out_of_order(result));
        }
        if violations.is_empty() {
            violations.extend(self.left_behind(result));
        }
        violations
    }

    /// A recorded step whose outcome the code took for other work than the
    /// journal recorded there.
    ///
    /// A call the journal already answered issues no command, so the commands
    /// do not show it: the language SDK says what each such call was for
    /// instead. Code that gained a task ahead of a recorded one calls the new
    /// task where the recorded one stood; without this it is handed the
    /// recorded task's result, and the recorded task, pushed one step on, runs
    /// a second time as new work. A call that does not say what it was for is
    /// not held against the code.
    fn answered_for_other_work(&self, result: &ExecutionResult) -> Option<DeterminismViolation> {
        result.answered_calls.iter().find_map(|call| {
            let kind = match call.kind {
                AnsweredKind::Task => StepKind::Task,
                AnsweredKind::Timer => StepKind::Timer,
                AnsweredKind::Child => StepKind::ChildWorkflow,
            };
            let recorded = self.by_id.get(&(kind, call.step_id.clone()))?;
            let called = Step {
                kind,
                id: call.step_id.clone(),
                work_type: call.work_type.clone(),
                duration: call.duration,
                entry_id: 0,
            };
            let difference = recorded.first_difference(&called)?;
            Some(
                DeterminismViolation::non_determinism(
                    recorded.entry_id,
                    &recorded.id,
                    format!(
                        "Non-deterministic workflow: step {:?} (journal entry {}) is {recorded}, \
                         and the workflow code now calls {called} there, which would be handed \
                         the recorded step's outcome: its {difference} differs",
                        recorded.id, recorded.entry_id
                    ),
                    recorded.to_string(),
                    called.to_string(),
                )
                .with_difference(difference),
            )
        })
    }

    /// A recorded step the code reached out of the order the journal recorded
    /// it in.
    ///
    /// The steps the code reached that the journal recorded, in the order the
    /// code reached them, must be the journal's own steps from its first, in
    /// its order. Ids alone cannot show this: a timed wait numbers its timers
    /// on its own and tasks number on theirs, so code that inserts a task
    /// before a loop reaches every recorded id, one round out of step. Steps
    /// the journal does not record are new work and are not compared here.
    /// Stopping short (for a cancellation, say) reaches a prefix, which is in
    /// order.
    fn out_of_order(&self, result: &ExecutionResult) -> Option<DeterminismViolation> {
        let reached = result.reached_steps.as_deref()?;
        let recorded_ids: HashMap<&str, &Step> = self
            .ordered
            .iter()
            .map(|step| (step.id.as_str(), step))
            .collect();
        let reached_recorded = reached
            .iter()
            .filter_map(|id| recorded_ids.get(id.as_str()).copied());
        for (position, (reached, recorded)) in reached_recorded.zip(&self.ordered).enumerate() {
            if reached.id != recorded.id {
                return Some(
                    DeterminismViolation::non_determinism(
                        recorded.entry_id,
                        &recorded.id,
                        format!(
                            "Non-deterministic workflow: step {} of the journal (entry {}) is \
                         {recorded}, but the workflow code reached {reached} there instead: \
                         the code no longer takes its steps in the order the journal \
                         recorded them",
                            position + 1,
                            recorded.entry_id,
                        ),
                        recorded.to_string(),
                        reached.to_string(),
                    )
                    .with_difference(Difference::Order),
                );
            }
        }
        None
    }

    /// Every step the journal recorded is among the steps `result` reached or
    /// issued: the code has replayed its history in full and runs past it.
    /// `false` for a result that does not say which steps it reached.
    pub(crate) fn replayed_in_full(&self, result: &ExecutionResult) -> bool {
        let Some(reached) = result.reached_steps.as_deref() else {
            return false;
        };
        let issued: Vec<Step> = result
            .commands
            .iter()
            .filter_map(Step::from_command)
            .collect();
        let consumed: HashSet<&str> = reached
            .iter()
            .map(String::as_str)
            .chain(issued.iter().map(|step| step.id.as_str()))
            .collect();
        self.recorded
            .iter()
            .all(|step| consumed.contains(step.id.as_str()))
    }

    /// A recorded step the code did not reach, in an activation that issues
    /// new work or ends the workflow.
    fn left_behind(&self, result: &ExecutionResult) -> Option<DeterminismViolation> {
        let reached = result.reached_steps.as_deref()?;
        if self.cancel_requested {
            return None;
        }
        let issued: Vec<Step> = result
            .commands
            .iter()
            .filter_map(Step::from_command)
            .collect();

        // What the activation would do that cannot be taken back. Commands
        // that are neither (an open step issued again, an event sent, a wait)
        // are let through: if the code went astray, the activation that acts
        // on it is the one stopped.
        let new_step = issued
            .iter()
            .find(|step| !self.by_id.contains_key(&(step.kind, step.id.clone())));
        let ending = result.commands.iter().find_map(|command| match command {
            Command::CompleteWorkflow(_) => Some("completed the workflow"),
            Command::FailWorkflow(_) => Some("failed the workflow"),
            Command::RestartFresh(_) => Some("restarted the workflow as a fresh run"),
            Command::CancelWorkflowExecution(_) => Some("canceled the workflow"),
            _ => None,
        });
        let did = match (new_step, ending) {
            (Some(step), _) => format!("issued new work, {step}"),
            (None, Some(ending)) => ending.to_string(),
            (None, None) if result.restart_fresh.is_some() => {
                "restarted the workflow as a fresh run".to_string()
            }
            (None, None) if !result.successful => {
                let error = result
                    .error
                    .as_ref()
                    .map(|e| e.message.as_str())
                    .unwrap_or("no message");
                format!("failed the workflow ({error})")
            }
            (None, None) => return None,
        };

        let consumed: HashSet<&str> = reached
            .iter()
            .map(String::as_str)
            .chain(issued.iter().map(|step| step.id.as_str()))
            .collect();
        let left: Vec<(usize, &Step)> = self
            .recorded
            .iter()
            .enumerate()
            .filter(|(_, step)| !consumed.contains(step.id.as_str()))
            .collect();
        let &(position, first) = left.first()?;

        const LISTED: usize = 5;
        let mut listed = left
            .iter()
            .take(LISTED)
            .map(|(_, step)| format!("{step} (entry {})", step.entry_id))
            .collect::<Vec<_>>()
            .join(", ");
        if left.len() > LISTED {
            listed.push_str(&format!(" and {} more", left.len() - LISTED));
        }
        Some(
            DeterminismViolation::non_determinism(
                first.entry_id,
                &first.id,
                format!(
                    "Non-deterministic workflow: step {} of the journal (entry {}) is {first}, \
                 which the workflow code no longer reaches: replaying the journal, the code \
                 instead {did}. Recorded steps not reached: {listed}",
                    position + 1,
                    first.entry_id,
                ),
                first.to_string(),
                match new_step {
                    Some(step) => step.to_string(),
                    None => format!("the code {did}"),
                },
            )
            .with_difference(Difference::Unreached),
        )
    }

    /// Compare `commands` with the recorded steps; see [`CommandCoverage`].
    pub(crate) fn check(
        &self,
        commands: &[Command],
        coverage: CommandCoverage,
    ) -> Vec<DeterminismViolation> {
        let issued: Vec<Step> = commands.iter().filter_map(Step::from_command).collect();
        let mut violations = Vec::new();

        // A step id the journal recorded, issued for other work. Children are
        // only checked this way: their place among the steps is not journaled.
        let kinds: &[StepKind] = match coverage {
            CommandCoverage::Complete => &[StepKind::ChildWorkflow],
            CommandCoverage::Activation => {
                &[StepKind::Task, StepKind::Timer, StepKind::ChildWorkflow]
            }
        };
        for step in issued.iter().filter(|s| kinds.contains(&s.kind)) {
            if let Some(recorded) = self.by_id.get(&(step.kind, step.id.clone())) {
                if let Some(difference) = recorded.first_difference(step) {
                    violations.push(
                        DeterminismViolation::non_determinism(
                            recorded.entry_id,
                            &recorded.id,
                            format!(
                                "Non-deterministic workflow: step {:?} (journal entry {}) is \
                             issued for other work than the journal recorded: its {difference} \
                             differs",
                                recorded.id, recorded.entry_id
                            ),
                            recorded.to_string(),
                            step.to_string(),
                        )
                        .with_difference(difference),
                    );
                }
            }
        }
        if coverage == CommandCoverage::Activation {
            return violations;
        }

        // Every step, in order: the code must issue the steps the journal
        // recorded, in the order it recorded them, before any new one. The
        // first difference is reported; everything after it has shifted.
        let ordered: Vec<&Step> = issued
            .iter()
            .filter(|s| s.kind != StepKind::ChildWorkflow)
            .collect();
        for (position, recorded) in self.ordered.iter().enumerate() {
            match ordered.get(position) {
                Some(step) => {
                    let Some(difference) = recorded.first_difference(step) else {
                        continue;
                    };
                    violations.push(
                        DeterminismViolation::non_determinism(
                            recorded.entry_id,
                            &recorded.id,
                            format!(
                                "Non-deterministic workflow: step {} of the journal (entry {}) is \
                             not what the workflow code issued there: its {difference} differs",
                                position + 1,
                                recorded.entry_id
                            ),
                            recorded.to_string(),
                            step.to_string(),
                        )
                        .with_difference(difference),
                    );
                    return violations;
                }
                None => {
                    violations.push(
                        DeterminismViolation::non_determinism(
                            recorded.entry_id,
                            &recorded.id,
                            format!(
                            "Non-deterministic workflow: step {} of the journal (entry {}) was \
                             never issued by the workflow code",
                            position + 1,
                            recorded.entry_id
                        ),
                            recorded.to_string(),
                            "nothing",
                        )
                        .with_difference(Difference::Unreached),
                    );
                    return violations;
                }
            }
        }

        // Past the recorded steps is new work, unless the journal says the
        // workflow already completed there.
        if let Some(completed) = self.completed {
            if let Some(step) = ordered.get(self.ordered.len()) {
                violations.push(
                    DeterminismViolation::non_determinism(
                        completed,
                        &step.id,
                        format!(
                            "Non-deterministic workflow: the journal records the workflow \
                         completing (entry {completed}), and the workflow code issued a step \
                         there instead"
                        ),
                        "the workflow to complete",
                        step.to_string(),
                    )
                    .with_difference(Difference::Ended),
                );
            }
        }
        violations
    }
}

/// Outcome of a replay: any violations found.
#[derive(Debug)]
pub struct ReplayResult {
    /// Violations found during replay, in the order found.
    pub violations: Vec<DeterminismViolation>,

    /// `false` if replay stopped early or found a critical violation.
    pub success: bool,
}

impl ReplayResult {
    /// Returns `true` if any violation is `Critical`.
    pub fn has_critical_violations(&self) -> bool {
        self.violations
            .iter()
            .any(|v| v.severity == ViolationSeverity::Critical)
    }
}

/// Rebuilds workflow state by replaying an execution journal and checks it for
/// determinism problems.
///
/// # Determinism checks
///
/// - Sequence: entry IDs must run 1, 2, 3, ... with no gaps.
/// - Duplicates: an entry ID may appear only once.
/// - Entries: every entry must be accepted in sequence, with a known type.
/// - Commands and non-deterministic operations: hooks run on each entry when enabled, but
///   report nothing, because neither can be judged from journal entries alone.
///
/// A replayer keeps tracking state between calls; [`replay`](Self::replay) clears it at the
/// start, so one replayer can replay many workflows in turn.
///
/// # Examples
///
/// ```rust,ignore
/// use orcher_sdk_core::state::{Replayer, ReplayConfig};
/// use orcher_sdk_core::types::WorkflowExecution;
///
/// let config = ReplayConfig::default();
/// let replayer = Replayer::new(config);
///
/// let execution = WorkflowExecution {
///     workflow_id: "workflow-123".to_string(),
///     run_id: "run-456".to_string(),
/// };
///
/// let journal = vec![]; // JournalEntry list
/// let result = replayer.replay(execution, journal).unwrap();
///
/// if result.has_critical_violations() {
///     eprintln!("Critical determinism violations detected!");
/// }
/// ```
pub struct Replayer {
    config: ReplayConfig,

    /// Entry IDs seen so far in the current replay, to detect duplicates.
    seen_event_ids: HashSet<i64>,
}

/// Configuration for a [`Replayer`].
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ReplayConfig {
    /// Stop at the first violation of any severity. Default: `false`.
    pub strict_mode: bool,

    /// Treat a gap in the entry ID sequence as `Critical`, which stops replay, rather than
    /// `Error`. Default: `true`.
    pub fail_on_missing_events: bool,

    /// Compare the workflow code's commands with the steps the journal recorded, where the
    /// commands are given: [`Replayer::replay_with_commands`], and every activation a
    /// [`WorkflowDriver`](crate::worker::WorkflowDriver) completes. Default: `true`.
    pub verify_commands: bool,

    /// Maximum number of entries a journal may have; longer journals are rejected. 0 means
    /// unlimited. Default: 0.
    pub max_events: usize,
}

impl Default for ReplayConfig {
    fn default() -> Self {
        Self {
            strict_mode: false,
            fail_on_missing_events: true,
            verify_commands: true,
            max_events: 0,
        }
    }
}

impl Replayer {
    /// Creates a replayer with the given configuration.
    pub fn new(config: ReplayConfig) -> Self {
        Self {
            config,
            seen_event_ids: HashSet::new(),
        }
    }

    /// Replays `journal` to rebuild the workflow's state, collecting any violations.
    ///
    /// Replay stops early, with `success` set to `false`, at the first `Critical` violation,
    /// or at any violation in strict mode. Otherwise it runs to the end and `success` is
    /// `true` unless a critical violation was found.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidExecutionJournal`] if the journal is longer than
    /// [`ReplayConfig::max_events`]. Violations are reported in the result, not as errors.
    ///
    /// # Examples
    ///
    /// ```rust,ignore
    /// # use orcher_sdk_core::state::{Replayer, ReplayConfig};
    /// # use orcher_sdk_core::types::WorkflowExecution;
    /// let replayer = Replayer::new(ReplayConfig::default());
    /// let execution = WorkflowExecution {
    ///     workflow_id: "wf-1".to_string(),
    ///     run_id: "run-1".to_string(),
    /// };
    /// let result = replayer.replay(execution, vec![]).unwrap();
    /// assert!(result.success);
    /// ```
    pub fn replay(
        &mut self,
        execution: WorkflowExecution,
        journal: Vec<JournalEntry>,
    ) -> Result<ReplayResult> {
        self.replay_from(execution, &journal, 0)
    }

    /// Replays `journal` from the entry at `from` (0-based), its entries
    /// before that already replayed by this process: as [`Self::replay`],
    /// at the cost of the new entries alone.
    pub(crate) fn replay_from(
        &mut self,
        execution: WorkflowExecution,
        journal: &[JournalEntry],
        from: usize,
    ) -> Result<ReplayResult> {
        tracing::debug!(
            workflow_id = %LogText(&execution.workflow_id),
            run_id = %LogText(&execution.run_id),
            event_count = journal.len(),
            "Starting execution journal replay"
        );

        // Tracking state from a previous replay must not leak into this one.
        self.seen_event_ids.clear();

        let mut violations = Vec::new();
        let mut journal_sequence = JournalSequence::after(from as i64);

        if self.config.max_events > 0 && journal.len() > self.config.max_events {
            return Err(Error::InvalidExecutionJournal {
                reason: format!(
                    "Execution journal exceeds maximum entries: {} > {}",
                    journal.len(),
                    self.config.max_events
                ),
            });
        }

        for (idx, entry) in journal.iter().enumerate().skip(from) {
            tracing::debug!(
                workflow_id = %LogText(&execution.workflow_id),
                entry_id = entry.entry_id,
                entry_type = entry.entry_type,
                position = idx,
                "Replaying journal entry"
            );

            if let Some(violation) = self.validate_event_sequence(entry, idx) {
                violations.push(violation.clone());

                if self.config.strict_mode || violation.severity == ViolationSeverity::Critical {
                    return Ok(ReplayResult {
                        violations,
                        success: false,
                    });
                }
            }

            // A duplicate entry ID is always critical, whatever the configuration.
            if !self.seen_event_ids.insert(entry.entry_id) {
                let violation = DeterminismViolation::new(
                    ViolationSeverity::Critical,
                    entry.entry_id,
                    format!("Duplicate entry ID detected: {}", entry.entry_id),
                );
                violations.push(violation);

                return Ok(ReplayResult {
                    violations,
                    success: false,
                });
            }

            if let Err(e) = journal_sequence.accept(entry) {
                let violation = DeterminismViolation::new(
                    ViolationSeverity::Critical,
                    entry.entry_id,
                    format!("Failed to process entry: {}", e),
                );
                violations.push(violation);

                return Ok(ReplayResult {
                    violations,
                    success: false,
                });
            }
        }

        tracing::debug!(
            workflow_id = %LogText(&execution.workflow_id),
            events_replayed = journal.len(),
            violations = violations.len(),
            "Execution journal replay complete"
        );

        let success = violations.is_empty()
            || !violations
                .iter()
                .any(|v| v.severity == ViolationSeverity::Critical);

        Ok(ReplayResult {
            violations,
            success,
        })
    }

    /// Checks that the entry at `position` (0-based) has ID `position + 1`.
    fn validate_event_sequence(
        &self,
        entry: &JournalEntry,
        position: usize,
    ) -> Option<DeterminismViolation> {
        let expected_id = (position + 1) as i64;

        if entry.entry_id != expected_id {
            return Some(DeterminismViolation::with_values(
                if self.config.fail_on_missing_events {
                    ViolationSeverity::Critical
                } else {
                    ViolationSeverity::Error
                },
                entry.entry_id,
                "Entry ID sequence violation",
                expected_id.to_string(),
                entry.entry_id.to_string(),
            ));
        }

        None
    }

    /// Replays the execution journal, and compares with it the commands the
    /// workflow code issued when run against that journal.
    ///
    /// `commands` is every command the workflow code issued, in order,
    /// including those for steps the journal already resolved
    /// ([`CommandCoverage::Complete`]). A step the code changed, removed,
    /// added or moved within the part of the workflow the journal recorded
    /// is reported as a critical [`ViolationKind::NonDeterminism`] violation,
    /// naming the step, what the journal recorded and what the code issued.
    /// Steps issued past the last one the journal recorded are new work.
    ///
    /// The commands are compared only when
    /// [`verify_commands`](ReplayConfig::verify_commands) is set, and only
    /// with a journal that replayed without a critical violation.
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn replay_with_commands(
        &mut self,
        execution: WorkflowExecution,
        journal: Vec<JournalEntry>,
        commands: &[Command],
    ) -> Result<ReplayResult> {
        let steps = self
            .config
            .verify_commands
            .then(|| JournalSteps::from_journal(&journal));
        let mut result = self.replay(execution, journal)?;
        if let Some(steps) = steps {
            if result.success {
                let violations = steps.check(commands, CommandCoverage::Complete);
                if !violations.is_empty() {
                    for violation in &violations {
                        tracing::error!(
                            step_id = violation.step_id.as_deref().unwrap_or_default(),
                            entry_id = violation.event_id,
                            "{}",
                            crate::log_text::one_line(&violation.to_string())
                        );
                    }
                    result.success = false;
                    result.violations.extend(violations);
                }
            }
        }
        Ok(result)
    }

    /// Compares the workflow code's `commands` with the steps `journal`
    /// recorded, and returns what does not match.
    ///
    /// `coverage` says which of the code's commands these are; see
    /// [`CommandCoverage`]. Commands that are not steps — step results,
    /// events sent, cancellations, waits — are not compared. Every violation
    /// is of [`ViolationKind::NonDeterminism`].
    #[cfg_attr(not(test), allow(dead_code))]
    pub fn check_commands(
        journal: &[JournalEntry],
        commands: &[Command],
        coverage: CommandCoverage,
    ) -> Vec<DeterminismViolation> {
        JournalSteps::from_journal(journal).check(commands, coverage)
    }

    /// Checks one activation's result against the steps `journal` recorded.
    ///
    /// The result's commands are compared as [`CommandCoverage::Activation`]
    /// commands. When the result also reports the steps the code reached
    /// ([`ExecutionResult::reached_steps`]), a recorded step it did not reach,
    /// in an activation that issues a step the journal does not record or
    /// ends the workflow, is reported too: the code no longer does what it did
    /// when the journal was written (see the [module documentation](self)).
    /// Every violation is of [`ViolationKind::NonDeterminism`].
    pub fn check_activation(
        journal: &[JournalEntry],
        result: &ExecutionResult,
    ) -> Vec<DeterminismViolation> {
        JournalSteps::from_journal(journal).check_activation(result)
    }
}

impl Default for Replayer {
    fn default() -> Self {
        Self::new(ReplayConfig::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orcher_proto::orcher::v1::WorkflowExecutionStartedEventAttributes;

    fn create_test_execution() -> WorkflowExecution {
        WorkflowExecution {
            workflow_id: "test-workflow".to_string(),
            run_id: "test-run".to_string(),
        }
    }

    fn create_test_event(entry_id: i64, entry_type: EntryType) -> JournalEntry {
        JournalEntry {
            entry_id,
            timestamp: None,
            entry_type: entry_type as i32,
            version: 1,
            task_id: 0,
            attributes: None,
            ..Default::default()
        }
    }

    fn create_workflow_started_event(entry_id: i64) -> JournalEntry {
        use orcher_proto::orcher::v1::journal_entry::Attributes;

        JournalEntry {
            entry_id,
            timestamp: None,
            entry_type: EntryType::WorkflowExecutionStarted as i32,
            version: 1,
            task_id: 0,
            attributes: Some(Attributes::WorkflowExecutionStarted(
                WorkflowExecutionStartedEventAttributes {
                    workflow_type: "TestWorkflow".to_string(),
                    task_queue: "test-queue".to_string(),
                    input: vec![],
                    execution_timeout: None,
                    run_timeout: None,
                    task_timeout: None,
                    retry_policy: None,
                    cron_schedule: String::new(),
                    annotations: Default::default(),
                    labels: Default::default(),
                    started_by: "test".to_string(),
                    ..Default::default()
                },
            )),
            ..Default::default()
        }
    }

    #[test]
    fn test_replayer_creation() {
        let replayer = Replayer::new(ReplayConfig::default());
        assert!(!replayer.config.strict_mode);
    }

    #[test]
    fn test_replayer_default() {
        let replayer = Replayer::default();
        assert!(!replayer.config.strict_mode);
    }

    #[test]
    fn test_replay_empty_history() {
        let mut replayer = Replayer::new(ReplayConfig::default());
        let execution = create_test_execution();
        let result = replayer.replay(execution, vec![]).unwrap();

        assert!(result.success);
        assert_eq!(result.violations.len(), 0);
    }

    #[test]
    fn test_replay_single_event() {
        let mut replayer = Replayer::new(ReplayConfig::default());
        let execution = create_test_execution();
        let history = vec![create_workflow_started_event(1)];

        let result = replayer.replay(execution, history).unwrap();

        assert!(result.success);
        assert_eq!(result.violations.len(), 0);
    }

    #[test]
    fn test_replay_event_sequence() {
        let mut replayer = Replayer::new(ReplayConfig::default());
        let execution = create_test_execution();
        let history = vec![
            create_workflow_started_event(1),
            create_test_event(2, EntryType::ExecutionStepScheduled),
            create_test_event(3, EntryType::ExecutionStepStarted),
        ];

        let result = replayer.replay(execution, history).unwrap();

        assert!(result.success);
        assert_eq!(result.violations.len(), 0);
    }

    #[test]
    fn test_replay_out_of_sequence_events() {
        let mut replayer = Replayer::new(ReplayConfig::default());
        let execution = create_test_execution();

        // Entry IDs 1 and 3: 2 is missing.
        let history = vec![
            create_workflow_started_event(1),
            create_test_event(3, EntryType::ExecutionStepScheduled),
        ];

        let result = replayer.replay(execution, history).unwrap();

        assert!(!result.success || !result.violations.is_empty());
    }

    #[test]
    fn test_replay_duplicate_event_ids() {
        let mut replayer = Replayer::new(ReplayConfig::default());
        let execution = create_test_execution();

        let history = vec![
            create_workflow_started_event(1),
            create_workflow_started_event(1), // Duplicate
        ];

        let result = replayer.replay(execution, history).unwrap();

        assert!(!result.success);
        assert!(result.has_critical_violations());
    }

    #[test]
    fn test_replay_max_events_limit() {
        let mut replayer = Replayer::new(ReplayConfig {
            max_events: 2,
            ..Default::default()
        });
        let execution = create_test_execution();

        let history = vec![
            create_workflow_started_event(1),
            create_test_event(2, EntryType::ExecutionStepScheduled),
            create_test_event(3, EntryType::ExecutionStepStarted),
        ];

        let result = replayer.replay(execution, history);
        assert!(result.is_err());
    }

    #[test]
    fn test_violation_severity_checks() {
        let violation = DeterminismViolation::new(ViolationSeverity::Critical, 1, "Test violation");

        assert_eq!(violation.severity, ViolationSeverity::Critical);
    }

    #[test]
    fn test_replay_result_violation_filtering() {
        let mut replayer = Replayer::new(ReplayConfig::default());
        let execution = create_test_execution();

        // Entry 2 is missing, which produces a sequence violation.
        let history = vec![
            create_workflow_started_event(1),
            create_test_event(3, EntryType::ExecutionStepScheduled),
        ];

        let result = replayer.replay(execution, history).unwrap();

        assert!(result.violations.iter().any(|v| matches!(
            v.severity,
            ViolationSeverity::Critical | ViolationSeverity::Error
        )));
    }

    // ── Commands against the journal ────────────────────────────────────

    use crate::protocol::{
        CompleteWorkflowCommand, RecordStepResultCommand, ScheduleTaskCommand, SendEventCommand,
        StartChildWorkflowCommand, StartTimerCommand, WaitForEventCommand,
    };
    use orcher_proto::orcher::v1::{
        journal_entry::Attributes, ChildWorkflowExecutionStartedEventAttributes,
        TaskCompletedEventAttributes, TaskScheduledEventAttributes, TimerStartedEventAttributes,
    };
    use std::time::Duration;

    /// A journal: started, then each of `steps` in order, numbered from 1.
    fn journal(steps: Vec<Attributes>) -> Vec<JournalEntry> {
        std::iter::once(create_workflow_started_event(1))
            .chain(steps.into_iter().enumerate().map(|(i, attributes)| {
                let entry_type = match &attributes {
                    Attributes::TaskScheduled(_) => EntryType::TaskScheduled,
                    Attributes::TaskCompleted(_) => EntryType::TaskCompleted,
                    Attributes::TimerStarted(_) => EntryType::TimerStarted,
                    Attributes::ChildWorkflowExecutionStarted(_) => {
                        EntryType::ChildWorkflowExecutionStarted
                    }
                    Attributes::WorkflowExecutionCompleted(_) => {
                        EntryType::WorkflowExecutionCompleted
                    }
                    Attributes::TimerFired(_) => EntryType::TimerFired,
                    Attributes::EventReceived(_) => EntryType::EventReceived,
                    Attributes::StepCompleted(_) => EntryType::StepCompleted,
                    Attributes::WorkflowExecutionCancelRequested(_) => {
                        EntryType::WorkflowExecutionCancelRequested
                    }
                    other => panic!("no entry type for {other:?} in this test"),
                };
                JournalEntry {
                    entry_id: i as i64 + 2,
                    timestamp: None,
                    entry_type: entry_type as i32,
                    version: 1,
                    task_id: 0,
                    attributes: Some(attributes),
                    ..Default::default()
                }
            }))
            .collect()
    }

    fn scheduled(task_id: &str, task_type: &str) -> Attributes {
        Attributes::TaskScheduled(TaskScheduledEventAttributes {
            task_id: task_id.into(),
            task_type: task_type.into(),
            ..Default::default()
        })
    }

    fn task_done(scheduled_event_id: i64) -> Attributes {
        Attributes::TaskCompleted(TaskCompletedEventAttributes {
            scheduled_event_id,
            ..Default::default()
        })
    }

    fn timer_started(timer_id: &str) -> Attributes {
        Attributes::TimerStarted(TimerStartedEventAttributes {
            timer_id: timer_id.into(),
            ..Default::default()
        })
    }

    fn child_started(workflow_id: &str, workflow_type: &str) -> Attributes {
        Attributes::ChildWorkflowExecutionStarted(ChildWorkflowExecutionStartedEventAttributes {
            workflow_id: workflow_id.into(),
            workflow_type: workflow_type.into(),
            ..Default::default()
        })
    }

    fn workflow_completed() -> Attributes {
        Attributes::WorkflowExecutionCompleted(Default::default())
    }

    fn task(task_id: &str, task_type: &str) -> Command {
        Command::ScheduleTask(ScheduleTaskCommand {
            rate_limit: None,
            sequence: 0,
            task_id: task_id.into(),
            task_type: task_type.into(),
            task_queue: String::new(),
            input: vec![],
            timeout: Duration::from_secs(10),
            queue_timeout: None,
            heartbeat_timeout: None,
            retry_policy: None,
            headers: vec![],
            priority: 0,
        })
    }

    fn timer(timer_id: &str) -> Command {
        Command::StartTimer(StartTimerCommand {
            sequence: 0,
            timer_id: timer_id.into(),
            duration: Duration::from_secs(1),
        })
    }

    fn child(workflow_id: &str, workflow_type: &str) -> Command {
        Command::StartChildWorkflow(StartChildWorkflowCommand {
            sequence: 0,
            workflow_id: workflow_id.into(),
            workflow_type: workflow_type.into(),
            orphan_policy: crate::protocol::OrphanPolicy::Abandon,
            ..Default::default()
        })
    }

    fn complete() -> Command {
        Command::CompleteWorkflow(CompleteWorkflowCommand {
            result: crate::Payload::json(b"{}".to_vec()),
        })
    }

    /// Commands that are not steps, and never count as one.
    fn not_steps() -> Vec<Command> {
        vec![
            Command::RecordStepResult(RecordStepResultCommand {
                step_name: "closure_1".into(),
                step_type: 2,
                result: b"1".to_vec(),
                failure: None,
                execution_attempt: 1,
            }),
            Command::SendEvent(SendEventCommand {
                workflow_id: "other".into(),
                run_id: None,
                event_name: "ping".into(),
                payload: crate::Payload::json(b"{}".to_vec()),
                headers: vec![],
                step_id: None,
            }),
            Command::WaitForEvent(WaitForEventCommand {
                step_id: "event_go_3".into(),
                event_name: "go".into(),
                timeout_ms: None,
            }),
        ]
    }

    /// Replay `journal` with `commands` as every command the code issued.
    fn replayed(journal: Vec<JournalEntry>, commands: Vec<Command>) -> ReplayResult {
        Replayer::default()
            .replay_with_commands(create_test_execution(), journal, &commands)
            .unwrap()
    }

    /// The one non-determinism violation `result` carries.
    fn the_violation(result: &ReplayResult) -> &DeterminismViolation {
        let found: Vec<_> = result
            .violations
            .iter()
            .filter(|v| v.kind == ViolationKind::NonDeterminism)
            .collect();
        assert_eq!(
            found.len(),
            1,
            "expected one non-determinism violation, got {:?}",
            result.violations
        );
        assert!(
            !result.success,
            "a non-deterministic replay is not a success"
        );
        assert!(result.has_critical_violations());
        assert_eq!(found[0].severity, ViolationSeverity::Critical);
        found[0]
    }

    #[test]
    fn an_unchanged_workflow_replays_clean() {
        let history = journal(vec![
            scheduled("charge_0", "Charge"),
            task_done(2),
            timer_started("timer_1"),
            scheduled("ship_2", "Ship"),
            task_done(5),
            workflow_completed(),
        ]);
        let mut commands = vec![task("charge_0", "Charge"), timer("timer_1")];
        commands.extend(not_steps());
        commands.extend([task("ship_2", "Ship"), complete()]);
        let result = replayed(history, commands);
        assert!(result.success, "{:?}", result.violations);
        assert!(result.violations.is_empty(), "{:?}", result.violations);
    }

    #[test]
    fn a_different_task_type_at_the_same_step_is_reported() {
        let history = journal(vec![scheduled("task_0", "Charge"), task_done(2)]);
        let result = replayed(history, vec![task("task_0", "Refund"), complete()]);
        let violation = the_violation(&result);
        assert_eq!(violation.step_id.as_deref(), Some("task_0"));
        assert_eq!(violation.event_id, 2);
        assert_eq!(
            violation.expected.as_deref(),
            Some(r#"task "task_0" of type "Charge""#)
        );
        assert_eq!(
            violation.actual.as_deref(),
            Some(r#"task "task_0" of type "Refund""#)
        );
        let message = violation.to_string();
        assert!(message.contains("task_0"), "{message}");
        assert!(
            message.contains("Charge") && message.contains("Refund"),
            "{message}"
        );
    }

    #[test]
    fn a_removed_step_is_reported_where_the_journal_has_it() {
        let history = journal(vec![
            scheduled("validate_0", "Validate"),
            task_done(2),
            scheduled("charge_1", "Charge"),
            task_done(4),
        ]);
        let result = replayed(history, vec![task("charge_1", "Charge"), complete()]);
        let violation = the_violation(&result);
        assert_eq!(violation.step_id.as_deref(), Some("validate_0"));
        assert_eq!(violation.event_id, 2);
        assert_eq!(
            violation.expected.as_deref(),
            Some(r#"task "validate_0" of type "Validate""#)
        );
        assert_eq!(
            violation.actual.as_deref(),
            Some(r#"task "charge_1" of type "Charge""#)
        );
    }

    #[test]
    fn a_removed_last_step_is_reported_as_never_issued() {
        let history = journal(vec![
            scheduled("charge_0", "Charge"),
            task_done(2),
            timer_started("timer_1"),
        ]);
        let result = replayed(history, vec![task("charge_0", "Charge"), complete()]);
        let violation = the_violation(&result);
        assert_eq!(violation.step_id.as_deref(), Some("timer_1"));
        assert_eq!(violation.event_id, 4);
        assert_eq!(violation.expected.as_deref(), Some(r#"timer "timer_1""#));
        assert_eq!(violation.actual.as_deref(), Some("nothing"));
    }

    #[test]
    fn a_step_added_inside_the_replayed_part_is_reported() {
        let history = journal(vec![
            scheduled("charge_0", "Charge"),
            task_done(2),
            scheduled("ship_1", "Ship"),
            task_done(4),
        ]);
        let result = replayed(
            history,
            vec![
                task("charge_0", "Charge"),
                task("audit_1", "Audit"),
                task("ship_2", "Ship"),
            ],
        );
        let violation = the_violation(&result);
        assert_eq!(violation.step_id.as_deref(), Some("ship_1"));
        assert_eq!(violation.event_id, 4);
        assert_eq!(
            violation.actual.as_deref(),
            Some(r#"task "audit_1" of type "Audit""#)
        );
    }

    #[test]
    fn reordered_steps_are_reported() {
        let history = journal(vec![scheduled("a", "A"), scheduled("b", "B")]);
        let result = replayed(history, vec![task("b", "B"), task("a", "A")]);
        let violation = the_violation(&result);
        assert_eq!(violation.step_id.as_deref(), Some("a"));
        assert_eq!(
            violation.expected.as_deref(),
            Some(r#"task "a" of type "A""#)
        );
        assert_eq!(violation.actual.as_deref(), Some(r#"task "b" of type "B""#));
    }

    #[test]
    fn a_timer_where_the_journal_has_a_task_is_reported() {
        let history = journal(vec![scheduled("step_0", "Charge")]);
        let result = replayed(history, vec![timer("timer_0")]);
        let violation = the_violation(&result);
        assert_eq!(violation.step_id.as_deref(), Some("step_0"));
        assert_eq!(
            violation.actual.as_deref(),
            Some(r#"timer "timer_0" for 1s"#)
        );
    }

    #[test]
    fn new_steps_after_the_replayed_part_are_fine() {
        let history = journal(vec![scheduled("charge_0", "Charge"), task_done(2)]);
        let result = replayed(
            history,
            vec![
                task("charge_0", "Charge"),
                task("ship_1", "Ship"),
                timer("timer_2"),
                child("child_3", "Notify"),
            ],
        );
        assert!(result.success, "{:?}", result.violations);
        assert!(result.violations.is_empty(), "{:?}", result.violations);
    }

    #[test]
    fn steps_past_a_recorded_completion_are_reported() {
        let history = journal(vec![
            scheduled("charge_0", "Charge"),
            task_done(2),
            workflow_completed(),
        ]);
        let result = replayed(
            history,
            vec![
                task("charge_0", "Charge"),
                task("ship_1", "Ship"),
                complete(),
            ],
        );
        let violation = the_violation(&result);
        assert_eq!(violation.step_id.as_deref(), Some("ship_1"));
        assert_eq!(violation.event_id, 4);
    }

    #[test]
    fn a_child_workflow_of_another_type_is_reported() {
        let history = journal(vec![child_started("child_0", "Notify")]);
        let result = replayed(history, vec![child("child_0", "Invoice")]);
        let violation = the_violation(&result);
        assert_eq!(violation.step_id.as_deref(), Some("child_0"));
        assert_eq!(
            violation.expected.as_deref(),
            Some(r#"child workflow "child_0" of type "Notify""#)
        );
    }

    #[test]
    fn a_child_workflow_type_the_journal_does_not_know_is_not_held_against_the_code() {
        let history = journal(vec![child_started("child_0", "unknown")]);
        let result = replayed(history, vec![child("child_0", "Invoice")]);
        assert!(result.violations.is_empty(), "{:?}", result.violations);
    }

    #[test]
    fn commands_are_not_compared_when_verify_commands_is_off() {
        let history = journal(vec![scheduled("task_0", "Charge")]);
        let result = Replayer::new(ReplayConfig {
            verify_commands: false,
            ..ReplayConfig::default()
        })
        .replay_with_commands(
            create_test_execution(),
            history,
            &[task("task_0", "Refund")],
        )
        .unwrap();
        assert!(result.success);
        assert!(result.violations.is_empty());
    }

    #[test]
    fn a_violation_reads_as_the_step_and_both_sides() {
        let history = journal(vec![scheduled("task_0", "Charge")]);
        let result = replayed(history, vec![task("task_0", "Refund")]);
        assert_eq!(
            the_violation(&result).to_string(),
            r#"Non-deterministic workflow: step 1 of the journal (entry 2) is not what the workflow code issued there: its task type differs: expected task "task_0" of type "Charge", actual task "task_0" of type "Refund""#
        );
    }

    // An activation carries only the steps still open and the new ones.

    #[test]
    fn an_activation_reusing_a_step_id_for_another_task_type_is_reported() {
        let history = journal(vec![scheduled("task_0", "Charge")]);
        let violations = Replayer::check_commands(
            &history,
            &[task("task_0", "Refund")],
            CommandCoverage::Activation,
        );
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].kind, ViolationKind::NonDeterminism);
        assert_eq!(violations[0].step_id.as_deref(), Some("task_0"));
        assert_eq!(violations[0].event_id, 2);
        assert_eq!(
            violations[0].expected.as_deref(),
            Some(r#"task "task_0" of type "Charge""#)
        );
        assert_eq!(
            violations[0].actual.as_deref(),
            Some(r#"task "task_0" of type "Refund""#)
        );
    }

    #[test]
    fn an_activation_with_open_steps_reissued_and_new_ones_is_fine() {
        // A resolved step issues nothing; an open one is issued again; new
        // ones follow, in any order; and a race the code no longer waits on
        // is simply not issued.
        let history = journal(vec![
            scheduled("charge_0", "Charge"),
            task_done(2),
            scheduled("ship_1", "Ship"),
            timer_started("timer_2"),
            scheduled("audit_3", "Audit"),
        ]);
        let mut commands = vec![
            task("notify_4", "Notify"),
            task("ship_1", "Ship"),
            timer("timer_5"),
            child("child_6", "Invoice"),
        ];
        commands.extend(not_steps());
        commands.push(complete());
        let violations = Replayer::check_commands(&history, &commands, CommandCoverage::Activation);
        assert!(violations.is_empty(), "{violations:?}");
    }

    // ── Recorded steps an activation leaves behind ──────────────────────
    //
    // The language SDK reports every step the code reached. The journals are
    // shaped like the engine writes them: a wait for an event with a deadline
    // records its deadline timer `event_timeout_<name>_<n>`, a task its
    // `TaskScheduled`, and what the workflow is handed (fired timers, events,
    // task results, closure results) has entries of its own.

    use crate::protocol::{ExecutionError, FailWorkflowCommand};
    use orcher_proto::orcher::v1::{
        EventReceivedEventAttributes, StepCompletedEventAttributes, TimerFiredEventAttributes,
    };

    fn timer_fired(timer_id: &str) -> Attributes {
        Attributes::TimerFired(TimerFiredEventAttributes {
            timer_id: timer_id.into(),
            ..Default::default()
        })
    }

    fn event_received(event_name: &str) -> Attributes {
        Attributes::EventReceived(EventReceivedEventAttributes {
            event_name: event_name.into(),
            payload: br#"{"state":"pending"}"#.to_vec(),
            ..Default::default()
        })
    }

    fn closure_done(step_name: &str) -> Attributes {
        Attributes::StepCompleted(StepCompletedEventAttributes {
            step_name: step_name.into(),
            step_type: 2,
            result: b"1".to_vec(),
            ..Default::default()
        })
    }

    fn cancel_requested() -> Attributes {
        Attributes::WorkflowExecutionCancelRequested(Default::default())
    }

    fn fail_workflow() -> Command {
        Command::FailWorkflow(FailWorkflowCommand {
            message: "gave up".into(),
            details: None,
            error_type: "Escalated".into(),
        })
    }

    /// An activation's result: `commands`, having reached `reached`.
    fn activation(commands: Vec<Command>, reached: &[&str]) -> ExecutionResult {
        let mut result = ExecutionResult::success("test-run".into(), commands);
        result.set_reached_steps(reached.iter().map(|s| s.to_string()).collect());
        result
    }

    /// A status watch that waits for a `status` event with a deadline, then
    /// applies whatever came with a task, three rounds over, each deadline
    /// passing with no event: as the engine journaled it.
    fn three_quiet_rounds() -> Vec<JournalEntry> {
        journal(vec![
            timer_started("event_timeout_status_1"),   // 2
            timer_fired("event_timeout_status_1"),     // 3
            scheduled("applyStatus_0", "applyStatus"), // 4
            task_done(4),                              // 5
            timer_started("event_timeout_status_2"),   // 6
            timer_fired("event_timeout_status_2"),     // 7
            scheduled("applyStatus_1", "applyStatus"), // 8
            task_done(8),                              // 9
            timer_started("event_timeout_status_3"),   // 10
            timer_fired("event_timeout_status_3"),     // 11
        ])
    }

    /// The one violation `violations` holds.
    fn only(violations: &[DeterminismViolation]) -> &DeterminismViolation {
        assert_eq!(violations.len(), 1, "{violations:?}");
        assert_eq!(violations[0].kind, ViolationKind::NonDeterminism);
        assert_eq!(violations[0].severity, ViolationSeverity::Critical);
        &violations[0]
    }

    /// The divergence this check exists for: the loop was changed to give up
    /// after one quiet round. Replaying a run the old code recorded, the new
    /// code takes round one from the journal, then schedules the escalation
    /// task where the journal holds round two. Every command it issues is new,
    /// so nothing reuses a recorded id, and before this check the run carried
    /// on down the new path and completed.
    #[test]
    fn a_loop_cut_short_is_reported_where_the_journal_goes_on() {
        let result = activation(
            vec![task("escalate_1", "escalate")],
            &["event_timeout_status_1", "applyStatus_0", "escalate_1"],
        );
        let violations = Replayer::check_activation(&three_quiet_rounds(), &result);
        let violation = only(&violations);
        assert_eq!(violation.event_id, 6);
        assert_eq!(violation.step_id.as_deref(), Some("event_timeout_status_2"));
        assert_eq!(
            violation.expected.as_deref(),
            Some(r#"timer "event_timeout_status_2""#)
        );
        assert_eq!(
            violation.actual.as_deref(),
            Some(r#"task "escalate_1" of type "escalate""#)
        );
        assert_eq!(
            violation.to_string(),
            r#"Non-deterministic workflow: step 3 of the journal (entry 6) is timer "event_timeout_status_2", which the workflow code no longer reaches: replaying the journal, the code instead issued new work, task "escalate_1" of type "escalate". Recorded steps not reached: timer "event_timeout_status_2" (entry 6), task "applyStatus_1" of type "applyStatus" (entry 8), timer "event_timeout_status_3" (entry 10): expected timer "event_timeout_status_2", actual task "escalate_1" of type "escalate""#
        );
    }

    /// Steps read in two parts, as a held run's journal arrives, check an
    /// activation as the steps of the whole journal do.
    #[test]
    fn steps_read_in_parts_check_as_the_whole_journal() {
        let journal = three_quiet_rounds();
        let whole = JournalSteps::from_journal(&journal);
        for cut in 0..=journal.len() {
            let mut parts = JournalSteps::from_journal(&journal[..cut]);
            parts.extend(&journal[cut..]);
            for result in [
                activation(
                    vec![task("escalate_1", "escalate")],
                    &["event_timeout_status_1", "applyStatus_0", "escalate_1"],
                ),
                activation(vec![task("applyStatus_2", "applyStatus")], &[]),
            ] {
                let said = |steps: &JournalSteps| {
                    steps
                        .check_activation(&result)
                        .iter()
                        .map(ToString::to_string)
                        .collect::<Vec<_>>()
                };
                assert_eq!(said(&parts), said(&whole), "cut at {cut}");
            }
        }
    }

    /// A journal replayed from where an earlier read of it ended takes the
    /// new entries in sequence, and refuses a gap among them.
    #[test]
    fn a_journal_is_replayed_from_where_its_last_read_ended() {
        let journal = three_quiet_rounds();
        let from = 4;
        let result = Replayer::default()
            .replay_from(create_test_execution(), &journal, from)
            .unwrap();
        assert!(result.success, "{:?}", result.violations);
        assert!(result.violations.is_empty());

        let mut gapped = journal.clone();
        gapped.remove(from + 1);
        let result = Replayer::default()
            .replay_from(create_test_execution(), &gapped, from)
            .unwrap();
        assert!(!result.success);
    }

    /// The unchanged code replays the same journal through all three rounds
    /// and goes on to the fourth.
    #[test]
    fn the_loop_unchanged_replays_clean() {
        let result = activation(
            vec![task("applyStatus_2", "applyStatus")],
            &[
                "event_timeout_status_1",
                "applyStatus_0",
                "event_timeout_status_2",
                "applyStatus_1",
                "event_timeout_status_3",
                "applyStatus_2",
            ],
        );
        let violations = Replayer::check_activation(&three_quiet_rounds(), &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// A change that leaves the recorded part alone is compatible: the cap
    /// raised from three quiet rounds to five, replayed at round three.
    #[test]
    fn a_change_past_the_recorded_part_is_compatible() {
        let result = activation(
            vec![
                Command::WaitForEvent(WaitForEventCommand {
                    step_id: "event_status_3".into(),
                    event_name: "status".into(),
                    timeout_ms: Some(4000),
                }),
                timer("event_timeout_status_4"),
            ],
            &[
                "event_timeout_status_1",
                "applyStatus_0",
                "event_timeout_status_2",
                "applyStatus_1",
                "event_timeout_status_3",
                "applyStatus_2",
                "event_timeout_status_4",
            ],
        );
        let history = journal(vec![
            timer_started("event_timeout_status_1"),   // 2
            timer_fired("event_timeout_status_1"),     // 3
            scheduled("applyStatus_0", "applyStatus"), // 4
            task_done(4),                              // 5
            timer_started("event_timeout_status_2"),   // 6
            timer_fired("event_timeout_status_2"),     // 7
            scheduled("applyStatus_1", "applyStatus"), // 8
            task_done(8),                              // 9
            timer_started("event_timeout_status_3"),   // 10
            timer_fired("event_timeout_status_3"),     // 11
            scheduled("applyStatus_2", "applyStatus"), // 12
            task_done(12),                             // 13
        ]);
        let violations = Replayer::check_activation(&history, &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// A different task at the same position, under both ways of naming
    /// steps: an id that carries the task type is new, and leaves the
    /// recorded task behind; an id that is only a counter is reused for
    /// other work.
    #[test]
    fn a_different_task_at_the_same_position_is_reported() {
        let history = journal(vec![scheduled("charge_0", "charge"), task_done(2)]);
        let typed = Replayer::check_activation(
            &history,
            &activation(vec![task("refund_0", "refund")], &["refund_0"]),
        );
        let violation = only(&typed);
        assert_eq!(violation.event_id, 2);
        assert_eq!(
            violation.expected.as_deref(),
            Some(r#"task "charge_0" of type "charge""#)
        );
        assert_eq!(
            violation.actual.as_deref(),
            Some(r#"task "refund_0" of type "refund""#)
        );

        let history = journal(vec![scheduled("task_0", "charge")]);
        let counted = Replayer::check_activation(
            &history,
            &activation(vec![task("task_0", "refund")], &["task_0"]),
        );
        let violation = only(&counted);
        assert_eq!(
            violation.actual.as_deref(),
            Some(r#"task "task_0" of type "refund""#)
        );
    }

    /// A step added inside the recorded part: the new step is issued where
    /// the journal goes on with the next recorded one.
    #[test]
    fn an_extra_command_is_reported() {
        let history = journal(vec![
            scheduled("charge_0", "charge"),
            task_done(2),
            scheduled("ship_1", "ship"),
            task_done(4),
        ]);
        let violations = Replayer::check_activation(
            &history,
            &activation(vec![task("audit_1", "audit")], &["charge_0", "audit_1"]),
        );
        let violation = only(&violations);
        assert_eq!(violation.event_id, 4);
        assert_eq!(violation.step_id.as_deref(), Some("ship_1"));
        assert_eq!(
            violation.actual.as_deref(),
            Some(r#"task "audit_1" of type "audit""#)
        );
    }

    /// A step removed from the end: the code completes the workflow with a
    /// recorded step it never reached.
    #[test]
    fn completing_with_a_recorded_step_not_reached_is_reported() {
        let history = journal(vec![
            scheduled("charge_0", "charge"),
            task_done(2),
            scheduled("ship_1", "ship"),
            task_done(4),
        ]);
        let violations =
            Replayer::check_activation(&history, &activation(vec![complete()], &["charge_0"]));
        let violation = only(&violations);
        assert_eq!(violation.event_id, 4);
        assert_eq!(
            violation.expected.as_deref(),
            Some(r#"task "ship_1" of type "ship""#)
        );
        assert_eq!(
            violation.actual.as_deref(),
            Some("the code completed the workflow")
        );
    }

    /// Failing the workflow, by command or by an error out of the code,
    /// with a recorded step not reached, is reported the same way.
    #[test]
    fn failing_with_a_recorded_step_not_reached_is_reported() {
        let history = journal(vec![
            scheduled("charge_0", "charge"),
            task_done(2),
            timer_started("timer_1"),
        ]);
        let by_command =
            Replayer::check_activation(&history, &activation(vec![fail_workflow()], &["charge_0"]));
        assert_eq!(
            only(&by_command).actual.as_deref(),
            Some("the code failed the workflow")
        );

        let mut errored = ExecutionResult::failed(
            "test-run".into(),
            ExecutionError::workflow_error("no such field".into(), false),
        );
        errored.set_reached_steps(vec!["charge_0".into()]);
        let by_error = Replayer::check_activation(&history, &errored);
        let violation = only(&by_error);
        assert_eq!(violation.event_id, 4);
        assert_eq!(
            violation.actual.as_deref(),
            Some("the code failed the workflow (no such field)")
        );
    }

    /// A recorded child workflow the code no longer starts is a recorded
    /// step like any other.
    #[test]
    fn a_child_workflow_not_reached_is_reported() {
        let history = journal(vec![child_started("child_0", "invoice")]);
        let violations = Replayer::check_activation(
            &history,
            &activation(vec![task("notify_1", "notify")], &["notify_1"]),
        );
        assert_eq!(
            only(&violations).expected.as_deref(),
            Some(r#"child workflow "child_0" of type "invoice""#)
        );
    }

    /// Past five, the steps not reached are counted rather than listed.
    #[test]
    fn a_long_tail_of_steps_not_reached_is_summed_up() {
        let history = journal(
            (0..8)
                .map(|i| scheduled(&format!("a_{i}"), "a"))
                .collect::<Vec<_>>(),
        );
        let violations =
            Replayer::check_activation(&history, &activation(vec![task("b_0", "b")], &["b_0"]));
        let message = only(&violations).to_string();
        assert!(
            message.contains(r#"task "a_4" of type "a" (entry 6) and 3 more"#),
            "{message}"
        );
        assert!(!message.contains("a_5"), "{message}");
    }

    // ── What is not a recorded step the code must reach ──

    /// Events delivered and never waited for stay buffered: they are what
    /// the workflow was handed, not what it commanded. Here two `status`
    /// events arrive during round one; the code takes one, leaves the other
    /// for a wait it never makes, and goes on with new work.
    #[test]
    fn buffered_events_left_unread_are_not_held_against_the_code() {
        let history = journal(vec![
            timer_started("event_timeout_status_1"),   // 2
            event_received("status"),                  // 3
            event_received("status"),                  // 4
            event_received("other"),                   // 5
            scheduled("applyStatus_0", "applyStatus"), // 6
            task_done(6),                              // 7
        ]);
        let result = activation(
            vec![task("archive_1", "archive")],
            &["event_timeout_status_1", "applyStatus_0", "archive_1"],
        );
        let violations = Replayer::check_activation(&history, &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// A deadline timer that fired after its event had won is not read by
    /// the code, which took the event; it reached the timer all the same,
    /// and so reports it. So does a wait whose event was already buffered,
    /// whose timer was never started at all.
    #[test]
    fn a_fired_timer_the_code_did_not_wait_on_is_fine() {
        let history = journal(vec![
            timer_started("event_timeout_status_1"),   // 2
            event_received("status"),                  // 3
            scheduled("applyStatus_0", "applyStatus"), // 4
            timer_fired("event_timeout_status_1"),     // 5
            task_done(4),                              // 6
            event_received("status"),                  // 7
        ]);
        let result = activation(
            vec![task("applyStatus_1", "applyStatus")],
            &[
                "event_timeout_status_1",
                "applyStatus_0",
                "event_timeout_status_2",
                "applyStatus_1",
            ],
        );
        let violations = Replayer::check_activation(&history, &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// Tasks still running are issued again; their completions, and the
    /// results of closures, are what the workflow is handed.
    #[test]
    fn open_steps_issued_again_and_completions_are_fine() {
        let history = journal(vec![
            scheduled("charge_0", "charge"),   // 2
            scheduled("reserve_1", "reserve"), // 3
            task_done(2),                      // 4
            closure_done("lookup_2"),          // 5
            timer_started("timer_3"),          // 6
        ]);
        let result = activation(
            vec![
                task("reserve_1", "reserve"),
                timer("timer_3"),
                task("ship_4", "ship"),
            ],
            &["charge_0", "lookup_2", "ship_4"],
        );
        let violations = Replayer::check_activation(&history, &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// A workflow that completes having reached every recorded step is fine
    /// however many events arrived that it never read.
    #[test]
    fn completing_with_events_unread_is_fine() {
        let history = journal(vec![
            timer_started("event_timeout_status_1"),   // 2
            event_received("status"),                  // 3
            scheduled("applyStatus_0", "applyStatus"), // 4
            event_received("status"),                  // 5
            event_received("status"),                  // 6
            task_done(4),                              // 7
            event_received("status"),                  // 8
        ]);
        let result = activation(
            vec![complete()],
            &["event_timeout_status_1", "applyStatus_0"],
        );
        let violations = Replayer::check_activation(&history, &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// An activation that neither issues new work nor ends the workflow is
    /// let through: if the code went astray, the activation that acts on it
    /// is the one stopped.
    #[test]
    fn an_activation_that_only_waits_is_let_through() {
        let history = journal(vec![scheduled("charge_0", "charge"), task_done(2)]);
        let result = activation(
            vec![Command::WaitForEvent(WaitForEventCommand {
                step_id: "event_go_0".into(),
                event_name: "go".into(),
                timeout_ms: None,
            })],
            &[],
        );
        let violations = Replayer::check_activation(&history, &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// An SDK that does not report the steps it reached is held only to the
    /// step ids its commands reuse, as before: a race the code no longer
    /// waits on is simply not issued.
    #[test]
    fn without_reached_steps_only_the_commands_are_checked() {
        let history = journal(vec![
            scheduled("charge_0", "charge"),
            task_done(2),
            timer_started("timer_1"),
        ]);
        let result = ExecutionResult::success("test-run".into(), vec![complete()]);
        assert!(Replayer::check_activation(&history, &result).is_empty());

        let result = ExecutionResult::success("test-run".into(), vec![task("charge_0", "refund")]);
        assert_eq!(Replayer::check_activation(&history, &result).len(), 1);
    }

    /// An SDK may stop the code short when the workflow is asked to cancel.
    #[test]
    fn a_run_asked_to_cancel_is_not_held_to_its_recorded_steps() {
        let history = journal(vec![
            scheduled("charge_0", "charge"),
            task_done(2),
            timer_started("timer_1"),
            cancel_requested(),
        ]);
        let result = activation(vec![fail_workflow()], &["charge_0"]);
        let violations = Replayer::check_activation(&history, &result);
        assert!(violations.is_empty(), "{violations:?}");
    }

    /// `reached_steps` is optional on the wire, so a result from an SDK
    /// that predates it reads as one that does not report it.
    #[test]
    fn reached_steps_are_read_from_the_wire_when_present() {
        let without: ExecutionResult = serde_json::from_str(
            r#"{"run_id":"r","successful":true,"commands":[],"query_responses":[],
                "error":null,"restart_fresh":null}"#,
        )
        .unwrap();
        assert_eq!(without.reached_steps, None);
        let with: ExecutionResult = serde_json::from_str(
            r#"{"run_id":"r","successful":true,"commands":[],"query_responses":[],
                "error":null,"restart_fresh":null,"reached_steps":["a_0","timer_1"]}"#,
        )
        .unwrap();
        assert_eq!(
            with.reached_steps,
            Some(vec!["a_0".to_string(), "timer_1".to_string()])
        );
    }

    /// sdk-core#14, first case: a task inserted before a loop's first wait.
    /// Every id still matches a recorded one (timed waits number on their own,
    /// tasks on theirs), so only the order across kinds shows the change.
    #[test]
    fn a_step_inserted_before_a_loop_is_caught_by_its_order() {
        let journal = three_quiet_rounds();
        let steps = JournalSteps::from_journal(&journal);
        // The new code issues applyStatus first, then the loop: one round
        // ahead of what the journal recorded, every id a recorded one.
        let result = activation(
            vec![],
            &[
                "applyStatus_0",
                "event_timeout_status_1",
                "applyStatus_1",
                "event_timeout_status_2",
            ],
        );
        let violations = steps.check_activation(&result);
        assert!(
            !violations.is_empty(),
            "a step inserted before the loop replayed as if nothing changed"
        );
    }

    /// sdk-core#14, second case: a recorded timer's duration changed.
    #[test]
    fn a_timer_whose_duration_changed_is_caught() {
        let journal = journal(vec![Attributes::TimerStarted(
            TimerStartedEventAttributes {
                timer_id: "timer_0".into(),
                start_to_fire_timeout: Some(prost_types::Duration {
                    seconds: 15 * 60,
                    nanos: 0,
                }),
                ..Default::default()
            },
        )]);
        let steps = JournalSteps::from_journal(&journal);
        let result = activation(
            vec![Command::StartTimer(StartTimerCommand {
                sequence: 0,
                timer_id: "timer_0".into(),
                duration: Duration::from_secs(45 * 60),
            })],
            &["timer_0"],
        );
        let violations = steps.check_activation(&result);
        assert!(
            !violations.is_empty(),
            "a timer journaled for 15 minutes replayed as 45 without a violation"
        );
    }

    /// The engine records a timer in whole milliseconds, so a duration with a
    /// finer part replays as the same timer.
    #[test]
    fn a_timer_is_compared_at_the_precision_the_engine_records() {
        let journal = journal(vec![Attributes::TimerStarted(
            TimerStartedEventAttributes {
                timer_id: "timer_0".into(),
                start_to_fire_timeout: Some(prost_types::Duration {
                    seconds: 1,
                    nanos: 500_000_000,
                }),
                ..Default::default()
            },
        )]);
        let steps = JournalSteps::from_journal(&journal);
        let result = activation(
            vec![Command::StartTimer(StartTimerCommand {
                sequence: 0,
                timer_id: "timer_0".into(),
                duration: Duration::from_nanos(1_500_999_999),
            })],
            &["timer_0"],
        );
        assert!(steps.check_activation(&result).is_empty());
    }

    /// Every violation says what differed, from the comparison table.
    #[test]
    fn each_violation_names_what_differed() {
        let difference = |result: &ReplayResult| the_violation(result).difference;

        // Another task type at a recorded step.
        let history = journal(vec![scheduled("task_0", "Charge")]);
        assert_eq!(
            difference(&replayed(history, vec![task("task_0", "Refund")])),
            Some(Difference::TaskType)
        );

        // A timer where the journal has a task.
        let history = journal(vec![scheduled("step_0", "Charge")]);
        assert_eq!(
            difference(&replayed(history, vec![timer("timer_0")])),
            Some(Difference::Kind)
        );

        // Another step id at the same place.
        let history = journal(vec![scheduled("charge_0", "Charge")]);
        assert_eq!(
            difference(&replayed(history, vec![task("charge_1", "Charge")])),
            Some(Difference::StepId)
        );

        // A recorded step the code never issued.
        let history = journal(vec![scheduled("a", "A"), scheduled("b", "B")]);
        assert_eq!(
            difference(&replayed(history, vec![task("a", "A")])),
            Some(Difference::Unreached)
        );

        // A step where the journal records the workflow completing.
        let history = journal(vec![scheduled("a", "A"), workflow_completed()]);
        assert_eq!(
            difference(&replayed(history, vec![task("a", "A"), task("b", "B")])),
            Some(Difference::Ended)
        );
    }

    #[test]
    fn an_activation_names_order_and_duration_differences() {
        let reordered =
            JournalSteps::from_journal(&three_quiet_rounds()).check_activation(&activation(
                vec![],
                &["applyStatus_0", "event_timeout_status_1", "applyStatus_1"],
            ));
        assert_eq!(reordered[0].difference, Some(Difference::Order));

        let journal = journal(vec![Attributes::TimerStarted(
            TimerStartedEventAttributes {
                timer_id: "timer_0".into(),
                start_to_fire_timeout: Some(prost_types::Duration {
                    seconds: 900,
                    nanos: 0,
                }),
                ..Default::default()
            },
        )]);
        let longer = JournalSteps::from_journal(&journal).check_activation(&activation(
            vec![Command::StartTimer(StartTimerCommand {
                sequence: 0,
                timer_id: "timer_0".into(),
                duration: Duration::from_secs(2700),
            })],
            &["timer_0"],
        ));
        assert_eq!(longer[0].difference, Some(Difference::Duration));
        assert!(
            longer[0].description.contains("timer duration differs"),
            "{}",
            longer[0].description
        );
    }
}
