//! Renewing the engine's claim on each activation the worker is running.
//!
//! The engine hands a workflow activation to a worker as a claim with a term:
//! the run's task timeout, or the engine's claim timeout. Once the term runs
//! out, the engine takes the claim back and hands the activation to the next
//! poll, and the completion of the first one is discarded when it comes. An
//! activation that runs longer than its term — a workflow whose inline steps
//! take minutes, say — was handed out again while it still ran here, and the
//! new one ran beside it, did the same work, and met the same end: the run
//! never finished.
//!
//! So the workflow driver renews the claim of every activation it holds, from
//! when the poll brings it until its report is sent: about every third of the
//! term, and at least every [`MAX_RENEWAL_INTERVAL`], so one lost or late
//! renewal still leaves another inside the term. The renewals due about the
//! same time go to the engine in one call, `CheckpointWorkflowExecution`.
//! Each renewal moves on when the credit spent on the activation lapses
//! ([`Credits::renewed`]), since the engine's claim now lapses later.
//!
//! What the engine answers decides what happens next:
//!
//! - renewed: the next renewal is due an interval on;
//! - the claim is gone (`FAILED_PRECONDITION`, `NOT_FOUND`): the activation
//!   was handed to someone else, and its completion will not be applied. It
//!   is marked superseded: its credit is held until the language SDK answers,
//!   since the SDK is still running it, and the answer is then dropped rather
//!   than sent;
//! - the activation has run longer than the engine allows
//!   (`DEADLINE_EXCEEDED`), or the checkpoint was refused as malformed: no
//!   more renewals; the claim runs out with its term, as it did before
//!   renewals;
//! - anything else, the call failing among it: tried again with the next
//!   renewal.
//!
//! An engine from before renewals sends no claim term with the activation,
//! and the activation is not renewed at all: the worker behaves as it did.
//! One that has the term but not the call (`UNIMPLEMENTED`, a replica not yet
//! upgraded) has that activation's renewals stopped.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::future::BoxFuture;
use parking_lot::Mutex;
use tokio::sync::Notify;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tonic::Code;

use crate::transport::channel::ChannelManager;
use crate::worker::governor::Credits;
use crate::worker::poll::completion::Caller;

/// The longest wait between two renewals of an activation's claim, however
/// long its term.
pub(crate) const MAX_RENEWAL_INTERVAL: Duration = Duration::from_secs(30);

/// The shortest wait between two renewals, however short the term.
const MIN_RENEWAL_INTERVAL: Duration = Duration::from_millis(100);

/// The longest one renewal call may take.
const MAX_CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// The most checkpoints one call carries; the engine takes no more.
const MAX_CHECKPOINTS_PER_CALL: usize = 1000;

/// The longest a renewal waits for others due soon after it, to go in the
/// same call. Never more than a quarter of its own interval.
const MAX_LINGER: Duration = Duration::from_millis(200);

/// How often the claim of an activation with a term of `term` is renewed:
/// a third of the term, within [`MIN_RENEWAL_INTERVAL`] and
/// [`MAX_RENEWAL_INTERVAL`].
pub(crate) fn renewal_interval(term: Duration) -> Duration {
    (term / 3).clamp(MIN_RENEWAL_INTERVAL, MAX_RENEWAL_INTERVAL)
}

/// One activation's checkpoint, as sent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Checkpoint {
    pub(crate) workflow_id: String,
    pub(crate) run_id: String,
    pub(crate) stream_entry_id: String,
}

/// Sends a batch of checkpoints and answers each with the code it was
/// refused with (`Code::Ok` when renewed), in the batch's order; `Err` with
/// the code the whole call failed with.
pub(crate) trait SendCheckpoints: Send + Sync + 'static {
    fn send(
        &self,
        batch: Vec<Checkpoint>,
        timeout: Duration,
    ) -> BoxFuture<'static, std::result::Result<Vec<Code>, Code>>;
}

/// The renewals of the activations one workflow driver holds.
#[derive(Clone)]
pub(crate) struct ClaimRenewals {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for ClaimRenewals {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaimRenewals")
            .field("held", &self.inner.held.lock().len())
            .finish()
    }
}

struct Inner {
    sender: Arc<dyn SendCheckpoints>,
    credits: Arc<Credits>,
    /// The activations held, by activation token.
    held: Mutex<HashMap<Vec<u8>, Held>>,
    /// Woken when a renewal is planned — an activation added, or an answer
    /// that sets the next one — so the loop sleeps until the earliest.
    planned: Notify,
    /// Whether the loop that renews has been started: by the first activation
    /// held, since a driver may be built outside a runtime.
    started: std::sync::atomic::AtomicBool,
    /// Cancelled when the driver stops.
    stopped: CancellationToken,
}

#[derive(Debug)]
struct Held {
    checkpoint: Checkpoint,
    term: Duration,
    interval: Duration,
    /// When the next renewal is due; `None` while one is being sent, and
    /// once renewals have stopped.
    next: Option<Instant>,
    state: State,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    /// Renewed on its interval.
    Renewing,
    /// The driver has the language SDK's answer and is sending it: renewed
    /// until it is sent, and a claim found gone then is only the answer
    /// having been applied.
    Reporting,
    /// The engine gave the activation to someone else; its answer is dropped.
    Superseded,
    /// No longer renewed; the claim runs out with its term.
    Stopped,
}

impl ClaimRenewals {
    /// Renewals sent over `channel_manager` as `caller`, which move on the
    /// lapses of `credits`.
    pub(crate) fn new(
        caller: Arc<Caller>,
        channel_manager: Arc<ChannelManager>,
        credits: Arc<Credits>,
    ) -> Self {
        Self::with_sender(
            Arc::new(Engine {
                caller,
                channel_manager,
            }),
            credits,
        )
    }

    pub(crate) fn with_sender(sender: Arc<dyn SendCheckpoints>, credits: Arc<Credits>) -> Self {
        Self {
            inner: Arc::new(Inner {
                sender,
                credits,
                held: Mutex::new(HashMap::new()),
                planned: Notify::new(),
                started: std::sync::atomic::AtomicBool::new(false),
                stopped: CancellationToken::new(),
            }),
        }
    }

    /// Renew the claim of the activation `token` names, whose claim the
    /// engine gave a term of `term`, from now until it is
    /// [`forget`](Self::forget)ten. Not renewed without a `stream_entry_id`,
    /// which a checkpoint must carry.
    pub(crate) fn hold(&self, token: Vec<u8>, checkpoint: Checkpoint, term: Duration) {
        if checkpoint.stream_entry_id.is_empty() || self.inner.stopped.is_cancelled() {
            return;
        }
        let interval = renewal_interval(term);
        self.inner.held.lock().insert(
            token,
            Held {
                checkpoint,
                term,
                interval,
                next: Some(Instant::now() + interval),
                state: State::Renewing,
            },
        );
        if !self
            .inner
            .started
            .swap(true, std::sync::atomic::Ordering::SeqCst)
        {
            tokio::spawn(renew_loop(Arc::clone(&self.inner)));
        }
        self.inner.planned.notify_one();
    }

    /// The driver is sending the language SDK's answer to the activation
    /// `token` names. `true` when the engine has given the activation to
    /// someone else: the answer is then not to be sent, since the engine
    /// would not apply it. Renewals go on until [`forget`](Self::forget).
    pub(crate) fn reporting(&self, token: &[u8]) -> bool {
        match self.inner.held.lock().get_mut(token) {
            Some(held) if held.state == State::Superseded => true,
            Some(held) => {
                if held.state == State::Renewing {
                    held.state = State::Reporting;
                }
                false
            }
            None => false,
        }
    }

    /// Stop renewing the activation `token` names: its answer was sent or
    /// given up on, or it was handed back.
    pub(crate) fn forget(&self, token: &[u8]) {
        self.inner.held.lock().remove(token);
    }

    /// Stop every renewal: the driver is stopping.
    pub(crate) fn stop_all(&self) {
        self.inner.stopped.cancel();
        self.inner.held.lock().clear();
    }

    /// How many activations are renewed or waiting for their answer.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.inner.held.lock().len()
    }
}

/// Send each renewal as it falls due, with the others due within a short
/// wait of it, until the driver stops.
async fn renew_loop(inner: Arc<Inner>) {
    loop {
        let next = inner
            .held
            .lock()
            .values()
            .filter_map(|held| held.next)
            .min();
        let due = async {
            match next {
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            biased;
            _ = inner.stopped.cancelled() => return,
            _ = inner.planned.notified() => continue,
            _ = due => {}
        }

        // Every renewal due now, and those due within a short wait of the
        // first: one call for them all.
        let now = Instant::now();
        let mut batch: Vec<(Vec<u8>, Checkpoint, Duration)> = Vec::new();
        {
            let mut held = inner.held.lock();
            let linger = held
                .values()
                .filter(|h| h.next.is_some())
                .map(|h| (h.interval / 4).min(MAX_LINGER))
                .min()
                .unwrap_or(Duration::ZERO);
            for (token, h) in held.iter_mut() {
                if h.next.is_some_and(|at| at <= now + linger) {
                    h.next = None;
                    batch.push((token.clone(), h.checkpoint.clone(), h.interval));
                }
            }
        }
        for chunk in batch.chunks(MAX_CHECKPOINTS_PER_CALL) {
            tokio::spawn(renew(Arc::clone(&inner), chunk.to_vec(), now));
        }
    }
}

/// Send one call's renewals and act on each answer.
async fn renew(inner: Arc<Inner>, batch: Vec<(Vec<u8>, Checkpoint, Duration)>, sent_at: Instant) {
    let timeout = batch
        .iter()
        .map(|(_, _, interval)| *interval)
        .min()
        .unwrap_or(MAX_CALL_TIMEOUT)
        .min(MAX_CALL_TIMEOUT);
    let checkpoints = batch.iter().map(|(_, c, _)| c.clone()).collect();
    let answered = tokio::select! {
        biased;
        _ = inner.stopped.cancelled() => return,
        answered = inner.sender.send(checkpoints, timeout) => answered,
    };
    let codes: Vec<Code> = match answered {
        Ok(codes) if codes.len() == batch.len() => codes,
        Ok(codes) => {
            tracing::warn!(
                sent = batch.len(),
                answered = codes.len(),
                "The engine answered a different number of checkpoints than were sent"
            );
            vec![Code::Internal; batch.len()]
        }
        Err(code) => vec![code; batch.len()],
    };

    let mut held = inner.held.lock();
    // Whatever the answers, the next renewals are planned anew.
    inner.planned.notify_one();
    for ((token, checkpoint, _), code) in batch.iter().zip(codes) {
        // Answered, or handed back, meanwhile: nothing left to renew.
        let Some(h) = held.get_mut(token) else {
            continue;
        };
        match code {
            Code::Ok => {
                inner.credits.renewed(token, sent_at, h.term);
                if matches!(h.state, State::Renewing | State::Reporting) {
                    h.next = Some(sent_at + h.interval);
                }
            }
            Code::FailedPrecondition | Code::NotFound => {
                h.next = None;
                if h.state == State::Reporting {
                    // Its answer was applied before the renewal arrived.
                    h.state = State::Stopped;
                    continue;
                }
                tracing::warn!(
                    workflow_id = %checkpoint.workflow_id,
                    run_id = %checkpoint.run_id,
                    code = ?code,
                    "The engine no longer holds this activation's claim for this worker: it was \
                     handed out again, and its answer will be dropped when the workflow code \
                     returns"
                );
                h.state = State::Superseded;
                // Still running here, so it still takes room.
                inner.credits.hold_until_given_back(token);
            }
            Code::DeadlineExceeded => {
                tracing::warn!(
                    workflow_id = %checkpoint.workflow_id,
                    run_id = %checkpoint.run_id,
                    "The activation has run longer than the engine lets one run; its claim is \
                     no longer renewed and runs out with its term"
                );
                h.next = None;
                h.state = State::Stopped;
            }
            Code::Unimplemented => {
                tracing::info!(
                    workflow_id = %checkpoint.workflow_id,
                    run_id = %checkpoint.run_id,
                    "The engine does not renew activation claims; this activation's claim runs \
                     out with its term"
                );
                h.next = None;
                h.state = State::Stopped;
            }
            Code::InvalidArgument | Code::PermissionDenied | Code::Unauthenticated => {
                tracing::warn!(
                    workflow_id = %checkpoint.workflow_id,
                    run_id = %checkpoint.run_id,
                    code = ?code,
                    "The engine refused this activation's checkpoint; its claim is no longer \
                     renewed"
                );
                h.next = None;
                h.state = State::Stopped;
            }
            // Sent again with the next renewal, still inside the term.
            _ => {
                if matches!(h.state, State::Renewing | State::Reporting) {
                    h.next = Some(sent_at + h.interval);
                }
            }
        }
    }
}

/// Sends checkpoints to the engine.
struct Engine {
    caller: Arc<Caller>,
    channel_manager: Arc<ChannelManager>,
}

impl SendCheckpoints for Engine {
    fn send(
        &self,
        batch: Vec<Checkpoint>,
        timeout: Duration,
    ) -> BoxFuture<'static, std::result::Result<Vec<Code>, Code>> {
        let caller = Arc::clone(&self.caller);
        let channel_manager = Arc::clone(&self.channel_manager);
        Box::pin(async move {
            crate::wire::checkpoint::send(
                &caller,
                crate::worker::lifecycle::worker_instance_id(),
                &channel_manager,
                batch,
                timeout,
            )
            .await
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;

    /// An engine that records every call, with when it was made, and answers
    /// each checkpoint with the code `answer` gives it.
    struct Fake {
        calls: Mutex<Vec<(Instant, Vec<Checkpoint>)>>,
        /// Answers for the next calls, in order; once used up, every
        /// checkpoint is renewed.
        script: Mutex<VecDeque<std::result::Result<Code, Code>>>,
    }

    impl Fake {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                calls: Mutex::new(Vec::new()),
                script: Mutex::new(VecDeque::new()),
            })
        }

        /// The next calls: `Ok(code)` answers every checkpoint with `code`,
        /// `Err(code)` fails the call.
        fn then(&self, answer: std::result::Result<Code, Code>) {
            self.script.lock().push_back(answer);
        }

        fn calls(&self) -> Vec<(Instant, Vec<Checkpoint>)> {
            self.calls.lock().clone()
        }
    }

    impl SendCheckpoints for Fake {
        fn send(
            &self,
            batch: Vec<Checkpoint>,
            _timeout: Duration,
        ) -> BoxFuture<'static, std::result::Result<Vec<Code>, Code>> {
            let n = batch.len();
            self.calls.lock().push((Instant::now(), batch));
            let answer = self.script.lock().pop_front().unwrap_or(Ok(Code::Ok));
            Box::pin(async move { answer.map(|code| vec![code; n]) })
        }
    }

    fn checkpoint(run: &str) -> Checkpoint {
        Checkpoint {
            workflow_id: format!("wf-{run}"),
            run_id: run.to_string(),
            stream_entry_id: format!("act1.{run}"),
        }
    }

    /// One credit, spent on activation `token` with a lapse of `term`, as
    /// the poller spends it.
    async fn spent(credits: &Credits, token: &[u8], term: Duration) {
        let credit = credits.acquire().await;
        credits.spend(credit, token.to_vec(), Some(term));
    }

    const SOON: Duration = Duration::from_millis(50);

    #[test]
    fn an_activation_is_renewed_at_a_third_of_its_term_within_bounds() {
        assert_eq!(
            renewal_interval(Duration::from_secs(5)),
            Duration::from_secs(5) / 3
        );
        assert_eq!(
            renewal_interval(Duration::from_secs(300)),
            MAX_RENEWAL_INTERVAL
        );
        assert_eq!(
            renewal_interval(Duration::from_millis(30)),
            MIN_RENEWAL_INTERVAL
        );
    }

    #[tokio::test(start_paused = true)]
    async fn renewals_go_out_every_third_of_the_term_in_one_call() {
        let fake = Fake::new();
        let credits = Arc::new(Credits::new(4));
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::clone(&credits));
        let start = Instant::now();
        spent(&credits, b"a", Duration::from_secs(30)).await;
        spent(&credits, b"b", Duration::from_secs(30)).await;
        renewals.hold(b"a".to_vec(), checkpoint("a"), Duration::from_secs(30));
        renewals.hold(b"b".to_vec(), checkpoint("b"), Duration::from_secs(30));

        tokio::time::sleep(Duration::from_secs(9)).await;
        assert!(fake.calls().is_empty(), "nothing is due before 10s");
        tokio::time::sleep(Duration::from_secs(22)).await;
        let calls = fake.calls();
        assert_eq!(calls.len(), 3, "renewed at 10s, 20s and 30s: {calls:?}");
        for (i, (at, batch)) in calls.iter().enumerate() {
            assert_eq!(batch.len(), 2, "both activations in one call");
            let expected = Duration::from_secs(10 * (i as u64 + 1));
            let off = at.duration_since(start).abs_diff(expected);
            assert!(
                off <= MAX_LINGER,
                "call {i} at {:?}",
                at.duration_since(start)
            );
        }

        // A long term is renewed at the most every thirty seconds.
        let fake = Fake::new();
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::new(Credits::new(1)));
        renewals.hold(
            b"long".to_vec(),
            checkpoint("long"),
            Duration::from_secs(3600),
        );
        tokio::time::sleep(Duration::from_secs(61)).await;
        assert_eq!(fake.calls().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn each_renewal_moves_the_credits_lapse_on() {
        let term = Duration::from_secs(3);
        let fake = Fake::new();
        let credits = Arc::new(Credits::new(1));
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::clone(&credits));
        spent(&credits, b"a", term).await;
        renewals.hold(b"a".to_vec(), checkpoint("a"), term);

        // Renewed all along: the credit is held well past the first term.
        assert!(
            tokio::time::timeout(Duration::from_secs(20), credits.acquire())
                .await
                .is_err(),
            "a renewed activation's credit lapsed"
        );
        assert!(fake.calls().len() >= 19);

        // Answered: the renewals stop and the credit goes back with the report.
        assert!(!renewals.reporting(b"a"));
        renewals.forget(b"a");
        drop(credits.give_back(b"a"));
        let calls = fake.calls().len();
        tokio::time::sleep(Duration::from_secs(10)).await;
        assert_eq!(fake.calls().len(), calls, "nothing renewed once forgotten");
        assert_eq!(credits.available(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn renewals_that_fail_let_the_credit_lapse_with_the_term() {
        let term = Duration::from_secs(3);
        let fake = Fake::new();
        for _ in 0..10 {
            fake.then(Err(Code::Unavailable));
        }
        let credits = Arc::new(Credits::new(1));
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::clone(&credits));
        spent(&credits, b"a", term).await;
        renewals.hold(b"a".to_vec(), checkpoint("a"), term);
        tokio::time::timeout(term + SOON, credits.acquire())
            .await
            .expect("the claim lapsed with its term, and the credit with it");
        assert!(
            fake.calls().len() >= 2,
            "tried again on the interval: {:?}",
            fake.calls().len()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_superseded_activation_holds_its_credit_and_its_answer_is_dropped() {
        let term = Duration::from_secs(3);
        let fake = Fake::new();
        fake.then(Ok(Code::FailedPrecondition));
        let credits = Arc::new(Credits::new(1));
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::clone(&credits));
        spent(&credits, b"a", term).await;
        renewals.hold(b"a".to_vec(), checkpoint("a"), term);

        // The first renewal finds the claim gone; nothing is renewed after.
        tokio::time::sleep(Duration::from_secs(1) + SOON).await;
        assert_eq!(fake.calls().len(), 1);
        // The SDK is still running it, so its credit is not given back when
        // the term runs out.
        assert!(
            tokio::time::timeout(Duration::from_secs(60), credits.acquire())
                .await
                .is_err(),
            "a superseded activation's credit went back while it still ran"
        );
        assert_eq!(
            fake.calls().len(),
            1,
            "a superseded activation is not renewed"
        );

        // The SDK answers: the answer is dropped, and the credit goes back.
        assert!(renewals.reporting(b"a"), "its answer is not to be sent");
        renewals.forget(b"a");
        drop(credits.give_back(b"a"));
        assert_eq!(credits.available(), 1);
        assert_eq!(renewals.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn a_claim_found_gone_while_its_answer_is_sent_drops_nothing() {
        let term = Duration::from_secs(3);
        let fake = Fake::new();
        fake.then(Ok(Code::FailedPrecondition));
        let credits = Arc::new(Credits::new(1));
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::clone(&credits));
        renewals.hold(b"a".to_vec(), checkpoint("a"), term);
        // Answered before the first renewal; the renewal then finds the
        // answer applied.
        assert!(!renewals.reporting(b"a"));
        tokio::time::sleep(Duration::from_secs(2)).await;
        assert_eq!(fake.calls().len(), 1);
        assert!(
            !renewals.reporting(b"a"),
            "the answer was sent, not dropped"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn an_engine_without_renewals_stops_them_for_the_activation() {
        let term = Duration::from_secs(3);
        let fake = Fake::new();
        fake.then(Err(Code::Unimplemented));
        let credits = Arc::new(Credits::new(1));
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::clone(&credits));
        spent(&credits, b"a", term).await;
        renewals.hold(b"a".to_vec(), checkpoint("a"), term);
        // Its credit lapses with the term, as it did before renewals.
        tokio::time::timeout(term + SOON, credits.acquire())
            .await
            .expect("the credit lapsed with the term");
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(fake.calls().len(), 1, "one try, then no more renewals");
        assert!(!renewals.reporting(b"a"), "its answer is still sent");
    }

    #[tokio::test(start_paused = true)]
    async fn an_activation_past_the_engines_cap_is_not_renewed_again() {
        let fake = Fake::new();
        fake.then(Ok(Code::DeadlineExceeded));
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::new(Credits::new(1)));
        renewals.hold(b"a".to_vec(), checkpoint("a"), Duration::from_secs(3));
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert_eq!(fake.calls().len(), 1);
        assert!(!renewals.reporting(b"a"), "its answer is still sent");
    }

    #[tokio::test(start_paused = true)]
    async fn an_activation_without_a_token_is_not_renewed() {
        let fake = Fake::new();
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::new(Credits::new(1)));
        renewals.hold(
            b"a".to_vec(),
            Checkpoint {
                stream_entry_id: String::new(),
                ..checkpoint("a")
            },
            Duration::from_secs(3),
        );
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(fake.calls().is_empty());
        assert_eq!(renewals.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn nothing_is_renewed_once_the_driver_stops() {
        let fake = Fake::new();
        let renewals = ClaimRenewals::with_sender(fake.clone(), Arc::new(Credits::new(1)));
        renewals.hold(b"a".to_vec(), checkpoint("a"), Duration::from_secs(3));
        renewals.stop_all();
        tokio::time::sleep(Duration::from_secs(30)).await;
        assert!(fake.calls().is_empty());
    }
}
