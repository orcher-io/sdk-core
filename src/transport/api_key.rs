//! Where the API key every call carries comes from, and how it is renewed.
//!
//! A connection takes its key from one [`Credentials`] source: a fixed key,
//! a file that is read again when it changes, or a function in the SDK. Every
//! call asks the source for the current token when it is sent (see
//! [`super::authorized`]), so a token renewed while a worker runs is used by
//! the next call, and no call is held back because a token looks expired: a
//! fast local clock can make a good token look expired, so the engine judges.
//!
//! A file or function is renewed in the background before its token expires:
//! after 80% of the life the token had left when it was received, spread by a
//! tenth either way so workers do not all renew at once. A refused call
//! renews at once, shared by every call refused at the same time and at most
//! once per [`REFUSED_RENEWAL_GAP`]. A failed renewal keeps the old token.

use std::fmt;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime};

// Tokio's clock, so a test with time paused sees renewals as they happen.
use tokio::time::Instant;

use tonic::codegen::http::HeaderValue;

use crate::error::{Error, Result};
use crate::log_text::one_line;

/// How long a function may take to hand over a token before the renewal
/// counts as failed. The same in every SDK.
pub const API_KEY_PROVIDER_TIMEOUT: Duration = Duration::from_secs(10);

/// The largest token file, and the largest token a function may return.
pub const MAX_API_KEY_BYTES: usize = 16 * 1024;

/// The least time between two renewals asked for by refused calls.
pub(crate) const REFUSED_RENEWAL_GAP: Duration = Duration::from_secs(5);

/// How often a token file is checked for a new token, at the least.
pub(crate) const FILE_CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// The least wait between two renewals in the background, whatever the
/// token says: one that looks nearly expired (a fast local clock, a short
/// life) must not make core ask without pause.
const LEAST_SCHEDULED_WAIT: Duration = Duration::from_secs(5);

/// How a function's panic is reported.
const PANICKED: &str = "the API key provider panicked";

/// A failed renewal is tried again after this, doubling up to
/// [`LAST_RETRY`].
const FIRST_RETRY: Duration = Duration::from_secs(1);
const LAST_RETRY: Duration = Duration::from_secs(60);

/// An expiry further ahead than this is taken as unknown.
const LONGEST_LIFE: Duration = Duration::from_secs(366 * 24 * 60 * 60);

/// A token from a function, and when it expires if the function knows.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ApiKeyToken {
    /// Sent as `authorization: Bearer <token>`.
    pub token: String,
    /// When the token stops being good. With none, core reads the `exp`
    /// claim of a JWT; a token with no known expiry is renewed only when the
    /// engine refuses it.
    pub expires_at: Option<SystemTime>,
}

impl ApiKeyToken {
    /// `token`, with no known expiry.
    pub fn new(token: impl Into<String>) -> Self {
        Self {
            token: token.into(),
            expires_at: None,
        }
    }

    /// Expires at `expires_at`.
    pub fn expiring_at(mut self, expires_at: SystemTime) -> Self {
        self.expires_at = Some(expires_at);
        self
    }
}

impl fmt::Debug for ApiKeyToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiKeyToken")
            .field("token", &super::credentials::Redacted)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// What a function handed to [`Credentials::provider`] returns: the token, or
/// why there is none. The text is logged with any token in it redacted.
pub type ApiKeyFuture =
    Pin<Box<dyn Future<Output = std::result::Result<ApiKeyToken, String>> + Send + 'static>>;

type Provider = dyn Fn() -> ApiKeyFuture + Send + Sync;

/// Where a connection's API key comes from.
///
/// Cheap to clone: clones share one token, so a connection and a worker
/// given the same credentials renew it once between them.
#[derive(Clone)]
pub struct Credentials {
    inner: Arc<Inner>,
    /// Dropped with the last clone a caller holds, which ends the renewal
    /// in the background, cancelling a function's call under way. The
    /// background's own handle has none.
    alive: Option<Arc<tokio::sync::watch::Sender<()>>>,
}

// The shared state is changed only under its lock, in steps that cannot
// panic, and a function is called outside it, so a panic cannot leave a
// token half-taken. Saying so keeps the configuration types that hold
// credentials unwind-safe, as they were with a fixed key.
impl std::panic::UnwindSafe for Credentials {}
impl std::panic::RefUnwindSafe for Credentials {}

enum Source {
    Key,
    File(PathBuf),
    Provider(Arc<Provider>),
}

/// A renewal under way, which every caller that needs its outcome waits on.
/// It runs in a task of its own, so a caller that gives up (a call's
/// deadline) does not cut it short: a function that rotates a one-time
/// refresh token always finishes its turn.
type Renewal = futures::future::Shared<futures::future::BoxFuture<'static, ()>>;

struct Inner {
    source: Source,
    state: parking_lot::Mutex<State>,
    /// The last renewal started, and its task: under way only while the
    /// task has not finished, so one whose runtime ended, even before the
    /// task first ran, is never waited on.
    renewal: parking_lot::Mutex<Option<(Renewal, tokio::task::AbortHandle)>>,
    /// Wakes the background when a renewal ended, so it times the next one
    /// from what that renewal brought.
    renewed: tokio::sync::Notify,
    /// Ends with the last clone a caller holds: stops the background and
    /// any renewal under way. A receiver keeps no sender alive.
    stop: tokio::sync::watch::Receiver<()>,
    /// Whether the background renewal runs.
    background: AtomicBool,
}

/// Ends a renewal's turn: wakes the background to time the next one.
struct RenewalEnded(Arc<Inner>);

impl Drop for RenewalEnded {
    fn drop(&mut self) {
        self.0.renewed.notify_one();
    }
}

/// Marks the background as stopped when its task ends or is dropped.
struct BackgroundRunning(Arc<Inner>);

impl Drop for BackgroundRunning {
    fn drop(&mut self) {
        self.0.background.store(false, AtomicOrdering::SeqCst);
    }
}

#[derive(Default)]
struct State {
    current: Option<Token>,
    /// The token before the current one, kept only to redact it from a
    /// function's error text.
    previous: Option<Arc<str>>,
    /// Counts the tokens taken: a call refused with an older one may be sent
    /// again with the current one.
    generation: u64,
    /// When the last renewal ended, successful or not.
    renewed_at: Option<Instant>,
    /// When the last renewal a refused call waited for ended.
    refusal_answered_at: Option<Instant>,
    /// Renewals failed in a row.
    failures: u32,
    /// Why the last renewal failed, while it keeps failing.
    failing: Option<String>,
}

struct Token {
    secret: Arc<str>,
    header: HeaderValue,
    /// How long the token had left when it was received.
    life: Option<Duration>,
    received: Instant,
}

impl Credentials {
    /// A fixed key, sent as it is for as long as the connection lasts.
    pub fn key(key: impl Into<String>) -> Self {
        let key = key.into();
        let credentials = Self::from_source(Source::Key);
        // Taken now, so a fixed key needs no renewal to be sent; one that
        // cannot be sent is refused when the connection starts.
        match take(ApiKeyToken::new(key), "key") {
            Ok(token) => {
                credentials.store(token);
            }
            Err(why) => credentials.inner.state.lock().failing = Some(why),
        }
        credentials
    }

    /// The token in the file at `path`, read at start and again whenever it
    /// changes (checked at least every ten seconds), before the token
    /// expires, and at once when the engine refuses it. The file is opened
    /// by path each time, as Kubernetes swaps the link to a new file, and
    /// holds one line of at most 16 KB; whitespace around it is trimmed.
    pub fn file(path: impl Into<PathBuf>) -> Self {
        Self::from_source(Source::File(path.into()))
    }

    /// The token `provider` hands over. It is asked before the token
    /// expires, when the engine refuses it, and never twice at once; each
    /// call gets [`API_KEY_PROVIDER_TIMEOUT`] and is dropped, so cancelled,
    /// past it.
    pub fn provider<F, Fut>(provider: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<ApiKeyToken, String>> + Send + 'static,
    {
        Self::from_source(Source::Provider(Arc::new(move || {
            Box::pin(provider()) as ApiKeyFuture
        })))
    }

    fn from_source(source: Source) -> Self {
        let (alive, stop) = tokio::sync::watch::channel(());
        Self {
            inner: Arc::new(Inner {
                source,
                state: parking_lot::Mutex::new(State::default()),
                renewal: parking_lot::Mutex::new(None),
                renewed: tokio::sync::Notify::new(),
                stop,
                background: AtomicBool::new(false),
            }),
            alive: Some(Arc::new(alive)),
        }
    }

    /// Whether the token can change while the connection lasts.
    pub(crate) fn renews(&self) -> bool {
        !matches!(self.inner.source, Source::Key)
    }

    /// What kind of source this is, for messages.
    fn kind(&self) -> &'static str {
        match self.inner.source {
            Source::Key => "key",
            Source::File(_) => "file",
            Source::Provider(_) => "provider",
        }
    }

    /// Checks the source before the connection is used: a fixed key must fit
    /// in a header, and a token file must be there and hold a token. A
    /// function is first asked on the first call.
    ///
    /// # Errors
    ///
    /// [`Error::Configuration`] naming what is wrong, and for a file its
    /// path; never the token.
    pub(crate) fn prepare(&self) -> Result<()> {
        {
            let state = self.inner.state.lock();
            if state.current.is_some() {
                return Ok(());
            }
            if let (Source::Key, Some(why)) = (&self.inner.source, &state.failing) {
                return Err(Error::Configuration(why.clone()));
            }
        }
        let token = match &self.inner.source {
            Source::Key => return Ok(()),
            Source::File(path) => read_token_file(path).map_err(Error::Configuration)?,
            Source::Provider(_) => return Ok(()),
        };
        let token = take(token, self.kind()).map_err(Error::Configuration)?;
        self.store(token);
        Ok(())
    }

    /// The `authorization` header to send now, and the generation of its
    /// token. Waits for the first token of a function.
    ///
    /// # Errors
    ///
    /// UNAVAILABLE, naming why, when there is no token yet: the file could
    /// not be read or the function failed. A call is never sent without
    /// credentials because the source failed.
    pub(crate) async fn header(&self) -> std::result::Result<(HeaderValue, u64), tonic::Status> {
        self.start_background();
        if let Some(found) = self.current() {
            return Ok(found);
        }
        // No token yet. While renewals fail, a call does not ask more often
        // than the background would.
        let throttled = {
            let state = self.inner.state.lock();
            state.failing.is_some()
                && state
                    .renewed_at
                    .is_some_and(|at| at.elapsed() < retry_wait(state.failures))
        };
        if !throttled {
            self.renewal().await;
        }
        self.current().ok_or_else(|| {
            let why = self
                .inner
                .state
                .lock()
                .failing
                .clone()
                .unwrap_or_else(|| "no token yet".to_string());
            tonic::Status::unavailable(format!("No API key to send: {why}"))
        })
    }

    /// The header that would be sent now, for tests.
    #[cfg(test)]
    pub(crate) fn sent_now(&self) -> Option<String> {
        self.current()
            .map(|(header, _)| header.to_str().unwrap_or_default().to_string())
    }

    fn current(&self) -> Option<(HeaderValue, u64)> {
        let state = self.inner.state.lock();
        state
            .current
            .as_ref()
            .map(|token| (token.header.clone(), state.generation))
    }

    /// A call sent with the token of `generation` was refused as
    /// unauthenticated: renew, unless a renewal since has already replaced
    /// that token, or one a refused call waited for ended less than
    /// [`REFUSED_RENEWAL_GAP`] ago. Every
    /// call refused while a renewal is under way takes its outcome, so calls
    /// refused at once share one renewal.
    ///
    /// Returns whether there is now a different token, so the call may be
    /// sent again with it.
    pub(crate) async fn refused(&self, generation: u64) -> bool {
        if !self.renews() {
            return false;
        }
        let under_way = self.under_way();
        let waited = if let Some(renewal) = under_way {
            renewal.await;
            true
        } else {
            let recent = {
                let state = self.inner.state.lock();
                if state.generation != generation {
                    return true;
                }
                state
                    .refusal_answered_at
                    .is_some_and(|at| at.elapsed() < REFUSED_RENEWAL_GAP)
            };
            if !recent {
                self.renewal().await;
            }
            !recent
        };
        let mut state = self.inner.state.lock();
        // Only a renewal a refused call waited for moves the gap: refusals
        // turned away by it must not hold off the next one for good.
        if waited {
            state.refusal_answered_at = Some(Instant::now());
        }
        state.generation != generation
    }

    /// The renewal under way, if one is.
    fn under_way(&self) -> Option<Renewal> {
        let slot = self.inner.renewal.lock();
        slot.as_ref()
            .filter(|(_, task)| !task.is_finished())
            .map(|(renewal, _)| renewal.clone())
    }

    /// The renewal under way, or a new one started now.
    fn renewal(&self) -> Renewal {
        use futures::FutureExt;
        let mut slot = self.inner.renewal.lock();
        if let Some((renewal, task)) = slot.as_ref() {
            if !task.is_finished() {
                return renewal.clone();
            }
        }
        let renewing = Credentials {
            inner: Arc::clone(&self.inner),
            alive: None,
        };
        let mut stop = self.inner.stop.clone();
        let task = tokio::spawn(async move {
            // Wakes the background however the task ends: done, cancelled,
            // or dropped with the runtime it ran on.
            let _ended = RenewalEnded(Arc::clone(&renewing.inner));
            tokio::select! {
                _ = renewing.fetch_and_store() => {}
                // The last clone was dropped: a function still running is
                // cancelled and holds nothing up.
                _ = stop.changed() => {}
            }
        });
        let abort = task.abort_handle();
        let renewal = async move {
            let _ = task.await;
        }
        .boxed()
        .shared();
        *slot = Some((renewal.clone(), abort));
        renewal
    }

    async fn fetch_and_store(&self) {
        let fetched = match &self.inner.source {
            Source::Key => return,
            Source::File(path) => {
                let path = path.clone();
                tokio::task::spawn_blocking(move || read_token_file(&path))
                    .await
                    .unwrap_or_else(|e| Err(format!("the file could not be read: {e}")))
            }
            Source::Provider(provider) => {
                use futures::FutureExt;
                use std::panic::AssertUnwindSafe;
                // A function that panics is a failed renewal, not the end of
                // renewing: the next is tried as after any failure.
                let call = std::panic::catch_unwind(AssertUnwindSafe(|| provider()));
                let answered = match call {
                    Ok(future) => {
                        tokio::time::timeout(
                            API_KEY_PROVIDER_TIMEOUT,
                            AssertUnwindSafe(future).catch_unwind(),
                        )
                        .await
                    }
                    Err(_) => Ok(Err(Box::new(()) as Box<dyn std::any::Any + Send>)),
                };
                let answered = match answered {
                    Ok(Ok(answer)) => Ok(answer),
                    Ok(Err(_)) => Ok(Err(PANICKED.to_string())),
                    Err(elapsed) => Err(elapsed),
                };
                match answered {
                    Ok(Ok(token)) => Ok(token),
                    Ok(Err(why)) => Err(format!(
                        "the API key provider failed: {}",
                        self.redact(&why)
                    )),
                    Err(_) => Err(format!(
                        "the API key provider did not answer within {}s",
                        API_KEY_PROVIDER_TIMEOUT.as_secs()
                    )),
                }
            }
        };
        match fetched.and_then(|token| take(token, self.kind())) {
            Ok(token) => {
                let recovered = self.store(token);
                if recovered {
                    tracing::info!(
                        source = self.kind(),
                        "The API key was renewed again after failed renewals"
                    );
                }
            }
            Err(why) => self.failed(why),
        }
    }

    /// Takes `token` as the current one. Returns whether renewals had been
    /// failing.
    fn store(&self, token: Token) -> bool {
        let mut state = self.inner.state.lock();
        state.renewed_at = Some(Instant::now());
        state.failures = 0;
        let recovered = state.failing.take().is_some();
        let same = state
            .current
            .as_ref()
            .is_some_and(|held| held.secret == token.secret);
        if same {
            // Keep the generation, so no refused call is sent again with the
            // token it was refused with; take the new expiry.
            if let Some(held) = state.current.as_mut() {
                held.life = token.life;
                held.received = token.received;
            }
            return recovered;
        }
        state.previous = state.current.take().map(|held| held.secret);
        state.current = Some(token);
        state.generation += 1;
        recovered
    }

    fn failed(&self, why: String) {
        let mut state = self.inner.state.lock();
        state.renewed_at = Some(Instant::now());
        state.failures = state.failures.saturating_add(1);
        if state.failing.as_deref() != Some(why.as_str()) {
            tracing::warn!(
                source = self.kind(),
                keeps_old_token = state.current.is_some(),
                "The API key could not be renewed: {}",
                one_line(&why)
            );
        }
        state.failing = Some(why);
    }

    /// `text` with the current and previous tokens replaced, escaped as log
    /// lines are and cut short.
    fn redact(&self, text: &str) -> String {
        let mut text = text.to_string();
        let state = self.inner.state.lock();
        let held = [
            state.current.as_ref().map(|token| token.secret.clone()),
            state.previous.clone(),
        ];
        drop(state);
        for secret in held.into_iter().flatten() {
            if !secret.is_empty() {
                text = text.replace(&*secret, "<redacted>");
            }
        }
        one_line(&text).into_owned()
    }

    /// Starts renewing in the background, for a source that renews, unless
    /// it runs already: started again on another runtime once the one it
    /// ran on is gone.
    /// Outside a Tokio runtime nothing starts: renewal then happens only
    /// when a call is refused.
    fn start_background(&self) {
        if !self.renews() {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let Some(alive) = &self.alive else {
            return;
        };
        if self
            .inner
            .background
            .compare_exchange(false, true, AtomicOrdering::SeqCst, AtomicOrdering::SeqCst)
            .is_ok()
        {
            let weak = Arc::downgrade(&self.inner);
            let running = BackgroundRunning(Arc::clone(&self.inner));
            let stop = alive.subscribe();
            runtime.spawn(async move {
                let _running = running;
                renew_in_background(weak, stop).await;
            });
        }
    }

    /// How long until the next renewal in the background, from the state.
    fn next_wait(&self) -> Option<Duration> {
        let state = self.inner.state.lock();
        let file = matches!(self.inner.source, Source::File(_));
        if state.failing.is_some() {
            let waited = state.renewed_at.map_or(Duration::ZERO, |at| at.elapsed());
            return Some(retry_wait(state.failures).saturating_sub(waited));
        }
        let by_expiry = state.current.as_ref().and_then(|token| {
            let life = token.life?;
            let at = spread(life.mul_f64(0.8));
            Some(at.saturating_sub(token.received.elapsed()))
        });
        let wait = match (by_expiry, file) {
            (Some(wait), true) => Some(wait.min(FILE_CHECK_INTERVAL)),
            (None, true) => Some(FILE_CHECK_INTERVAL),
            (wait, false) => wait,
        };
        let since = state
            .renewed_at
            .map_or(LEAST_SCHEDULED_WAIT, |at| at.elapsed());
        wait.map(|wait| wait.max(LEAST_SCHEDULED_WAIT.saturating_sub(since)))
    }
}

async fn renew_in_background(inner: Weak<Inner>, mut stop: tokio::sync::watch::Receiver<()>) {
    loop {
        let Some(credentials) = inner
            .upgrade()
            .map(|inner| Credentials { inner, alive: None })
        else {
            return;
        };
        // Held while waiting: the background ends when the last caller's
        // clone is dropped (`stop`), whoever holds the state.
        let wait = credentials.next_wait();
        let renewed = credentials.inner.renewed.notified();
        let sleep = async {
            match wait {
                Some(wait) => tokio::time::sleep(wait).await,
                // No known expiry: renewed only when a call is refused.
                None => std::future::pending().await,
            }
        };
        tokio::select! {
            _ = sleep => {}
            // A renewal a call asked for ended: time the next from it.
            _ = renewed => continue,
            // The last clone was dropped.
            _ = stop.changed() => return,
        }
        let Some(renewal) = inner
            .upgrade()
            .map(|inner| Credentials { inner, alive: None }.renewal())
        else {
            return;
        };
        tokio::select! {
            _ = renewal => {}
            _ = stop.changed() => return,
        }
    }
}

/// The wait after `failures` failed renewals in a row: 1 s, doubling to
/// 60 s.
fn retry_wait(failures: u32) -> Duration {
    let doublings = failures.saturating_sub(1).min(6);
    FIRST_RETRY.saturating_mul(1 << doublings).min(LAST_RETRY)
}

/// `wait`, moved at random by up to a tenth either way.
fn spread(wait: Duration) -> Duration {
    use rand::Rng;
    wait.mul_f64(rand::thread_rng().gen_range(0.9..=1.1))
}

/// Reads the token in the file at `path`.
fn read_token_file(path: &Path) -> std::result::Result<ApiKeyToken, String> {
    let shown = crate::log_text::LogText(path.display());
    let file = std::fs::File::open(path)
        .map_err(|e| format!("the API key file {shown} could not be opened: {e}"))?;
    let mut bytes = Vec::new();
    use std::io::Read;
    file.take(MAX_API_KEY_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("the API key file {shown} could not be read: {e}"))?;
    if bytes.len() > MAX_API_KEY_BYTES {
        return Err(format!(
            "the API key file {shown} is larger than {MAX_API_KEY_BYTES} bytes"
        ));
    }
    let text = String::from_utf8(bytes)
        .map_err(|_| format!("the API key file {shown} is not UTF-8 text"))?;
    let token = text.trim();
    if token.is_empty() {
        return Err(format!("the API key file {shown} is empty"));
    }
    if token.chars().any(char::is_control) {
        return Err(format!(
            "the API key file {shown} holds more than one line or a control character"
        ));
    }
    Ok(ApiKeyToken::new(token))
}

/// Checks `token` and makes it ready to send.
fn take(token: ApiKeyToken, kind: &str) -> std::result::Result<Token, String> {
    let ApiKeyToken { token, expires_at } = token;
    let token = token.trim();
    if token.is_empty() {
        return Err(format!("the token from {} is empty", what(kind)));
    }
    if token.len() > MAX_API_KEY_BYTES {
        return Err(format!(
            "the token from {} is larger than {MAX_API_KEY_BYTES} bytes",
            what(kind)
        ));
    }
    let mut header = HeaderValue::try_from(format!("Bearer {token}")).map_err(|_| {
        format!(
            "the token from {} holds characters that cannot be sent in a header",
            what(kind)
        )
    })?;
    // Kept out of HTTP/2's header compression table, and out of Debug.
    header.set_sensitive(true);
    let now = SystemTime::now();
    let life = expires_at
        .or_else(|| jwt_expiry(token))
        .and_then(|at| at.duration_since(now).ok())
        .filter(|life| !life.is_zero() && *life <= LONGEST_LIFE);
    Ok(Token {
        secret: Arc::from(token),
        header,
        life,
        received: Instant::now(),
    })
}

/// What a source of `kind` is called in messages.
fn what(kind: &str) -> &'static str {
    match kind {
        "file" => "the API key file",
        "provider" => "the API key provider",
        _ => "the API key",
    }
}

/// The `exp` claim of a JWT, read without verifying it and used only to time
/// the next renewal.
fn jwt_expiry(token: &str) -> Option<SystemTime> {
    use base64::Engine;
    let mut parts = token.split('.');
    let (_, claims, _, None) = (parts.next()?, parts.next()?, parts.next()?, parts.next()) else {
        return None;
    };
    let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(claims.trim_end_matches('='))
        .ok()?;
    let claims: serde_json::Value = serde_json::from_slice(&claims).ok()?;
    let exp = claims.get("exp")?.as_f64()?;
    (exp.is_finite() && exp > 0.0)
        .then(|| Duration::try_from_secs_f64(exp).ok())
        .flatten()
        .and_then(|after| SystemTime::UNIX_EPOCH.checked_add(after))
}

impl fmt::Debug for Credentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = f.debug_struct("Credentials");
        match &self.inner.source {
            Source::Key => out.field("key", &super::credentials::Redacted),
            Source::File(path) => out.field("file", path),
            Source::Provider(_) => out.field("provider", &format_args!("<function>")),
        };
        out.finish()
    }
}

#[cfg(test)]
#[path = "api_key_tests.rs"]
mod tests;
