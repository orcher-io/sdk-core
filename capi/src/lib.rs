//! A C interface over orcher-sdk-core, for language SDKs that load it as a
//! library (Go through purego, Java through the JNI functions in `jni.rs`).
//! `include/orcher_core.h` is its contract, and `README.md` how it is used.
//!
//! Everything crosses as protocol messages' bytes: the host's work as
//! `orcher.kernel.v1` and `orcher.host.v1` messages (core's
//! [`EncodedHost`]), client calls as `orcher.client.v1`, options as
//! `HostOptions` and `ConnectOptions`, and errors as an encoded
//! `orcher.client.v1.ClientError`. No C struct carries an option, so an
//! option added later changes no signature.
//!
//! The library never calls into the language. A call that can wait takes a
//! request id the language chose and returns at once; its result is queued
//! on the runtime, and the language takes finished requests in batches with
//! `orcher_wait`. Each request id completes exactly once: with its result,
//! with an error, as cancelled, or with an error if it panicked.

#![allow(clippy::missing_safety_doc)]

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

mod jni;
mod logs;

use futures::future::{AbortHandle, Abortable};
use futures::FutureExt;
use orcher_sdk_core::kernel::encoded;
use orcher_sdk_core::{Connection, EncodedHost, Error, ProtocolClient};

/// The version of this interface. A new function or status keeps it; a
/// changed signature or meaning raises it.
pub const ABI_VERSION: u32 = 1;

/// The request finished: `ptr`/`len` hold its answer, if it has one.
pub const ORCHER_OK: i64 = 0;
/// A pull ended: the worker stopped, and there is no more of that work.
pub const ORCHER_ENDED: i64 = 1;
/// The request was cancelled with `orcher_cancel` before it finished.
pub const ORCHER_CANCELLED: i64 = 2;
/// The request failed: `ptr`/`len` hold an encoded
/// `orcher.client.v1.ClientError`.
pub const ORCHER_ERROR: i64 = -1;

/// A finished request, as `orcher_wait` hands it out.
#[repr(C)]
#[derive(Debug)]
pub struct OrcherDone {
    pub id: u64,
    pub status: i64,
    /// The answer, owned by the language until it passes it to
    /// `orcher_bytes_free`; NULL when empty.
    pub ptr: *mut u8,
    pub len: usize,
    /// For `orcher_host_start`: the host started; NULL otherwise.
    pub handle: *mut OrcherHost,
}

/// Bytes handed to the language: owned by it until `orcher_bytes_free`;
/// NULL when empty.
#[repr(C)]
#[derive(Debug)]
pub struct OrcherBytes {
    pub ptr: *mut u8,
    pub len: usize,
}

impl OrcherBytes {
    const EMPTY: OrcherBytes = OrcherBytes {
        ptr: std::ptr::null_mut(),
        len: 0,
    };

    fn from(bytes: Vec<u8>) -> Self {
        let (ptr, len) = give(bytes);
        OrcherBytes { ptr, len }
    }
}

/// Bytes for the language: never a dangling pointer for empty bytes, which
/// a garbage collector may read as a pointer into its heap.
fn give(bytes: Vec<u8>) -> (*mut u8, usize) {
    if bytes.is_empty() {
        return (std::ptr::null_mut(), 0);
    }
    let bytes = bytes.into_boxed_slice();
    let len = bytes.len();
    (Box::into_raw(bytes).cast::<u8>(), len)
}

/// The language's bytes, copied: the language may reuse them once the call
/// returns.
unsafe fn take(ptr: *const u8, len: usize) -> Vec<u8> {
    if ptr.is_null() || len == 0 {
        Vec::new()
    } else {
        std::slice::from_raw_parts(ptr, len).to_vec()
    }
}

fn error_bytes(error: &Error) -> Vec<u8> {
    error.encoded()
}

fn panicked(what: &str) -> Vec<u8> {
    Error::Internal(format!("orcher_core panicked in {what}")).encoded()
}

struct Queue {
    done: VecDeque<OrcherDone>,
    /// Requests running, by id, to cancel.
    running: HashMap<u64, AbortHandle>,
    /// Set by `orcher_runtime_free`: waiters return, nothing more is queued.
    closed: bool,
    /// Threads inside `orcher_wait`.
    waiters: usize,
}

// The pointers in a queued OrcherDone are owned by the queue until handed
// out, and are only moved between threads.
unsafe impl Send for Queue {}

/// A runtime: the threads core's work runs on, and the queue of finished
/// requests.
pub struct OrcherRuntime {
    shared: Arc<Shared>,
}

struct Shared {
    tokio: Mutex<Option<tokio::runtime::Runtime>>,
    handle: tokio::runtime::Handle,
    queue: Mutex<Queue>,
    ready: Condvar,
}

impl Shared {
    fn queue(&self) -> MutexGuard<'_, Queue> {
        self.queue.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn finish(&self, id: u64, status: i64, bytes: Vec<u8>, handle: *mut OrcherHost) {
        let (ptr, len) = give(bytes);
        let mut queue = self.queue();
        queue.running.remove(&id);
        if queue.closed {
            drop(queue);
            unsafe {
                orcher_bytes_free(ptr, len);
                if !handle.is_null() {
                    drop(Box::from_raw(handle));
                }
            }
            return;
        }
        queue.done.push_back(OrcherDone {
            id,
            status,
            ptr,
            len,
            handle,
        });
        drop(queue);
        self.ready.notify_one();
    }

    /// Run `work` as request `id`; it completes exactly once.
    fn spawn<F>(self: &Arc<Self>, id: u64, what: &'static str, work: F)
    where
        F: Future<Output = (i64, Vec<u8>, *mut OrcherHost)> + Send + 'static,
    {
        let (abort, registration) = AbortHandle::new_pair();
        {
            let mut queue = self.queue();
            if queue.closed {
                return;
            }
            queue.running.insert(id, abort);
        }
        let shared = Arc::clone(self);
        let work = Abortable::new(AssertUnwindSafe(work).catch_unwind(), registration);
        self.handle.spawn(async move {
            let (status, bytes, handle) = match work.await {
                Ok(Ok(done)) => done,
                Ok(Err(_)) => (ORCHER_ERROR, panicked(what), std::ptr::null_mut()),
                Err(_) => (ORCHER_CANCELLED, Vec::new(), std::ptr::null_mut()),
            };
            shared.finish(id, status, bytes, handle);
        });
    }
}

/// A started worker host.
pub struct OrcherHost {
    host: EncodedHost,
    shared: Arc<Shared>,
}

/// A client connection.
pub struct OrcherClient {
    client: Arc<ProtocolClient>,
    shared: Arc<Shared>,
}

/// Runs `body`, catching a panic; `on_panic` is what to return then.
fn guarded<T>(what: &str, on_panic: impl FnOnce(Vec<u8>) -> T, body: impl FnOnce() -> T) -> T {
    match catch_unwind(AssertUnwindSafe(body)) {
        Ok(value) => value,
        Err(_) => on_panic(panicked(what)),
    }
}

/// Writes `bytes` to `out`, if the language gave somewhere to write them.
unsafe fn answer(out: *mut OrcherBytes, bytes: Vec<u8>) {
    if out.is_null() {
        return;
    }
    out.write(OrcherBytes::from(bytes));
}

fn result_bytes(result: Result<Vec<u8>, Error>) -> (i64, Vec<u8>) {
    match result {
        Ok(bytes) => (ORCHER_OK, bytes),
        Err(error) => (ORCHER_ERROR, error_bytes(&error)),
    }
}

// ============================================================================
// The library and its runtime
// ============================================================================

/// This interface's version; see `ORCHER_ABI_VERSION` in the header.
#[no_mangle]
pub extern "C" fn orcher_abi_version() -> u32 {
    ABI_VERSION
}

/// Frees bytes the library handed out. Accepts NULL.
#[no_mangle]
pub unsafe extern "C" fn orcher_bytes_free(ptr: *mut u8, len: usize) {
    if ptr.is_null() {
        return;
    }
    drop(Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)));
}

/// A new runtime with `worker_threads` threads (0: one per CPU). NULL if it
/// could not be started.
#[no_mangle]
pub extern "C" fn orcher_runtime_new(worker_threads: u32) -> *mut OrcherRuntime {
    guarded(
        "orcher_runtime_new",
        |_| std::ptr::null_mut(),
        || {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.enable_all().thread_name("orcher-core");
            if worker_threads > 0 {
                builder.worker_threads(worker_threads as usize);
            }
            let Ok(tokio) = builder.build() else {
                return std::ptr::null_mut();
            };
            logs::install();
            let shared = Arc::new(Shared {
                handle: tokio.handle().clone(),
                tokio: Mutex::new(Some(tokio)),
                queue: Mutex::new(Queue {
                    done: VecDeque::new(),
                    running: HashMap::new(),
                    closed: false,
                    waiters: 0,
                }),
                ready: Condvar::new(),
            });
            Box::into_raw(Box::new(OrcherRuntime { shared }))
        },
    )
}

/// Stops the runtime: requests still running end without completing,
/// finished ones not yet taken are freed, and a thread in `orcher_wait`
/// returns 0. Returns once no thread is in `orcher_wait`. Free hosts and
/// clients first; call nothing on the runtime after.
#[no_mangle]
pub unsafe extern "C" fn orcher_runtime_free(runtime: *mut OrcherRuntime) {
    if runtime.is_null() {
        return;
    }
    let runtime = Box::from_raw(runtime);
    let shared = &runtime.shared;
    let done = {
        let mut queue = shared.queue();
        queue.closed = true;
        for (_, abort) in queue.running.drain() {
            abort.abort();
        }
        std::mem::take(&mut queue.done)
    };
    shared.ready.notify_all();
    for done in done {
        orcher_bytes_free(done.ptr, done.len);
        if !done.handle.is_null() {
            drop(Box::from_raw(done.handle));
        }
    }
    {
        let mut queue = shared.queue();
        while queue.waiters > 0 {
            queue = shared.ready.wait(queue).unwrap_or_else(|e| e.into_inner());
        }
    }
    let tokio = shared
        .tokio
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .take();
    if let Some(tokio) = tokio {
        tokio.shutdown_timeout(Duration::from_secs(5));
    }
}

/// Waits up to `timeout_ms` for finished requests, and writes at most `cap`
/// of them to `out`, oldest first. Returns how many it wrote: 0 when none
/// finished in time, or once the runtime is being freed.
#[no_mangle]
pub unsafe extern "C" fn orcher_wait(
    runtime: *const OrcherRuntime,
    out: *mut OrcherDone,
    cap: usize,
    timeout_ms: u64,
) -> usize {
    if runtime.is_null() || out.is_null() || cap == 0 {
        return 0;
    }
    let shared = &(*runtime).shared;
    let mut queue = shared.queue();
    if queue.closed {
        return 0;
    }
    queue.waiters += 1;
    if queue.done.is_empty() {
        queue = shared
            .ready
            .wait_timeout_while(queue, Duration::from_millis(timeout_ms), |queue| {
                queue.done.is_empty() && !queue.closed
            })
            .unwrap_or_else(|e| e.into_inner())
            .0;
    }
    let mut written = 0;
    if !queue.closed {
        let n = queue.done.len().min(cap);
        for (i, done) in queue.done.drain(..n).enumerate() {
            out.add(i).write(done);
        }
        written = n;
    }
    queue.waiters -= 1;
    let closed = queue.closed;
    let more = !queue.done.is_empty();
    drop(queue);
    if closed || more {
        // Wake orcher_runtime_free, or another waiter for what is left.
        shared.ready.notify_all();
    }
    written
}

/// Cancels request `id`, if it is still running: it then completes as
/// `ORCHER_CANCELLED`. For pulls (`orcher_host_next_*`); a request that
/// hands work back may or may not have reached the engine when cancelled.
#[no_mangle]
pub unsafe extern "C" fn orcher_cancel(runtime: *const OrcherRuntime, id: u64) {
    if runtime.is_null() {
        return;
    }
    let shared = &(*runtime).shared;
    if let Some(abort) = shared.queue().running.get(&id) {
        abort.abort();
    }
}

// ============================================================================
// Logs
// ============================================================================

/// The next of core's log records, as request `id`: an encoded
/// `orcher.host.v1.LogRecord`, once there is one. Records are process-wide:
/// one pull at a time is enough, re-issued after each record. Like any
/// pull it can be cancelled with `orcher_cancel`, and it ends without
/// completing when the runtime is freed. -1 for a NULL runtime, 0 once
/// queued.
#[no_mangle]
pub unsafe extern "C" fn orcher_log_next(runtime: *const OrcherRuntime, id: u64) -> i32 {
    if runtime.is_null() {
        return -1;
    }
    (*runtime).shared.spawn(id, "orcher_log_next", async {
        use orcher_proto::prost::Message;
        (
            ORCHER_OK,
            logs::next().await.encode_to_vec(),
            std::ptr::null_mut(),
        )
    });
    0
}

/// Sets the least severe level of the records kept, as an
/// `orcher.host.v1.LogLevel` number (1 trace to 5 error), or 0 to keep
/// none; warn (4) until set. Process-wide. Returns the level before, or -1
/// for a number that is no level (nothing changes then).
#[no_mangle]
pub extern "C" fn orcher_log_level(level: i32) -> i32 {
    logs::set_level(level).map_or(-1, i32::from)
}

// ============================================================================
// Tokens from the language's function
// ============================================================================

/// The next token core asks the language for, as request `id`: an encoded
/// `orcher.host.v1.ApiKeyRequest`, once a connection whose
/// `ConnectOptions.api_key_provider` names a function of the language needs
/// a token. Process-wide, like the log records: one pull at a time is
/// enough, re-issued after each request. The language answers with
/// `orcher_api_key_answer`. -1 for a NULL runtime, 0 once queued.
#[no_mangle]
pub unsafe extern "C" fn orcher_api_key_next(runtime: *const OrcherRuntime, id: u64) -> i32 {
    if runtime.is_null() {
        return -1;
    }
    (*runtime).shared.spawn(id, "orcher_api_key_next", async {
        (
            ORCHER_OK,
            orcher_sdk_core::encoded_api_keys::next_request().await,
            std::ptr::null_mut(),
        )
    });
    0
}

/// The language's answer to a token request: an encoded
/// `orcher.host.v1.ApiKeyAnswer`, copied before this returns. 0 once taken
/// (an answer to a request no longer waiting is dropped), -1 for bytes that
/// are no answer.
#[no_mangle]
pub unsafe extern "C" fn orcher_api_key_answer(answer: *const u8, len: usize) -> i32 {
    let bytes = take(answer, len);
    catch_unwind(|| orcher_sdk_core::encoded_api_keys::answer(&bytes)).map_or(-1, |taken| {
        if taken.is_ok() {
            0
        } else {
            -1
        }
    })
}

// ============================================================================
// The host
// ============================================================================

/// Starts a worker from an encoded `orcher.host.v1.HostOptions`, as request
/// `id`. It completes with the host in `handle`, or with an error. Returns
/// -1 if `runtime` is NULL (nothing is queued then), 0 otherwise.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_start(
    runtime: *const OrcherRuntime,
    id: u64,
    options: *const u8,
    options_len: usize,
) -> i32 {
    if runtime.is_null() {
        return -1;
    }
    let shared = Arc::clone(&(*runtime).shared);
    let options = take(options, options_len);
    let owner = Arc::clone(&shared);
    shared.spawn(id, "orcher_host_start", async move {
        match EncodedHost::start(&options).await {
            Ok(host) => {
                let handle = Box::into_raw(Box::new(OrcherHost {
                    host,
                    shared: owner,
                }));
                (ORCHER_OK, Vec::new(), handle)
            }
            Err(error) => (ORCHER_ERROR, error_bytes(&error), std::ptr::null_mut()),
        }
    });
    0
}

/// Frees a host's handle. It does not stop the worker: shut it down first.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_free(host: *mut OrcherHost) {
    if !host.is_null() {
        drop(Box::from_raw(host));
    }
}

/// An async host call: request `id` on the host's runtime. -1 for a NULL
/// host, 0 once queued.
unsafe fn host_call<F, Fut>(host: *const OrcherHost, id: u64, what: &'static str, call: F) -> i32
where
    F: FnOnce(EncodedHost) -> Fut,
    Fut: Future<Output = (i64, Vec<u8>)> + Send + 'static,
{
    if host.is_null() {
        return -1;
    }
    let host = &*host;
    let work = call(host.host.clone());
    host.shared.spawn(id, what, async move {
        let (status, bytes) = work.await;
        (status, bytes, std::ptr::null_mut())
    });
    0
}

fn pulled(work: Option<Vec<u8>>) -> (i64, Vec<u8>) {
    match work {
        Some(bytes) => (ORCHER_OK, bytes),
        None => (ORCHER_ENDED, Vec::new()),
    }
}

fn handed_back(result: Result<(), Error>) -> (i64, Vec<u8>) {
    result_bytes(result.map(|()| Vec::new()))
}

/// Stops the worker (see core's `Host::shutdown`), as request `id`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_shutdown(host: *const OrcherHost, id: u64) -> i32 {
    host_call(host, id, "orcher_host_shutdown", |host| async move {
        host.host().shutdown().await;
        (ORCHER_OK, Vec::new())
    })
}

/// The next workflow activation: an encoded `orcher.kernel.v1.RunActivation`,
/// or `ORCHER_ENDED`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_next_activation(host: *const OrcherHost, id: u64) -> i32 {
    host_call(host, id, "orcher_host_next_activation", |host| async move {
        pulled(host.next_activation().await)
    })
}

/// Hands back an activation's encoded `orcher.kernel.v1.RunActivationResult`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_complete_activation(
    host: *const OrcherHost,
    id: u64,
    result: *const u8,
    result_len: usize,
) -> i32 {
    let result = take(result, result_len);
    host_call(
        host,
        id,
        "orcher_host_complete_activation",
        |host| async move { handed_back(host.complete_activation(&result).await) },
    )
}

/// The next task: an encoded `orcher.host.v1.TaskAssignment`, or
/// `ORCHER_ENDED`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_next_task(host: *const OrcherHost, id: u64) -> i32 {
    host_call(host, id, "orcher_host_next_task", |host| async move {
        pulled(host.next_task().await)
    })
}

/// Hands back a task's encoded `orcher.host.v1.TaskOutcome`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_complete_task(
    host: *const OrcherHost,
    id: u64,
    outcome: *const u8,
    outcome_len: usize,
) -> i32 {
    let outcome = take(outcome, outcome_len);
    host_call(host, id, "orcher_host_complete_task", |host| async move {
        handed_back(host.complete_task(&outcome).await)
    })
}

/// Completes once the task with `token` is asked to cancel (one byte, 1) or
/// its outcome is reported (one byte, 0).
#[no_mangle]
pub unsafe extern "C" fn orcher_host_task_cancelled(
    host: *const OrcherHost,
    id: u64,
    token: *const u8,
    token_len: usize,
) -> i32 {
    let token = take(token, token_len);
    host_call(host, id, "orcher_host_task_cancelled", |host| async move {
        let cancelled = host.task_cancelled(&token).await;
        (ORCHER_OK, vec![u8::from(cancelled)])
    })
}

/// Appends to a run's streams: an encoded `orcher.host.v1.StreamAppend`,
/// answered with an encoded `StreamAppended`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_append_stream(
    host: *const OrcherHost,
    id: u64,
    append: *const u8,
    append_len: usize,
) -> i32 {
    let append = take(append, append_len);
    host_call(host, id, "orcher_host_append_stream", |host| async move {
        result_bytes(host.append_stream(&append).await)
    })
}

/// The next actor operation: an encoded `orcher.host.v1.ActorOperation`, or
/// `ORCHER_ENDED`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_next_actor_operation(host: *const OrcherHost, id: u64) -> i32 {
    host_call(
        host,
        id,
        "orcher_host_next_actor_operation",
        |host| async move { pulled(host.next_actor_operation().await) },
    )
}

/// Hands back an actor operation's encoded `orcher.host.v1.ActorResult`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_complete_actor_operation(
    host: *const OrcherHost,
    id: u64,
    result: *const u8,
    result_len: usize,
) -> i32 {
    let result = take(result, result_len);
    host_call(
        host,
        id,
        "orcher_host_complete_actor_operation",
        |host| async move { handed_back(host.complete_actor_operation(&result).await) },
    )
}

macro_rules! state_call {
    ($name:ident, $method:ident, $what:literal) => {
        #[doc = concat!("Actor state: an encoded `orcher.host.v1.", $what, "`, answered with its encoded answer.")]
        #[no_mangle]
        pub unsafe extern "C" fn $name(
            host: *const OrcherHost,
            id: u64,
            call: *const u8,
            call_len: usize,
        ) -> i32 {
            let call = take(call, call_len);
            host_call(host, id, stringify!($name), |host| async move {
                result_bytes(host.$method(&call).await)
            })
        }
    };
}

state_call!(orcher_host_get_state, get_actor_state, "GetState");
state_call!(orcher_host_set_state, set_actor_state, "SetState");
state_call!(orcher_host_delete_state, delete_actor_state, "DeleteState");
state_call!(
    orcher_host_list_state_keys,
    actor_state_keys,
    "ListStateKeys"
);

/// A host call that never waits: answered at once with a status, and with
/// bytes in `out` (an encoded `ClientError` on `ORCHER_ERROR`).
unsafe fn host_now(
    host: *const OrcherHost,
    out: *mut OrcherBytes,
    what: &'static str,
    call: impl FnOnce(&EncodedHost) -> (i64, Vec<u8>),
) -> i64 {
    if !out.is_null() {
        out.write(OrcherBytes::EMPTY);
    }
    if host.is_null() {
        answer(out, Error::Internal(format!("{what}: no host")).encoded());
        return ORCHER_ERROR;
    }
    let host = &*host;
    let (status, bytes) = guarded(
        what,
        |error| (ORCHER_ERROR, error),
        || {
            let _runtime = host.shared.handle.enter();
            call(&host.host)
        },
    );
    answer(out, bytes);
    status
}

/// Records a running task's heartbeat: an encoded
/// `orcher.host.v1.TaskHeartbeat`, answered in `out` with an encoded
/// `HeartbeatAnswer`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_heartbeat(
    host: *const OrcherHost,
    heartbeat: *const u8,
    heartbeat_len: usize,
    out: *mut OrcherBytes,
) -> i64 {
    let heartbeat = take(heartbeat, heartbeat_len);
    host_now(host, out, "orcher_host_heartbeat", |host| {
        result_bytes(host.heartbeat(&heartbeat))
    })
}

/// Records an activation's progress so far: an encoded
/// `orcher.kernel.v1.RunActivationResult`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_checkpoint_activation(
    host: *const OrcherHost,
    progress: *const u8,
    progress_len: usize,
    out: *mut OrcherBytes,
) -> i64 {
    let progress = take(progress, progress_len);
    host_now(host, out, "orcher_host_checkpoint_activation", |host| {
        handed_back(host.checkpoint_activation(&progress))
    })
}

/// Says the language no longer holds run `run_id` (UTF-8).
#[no_mangle]
pub unsafe extern "C" fn orcher_host_release_run(
    host: *const OrcherHost,
    run_id: *const u8,
    run_id_len: usize,
    out: *mut OrcherBytes,
) -> i64 {
    let run_id = take(run_id, run_id_len);
    host_now(
        host,
        out,
        "orcher_host_release_run",
        |host| match String::from_utf8(run_id) {
            Ok(run_id) => {
                host.release_run(&run_id);
                (ORCHER_OK, Vec::new())
            }
            Err(_) => (
                ORCHER_ERROR,
                Error::Protocol("run_id is not UTF-8".into()).encoded(),
            ),
        },
    )
}

/// Reports the language runtime's load: an encoded
/// `orcher.kernel.v1.Pressure`.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_report_pressure(
    host: *const OrcherHost,
    pressure: *const u8,
    pressure_len: usize,
    out: *mut OrcherBytes,
) -> i64 {
    let pressure = take(pressure, pressure_len);
    host_now(host, out, "orcher_host_report_pressure", |host| {
        handed_back(host.report_pressure(&pressure))
    })
}

/// What the worker's calls to the engine have done so far: an encoded
/// `orcher.host.v1.WireMetrics` in `out`. Answers until the host is freed,
/// after shutdown too.
#[no_mangle]
pub unsafe extern "C" fn orcher_host_wire_metrics(
    host: *const OrcherHost,
    out: *mut OrcherBytes,
) -> i64 {
    host_now(host, out, "orcher_host_wire_metrics", |host| {
        (ORCHER_OK, host.wire_metrics())
    })
}

// ============================================================================
// The client
// ============================================================================

/// Connects a client from an encoded `orcher.host.v1.ConnectOptions`. The
/// connection is made on the first call. Returns `ORCHER_OK` with the
/// client in `client`, or `ORCHER_ERROR` with an encoded `ClientError` in
/// `error`.
#[no_mangle]
pub unsafe extern "C" fn orcher_client_connect(
    runtime: *const OrcherRuntime,
    options: *const u8,
    options_len: usize,
    client: *mut *mut OrcherClient,
    error: *mut OrcherBytes,
) -> i64 {
    if !error.is_null() {
        error.write(OrcherBytes::EMPTY);
    }
    if !client.is_null() {
        client.write(std::ptr::null_mut());
    }
    if runtime.is_null() || client.is_null() {
        answer(
            error,
            Error::Internal("orcher_client_connect: no runtime or client".into()).encoded(),
        );
        return ORCHER_ERROR;
    }
    let shared = Arc::clone(&(*runtime).shared);
    let options = take(options, options_len);
    let connected = guarded("orcher_client_connect", Err, || {
        let _runtime = shared.handle.enter();
        Connection::lazy_encoded(&options)
            .map(|connection| connection.protocol_client())
            .map_err(|e| e.encoded())
    });
    match connected {
        Ok(protocol) => {
            client.write(Box::into_raw(Box::new(OrcherClient {
                client: Arc::new(protocol),
                shared,
            })));
            ORCHER_OK
        }
        Err(bytes) => {
            answer(error, bytes);
            ORCHER_ERROR
        }
    }
}

/// Frees a client.
#[no_mangle]
pub unsafe extern "C" fn orcher_client_free(client: *mut OrcherClient) {
    if !client.is_null() {
        drop(Box::from_raw(client));
    }
}

/// Makes a client call: an encoded `orcher.client.v1.ClientCall`, as
/// request `id`. It completes `ORCHER_OK` with an encoded `ClientAnswer`,
/// which carries the call's error if it failed. -1 for a NULL client.
#[no_mangle]
pub unsafe extern "C" fn orcher_client_call(
    client: *const OrcherClient,
    id: u64,
    call: *const u8,
    call_len: usize,
) -> i32 {
    if client.is_null() {
        return -1;
    }
    let client = &*client;
    let call = take(call, call_len);
    let protocol = Arc::clone(&client.client);
    client.shared.spawn(id, "orcher_client_call", async move {
        (ORCHER_OK, protocol.call(&call).await, std::ptr::null_mut())
    });
    0
}

// ============================================================================
// Replaying recorded activations
// ============================================================================

/// A call about a recorded activation, answered at once with a status and
/// bytes in `out` (an encoded `ClientError` on `ORCHER_ERROR`). It needs no
/// runtime, host or client.
unsafe fn replay_now(
    out: *mut OrcherBytes,
    what: &'static str,
    call: impl FnOnce() -> Result<Vec<u8>, Error>,
) -> i64 {
    if !out.is_null() {
        out.write(OrcherBytes::EMPTY);
    }
    let (status, bytes) = guarded(what, |error| (ORCHER_ERROR, error), || result_bytes(call()));
    answer(out, bytes);
    status
}

/// Whether a recorded activation, an encoded
/// `orcher.v1.PollWorkflowExecutionResponse`, carries its run's whole
/// journal: one byte in `out`, 1 when a replay can start from it, 0 when it
/// cannot.
///
/// # Safety
///
/// `recorded` points to `recorded_len` readable bytes (or is null with a
/// length of 0); `out` is null or writable.
#[no_mangle]
pub unsafe extern "C" fn orcher_replay_carries_whole_journal(
    recorded: *const u8,
    recorded_len: usize,
    out: *mut OrcherBytes,
) -> i64 {
    let recorded = take(recorded, recorded_len);
    replay_now(out, "orcher_replay_carries_whole_journal", || {
        Ok(vec![u8::from(encoded::carries_whole_journal(&recorded)?)])
    })
}

/// What the language is given for a recorded activation: an encoded
/// `orcher.kernel.v1.RunActivation` in `out`. `namespace` is the worker's,
/// UTF-8.
///
/// # Safety
///
/// As [`orcher_replay_carries_whole_journal`], for `namespace` too.
#[no_mangle]
pub unsafe extern "C" fn orcher_replay_resolve(
    recorded: *const u8,
    recorded_len: usize,
    namespace: *const u8,
    namespace_len: usize,
    out: *mut OrcherBytes,
) -> i64 {
    let recorded = take(recorded, recorded_len);
    let namespace = take(namespace, namespace_len);
    replay_now(out, "orcher_replay_resolve", || {
        let namespace = String::from_utf8(namespace)
            .map_err(|_| Error::Protocol("orcher_replay_resolve: namespace is not UTF-8".into()))?;
        encoded::resolve_recorded(&recorded, &namespace)
    })
}

/// Checks an answer to a recorded activation, an encoded
/// `orcher.kernel.v1.RunActivationResult`, against the history the
/// activation carried: an encoded `orcher.host.v1.ReplayCheck` in `out`,
/// with no violations when the answer replays it.
///
/// # Safety
///
/// As [`orcher_replay_carries_whole_journal`], for `result` too.
#[no_mangle]
pub unsafe extern "C" fn orcher_replay_check(
    recorded: *const u8,
    recorded_len: usize,
    result: *const u8,
    result_len: usize,
    out: *mut OrcherBytes,
) -> i64 {
    let recorded = take(recorded, recorded_len);
    let result = take(result, result_len);
    replay_now(out, "orcher_replay_check", || {
        encoded::replay_check(&recorded, &result)
    })
}
