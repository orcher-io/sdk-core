//! The same interface for Java, as JNI functions of
//! `io.orcher.internal.NativeCore`, exported from the same library.
//!
//! Each function calls its C counterpart: handles cross as `long`, messages
//! as `byte[]` (null or empty for none), and every byte the library hands
//! out is copied into a Java array and freed before the function returns,
//! so Java never holds the library's memory. The library still never calls
//! into Java, and a panic in this layer ends the call with an error rather
//! than crossing into the JVM.
//!
//! Java 21 has no stable foreign function API, which is why this layer
//! exists; a later Java may call the C functions directly instead.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::ptr;

use jni_sys::{jbyte, jbyteArray, jclass, jint, jlong, jlongArray, jobjectArray, jsize, JNIEnv};

use crate::{OrcherBytes, OrcherClient, OrcherDone, OrcherHost, OrcherRuntime, ORCHER_ERROR};

/// The most finished requests one `poll` takes, however long its arrays.
const MAX_POLL: usize = 256;

/// Calls JNI function `$name` of `$env`'s function table, from the part of
/// it the JNI version `$version` added. Every function used here is in JNI
/// 1.2, which every Java since 1.2 has.
macro_rules! jni {
    ($env:expr, $version:ident, $name:ident $(, $arg:expr)*) => {
        ((**$env).$version.$name)($env $(, $arg)*)
    };
}

/// Runs `body`, or answers `on_panic` if it panicked.
fn guarded<T>(on_panic: T, body: impl FnOnce() -> T) -> T {
    catch_unwind(AssertUnwindSafe(body)).unwrap_or(on_panic)
}

/// A Java exception is pending: return to Java without another JNI call.
unsafe fn thrown(env: *mut JNIEnv) -> bool {
    jni!(env, v1_2, ExceptionCheck)
}

/// The bytes of `array`, copied; empty for null.
unsafe fn bytes_in(env: *mut JNIEnv, array: jbyteArray) -> Option<Vec<u8>> {
    if array.is_null() {
        return Some(Vec::new());
    }
    let len = jni!(env, v1_1, GetArrayLength, array);
    let mut bytes = vec![0u8; len.max(0) as usize];
    if len > 0 {
        jni!(
            env,
            v1_1,
            GetByteArrayRegion,
            array,
            0,
            len,
            bytes.as_mut_ptr().cast::<jbyte>()
        );
    }
    (!thrown(env)).then_some(bytes)
}

/// A pointer and length for the C functions: NULL and 0 for empty.
fn as_c(bytes: &[u8]) -> (*const u8, usize) {
    if bytes.is_empty() {
        (ptr::null(), 0)
    } else {
        (bytes.as_ptr(), bytes.len())
    }
}

/// The length of a Java array; 0 for null.
unsafe fn length(env: *mut JNIEnv, array: jni_sys::jarray) -> usize {
    if array.is_null() {
        0
    } else {
        jni!(env, v1_1, GetArrayLength, array).max(0) as usize
    }
}

/// Copies the library's bytes into place `index` of `to` (null when there
/// are none), then frees them, whatever happened.
unsafe fn bytes_out(env: *mut JNIEnv, to: jobjectArray, index: usize, ptr: *mut u8, len: usize) {
    if !to.is_null() && index < length(env, to) && !thrown(env) {
        let array = if len == 0 {
            ptr::null_mut()
        } else {
            jni!(env, v1_1, NewByteArray, len as jsize)
        };
        if !array.is_null() {
            jni!(
                env,
                v1_1,
                SetByteArrayRegion,
                array,
                0,
                len as jsize,
                ptr.cast::<jbyte>()
            );
        }
        if (len == 0 || !array.is_null()) && !thrown(env) {
            jni!(env, v1_1, SetObjectArrayElement, to, index as jsize, array);
        }
        if !array.is_null() {
            jni!(env, v1_1, DeleteLocalRef, array);
        }
    }
    crate::orcher_bytes_free(ptr, len);
}

/// Writes `value` to place `index` of `to`.
unsafe fn long_out(env: *mut JNIEnv, to: jlongArray, index: usize, value: jlong) {
    if !to.is_null() && index < length(env, to) && !thrown(env) {
        jni!(env, v1_1, SetLongArrayRegion, to, index as jsize, 1, &value);
    }
}

// ============================================================================
// The library and its runtime
// ============================================================================

#[no_mangle]
pub extern "system" fn Java_io_orcher_internal_NativeCore_abiVersion(
    _env: *mut JNIEnv,
    _class: jclass,
) -> jint {
    crate::orcher_abi_version() as jint
}

#[no_mangle]
pub extern "system" fn Java_io_orcher_internal_NativeCore_runtimeNew(
    _env: *mut JNIEnv,
    _class: jclass,
    worker_threads: jint,
) -> jlong {
    crate::orcher_runtime_new(worker_threads.max(0) as u32) as jlong
}

/// `orcher_wait`, writing the finished requests to the four arrays' first
/// places, as many as the shortest holds. A request without bytes writes
/// null to `data`. Returns how many it wrote.
#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_poll(
    env: *mut JNIEnv,
    _class: jclass,
    runtime: jlong,
    ids: jlongArray,
    statuses: jlongArray,
    handles: jlongArray,
    data: jobjectArray,
    timeout_ms: jlong,
) -> jint {
    guarded(0, || {
        let cap = [ids, statuses, handles, data]
            .into_iter()
            .map(|array| length(env, array))
            .min()
            .unwrap_or(0)
            .min(MAX_POLL);
        if cap == 0 {
            return 0;
        }
        let mut done: Vec<OrcherDone> = Vec::with_capacity(cap);
        let n = crate::orcher_wait(
            runtime as *const OrcherRuntime,
            done.as_mut_ptr(),
            cap,
            timeout_ms.max(0) as u64,
        );
        done.set_len(n);
        // Every request taken is written, or, if Java threw meanwhile
        // (out of memory), its bytes are still freed.
        for (i, done) in done.into_iter().enumerate() {
            long_out(env, ids, i, done.id as jlong);
            long_out(env, statuses, i, done.status as jlong);
            long_out(env, handles, i, done.handle as jlong);
            bytes_out(env, data, i, done.ptr, done.len);
        }
        n as jint
    })
}

#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_cancel(
    _env: *mut JNIEnv,
    _class: jclass,
    runtime: jlong,
    id: jlong,
) {
    crate::orcher_cancel(runtime as *const OrcherRuntime, id as u64);
}

// ============================================================================
// Calls that wait: 0 once started, the answer from poll
// ============================================================================

#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_hostStart(
    env: *mut JNIEnv,
    _class: jclass,
    runtime: jlong,
    id: jlong,
    options: jbyteArray,
) -> jint {
    guarded(-1, || {
        let Some(options) = bytes_in(env, options) else {
            return -1;
        };
        let (ptr, len) = as_c(&options);
        crate::orcher_host_start(runtime as *const OrcherRuntime, id as u64, ptr, len)
    })
}

#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_clientCall(
    env: *mut JNIEnv,
    _class: jclass,
    client: jlong,
    id: jlong,
    call: jbyteArray,
) -> jint {
    guarded(-1, || {
        let Some(call) = bytes_in(env, call) else {
            return -1;
        };
        let (ptr, len) = as_c(&call);
        crate::orcher_client_call(client as *const OrcherClient, id as u64, ptr, len)
    })
}

/// A host call that waits and takes nothing.
macro_rules! host_pull {
    ($($java:ident => $c:ident),* $(,)?) => {$(
        #[no_mangle]
        pub unsafe extern "system" fn $java(
            _env: *mut JNIEnv,
            _class: jclass,
            host: jlong,
            id: jlong,
        ) -> jint {
            crate::$c(host as *const OrcherHost, id as u64)
        }
    )*};
}

host_pull! {
    Java_io_orcher_internal_NativeCore_hostShutdown => orcher_host_shutdown,
    Java_io_orcher_internal_NativeCore_hostNextActivation => orcher_host_next_activation,
    Java_io_orcher_internal_NativeCore_hostNextTask => orcher_host_next_task,
    Java_io_orcher_internal_NativeCore_hostNextActorOperation => orcher_host_next_actor_operation,
}

/// A host call that waits and takes a message.
macro_rules! host_call {
    ($($java:ident => $c:ident),* $(,)?) => {$(
        #[no_mangle]
        pub unsafe extern "system" fn $java(
            env: *mut JNIEnv,
            _class: jclass,
            host: jlong,
            id: jlong,
            message: jbyteArray,
        ) -> jint {
            guarded(-1, || {
                let Some(message) = bytes_in(env, message) else {
                    return -1;
                };
                let (ptr, len) = as_c(&message);
                crate::$c(host as *const OrcherHost, id as u64, ptr, len)
            })
        }
    )*};
}

host_call! {
    Java_io_orcher_internal_NativeCore_hostCompleteActivation => orcher_host_complete_activation,
    Java_io_orcher_internal_NativeCore_hostCompleteTask => orcher_host_complete_task,
    Java_io_orcher_internal_NativeCore_hostCompleteActorOperation => orcher_host_complete_actor_operation,
    Java_io_orcher_internal_NativeCore_hostTaskCancelled => orcher_host_task_cancelled,
    Java_io_orcher_internal_NativeCore_hostAppendStream => orcher_host_append_stream,
    Java_io_orcher_internal_NativeCore_hostGetState => orcher_host_get_state,
    Java_io_orcher_internal_NativeCore_hostSetState => orcher_host_set_state,
    Java_io_orcher_internal_NativeCore_hostDeleteState => orcher_host_delete_state,
    Java_io_orcher_internal_NativeCore_hostListStateKeys => orcher_host_list_state_keys,
}

// ============================================================================
// Calls that never wait: their status, the answer in answer[0]
// ============================================================================

/// A host call that never waits: returns its status, and writes its answer
/// or error to the first place of `answer` (null when it has none).
macro_rules! host_direct {
    ($($java:ident => $c:ident),* $(,)?) => {$(
        #[no_mangle]
        pub unsafe extern "system" fn $java(
            env: *mut JNIEnv,
            _class: jclass,
            host: jlong,
            message: jbyteArray,
            answer: jobjectArray,
        ) -> jlong {
            guarded(ORCHER_ERROR, || {
                let Some(message) = bytes_in(env, message) else {
                    return ORCHER_ERROR;
                };
                let (ptr, len) = as_c(&message);
                let mut out = OrcherBytes::EMPTY;
                let status = crate::$c(host as *const OrcherHost, ptr, len, &mut out);
                bytes_out(env, answer, 0, out.ptr, out.len);
                status
            })
        }
    )*};
}

host_direct! {
    Java_io_orcher_internal_NativeCore_hostHeartbeat => orcher_host_heartbeat,
    Java_io_orcher_internal_NativeCore_hostCheckpointActivation => orcher_host_checkpoint_activation,
    Java_io_orcher_internal_NativeCore_hostReleaseRun => orcher_host_release_run,
    Java_io_orcher_internal_NativeCore_hostReportPressure => orcher_host_report_pressure,
}

/// `orcher_host_wire_metrics`: its status, the encoded `WireMetrics` (or an
/// error) to `answer[0]`.
#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_hostWireMetrics(
    env: *mut JNIEnv,
    _class: jclass,
    host: jlong,
    answer: jobjectArray,
) -> jlong {
    guarded(ORCHER_ERROR, || {
        let mut out = OrcherBytes::EMPTY;
        let status = crate::orcher_host_wire_metrics(host as *const OrcherHost, &mut out);
        bytes_out(env, answer, 0, out.ptr, out.len);
        status
    })
}

/// `orcher_client_connect`: the client's handle to `client[0]` (0 if none),
/// an error to `answer[0]`.
#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_clientConnect(
    env: *mut JNIEnv,
    _class: jclass,
    runtime: jlong,
    options: jbyteArray,
    client: jlongArray,
    answer: jobjectArray,
) -> jlong {
    guarded(ORCHER_ERROR, || {
        let Some(options) = bytes_in(env, options) else {
            return ORCHER_ERROR;
        };
        let (ptr, len) = as_c(&options);
        let mut handle: *mut OrcherClient = ptr::null_mut();
        let mut out = OrcherBytes::EMPTY;
        let status = crate::orcher_client_connect(
            runtime as *const OrcherRuntime,
            ptr,
            len,
            &mut handle,
            &mut out,
        );
        long_out(env, client, 0, handle as jlong);
        bytes_out(env, answer, 0, out.ptr, out.len);
        status
    })
}

#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_hostFree(
    _env: *mut JNIEnv,
    _class: jclass,
    host: jlong,
) {
    crate::orcher_host_free(host as *mut OrcherHost);
}

#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_clientFree(
    _env: *mut JNIEnv,
    _class: jclass,
    client: jlong,
) {
    crate::orcher_client_free(client as *mut OrcherClient);
}

// ============================================================================
// Logs
// ============================================================================

#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_logNext(
    _env: *mut JNIEnv,
    _class: jclass,
    runtime: jlong,
    id: jlong,
) -> jint {
    crate::orcher_log_next(runtime as *const OrcherRuntime, id as u64)
}

#[no_mangle]
pub extern "system" fn Java_io_orcher_internal_NativeCore_logLevel(
    _env: *mut JNIEnv,
    _class: jclass,
    level: jint,
) -> jint {
    crate::orcher_log_level(level)
}

// ============================================================================
// Tokens from the language's function
// ============================================================================

#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_apiKeyNext(
    _env: *mut JNIEnv,
    _class: jclass,
    runtime: jlong,
    id: jlong,
) -> jint {
    crate::orcher_api_key_next(runtime as *const OrcherRuntime, id as u64)
}

#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_apiKeyAnswer(
    env: *mut JNIEnv,
    _class: jclass,
    answer: jbyteArray,
) -> jint {
    guarded(-1, || {
        let Some(answer) = bytes_in(env, answer) else {
            return -1;
        };
        let (ptr, len) = as_c(&answer);
        crate::orcher_api_key_answer(ptr, len)
    })
}

// ============================================================================
// Replaying recorded activations: the status, the answer in answer[0]
// ============================================================================

/// `orcher_replay_carries_whole_journal`.
#[no_mangle]
pub unsafe extern "system" fn Java_io_orcher_internal_NativeCore_replayCarriesWholeJournal(
    env: *mut JNIEnv,
    _class: jclass,
    recorded: jbyteArray,
    answer: jobjectArray,
) -> jlong {
    guarded(ORCHER_ERROR, || {
        let Some(recorded) = bytes_in(env, recorded) else {
            return ORCHER_ERROR;
        };
        let (ptr, len) = as_c(&recorded);
        let mut out = OrcherBytes::EMPTY;
        let status = crate::orcher_replay_carries_whole_journal(ptr, len, &mut out);
        bytes_out(env, answer, 0, out.ptr, out.len);
        status
    })
}

/// A replay call that takes two messages.
macro_rules! replay_pair {
    ($($java:ident => $c:ident),* $(,)?) => {$(
        #[no_mangle]
        pub unsafe extern "system" fn $java(
            env: *mut JNIEnv,
            _class: jclass,
            recorded: jbyteArray,
            other: jbyteArray,
            answer: jobjectArray,
        ) -> jlong {
            guarded(ORCHER_ERROR, || {
                let (Some(recorded), Some(other)) =
                    (bytes_in(env, recorded), bytes_in(env, other))
                else {
                    return ORCHER_ERROR;
                };
                let (ptr, len) = as_c(&recorded);
                let (other_ptr, other_len) = as_c(&other);
                let mut out = OrcherBytes::EMPTY;
                let status = crate::$c(ptr, len, other_ptr, other_len, &mut out);
                bytes_out(env, answer, 0, out.ptr, out.len);
                status
            })
        }
    )*};
}

replay_pair! {
    // `other` is the namespace, UTF-8.
    Java_io_orcher_internal_NativeCore_replayResolve => orcher_replay_resolve,
    // `other` is the encoded RunActivationResult.
    Java_io_orcher_internal_NativeCore_replayCheck => orcher_replay_check,
}
