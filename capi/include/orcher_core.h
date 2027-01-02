/*
 * orcher_core: a C interface over orcher-sdk-core, for language SDKs that
 * load it as a library. See capi/README.md in the sdk-core repository.
 *
 * Everything crosses as protocol messages' bytes (orcher-proto): the host's
 * work as orcher.kernel.v1 and orcher.host.v1 messages, client calls as
 * orcher.client.v1, options as orcher.host.v1.HostOptions and
 * ConnectOptions, and errors as an encoded orcher.client.v1.ClientError.
 *
 * The library never calls into the language. A call that can wait takes a
 * request id the language chose and returns at once; the language takes
 * finished requests with orcher_wait. Each request id completes exactly
 * once.
 *
 * Bytes the library hands out are the language's until it passes them to
 * orcher_bytes_free; empty bytes are always ptr NULL, len 0. Bytes the
 * language passes in are copied before the call returns.
 */
#ifndef ORCHER_CORE_H
#define ORCHER_CORE_H

#include <stddef.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

/* The interface version this header describes; compare with
 * orcher_abi_version() before calling anything else. */
#define ORCHER_ABI_VERSION 1

/* Statuses. */
#define ORCHER_OK 0         /* finished; ptr/len hold the answer, if any */
#define ORCHER_ENDED 1      /* a pull ended: the worker stopped */
#define ORCHER_CANCELLED 2  /* cancelled with orcher_cancel */
#define ORCHER_ERROR (-1)   /* failed; ptr/len hold an encoded ClientError */

typedef struct OrcherRuntime OrcherRuntime;
typedef struct OrcherHost OrcherHost;
typedef struct OrcherClient OrcherClient;

/* A finished request. */
typedef struct OrcherDone {
  uint64_t id;
  int64_t status;
  uint8_t *ptr;
  size_t len;
  /* orcher_host_start: the host started; NULL otherwise. */
  OrcherHost *handle;
} OrcherDone;

/* Bytes the library hands out. */
typedef struct OrcherBytes {
  uint8_t *ptr;
  size_t len;
} OrcherBytes;

uint32_t orcher_abi_version(void);
void orcher_bytes_free(uint8_t *ptr, size_t len); /* accepts NULL */

/* The runtime: core's threads, and the queue of finished requests.
 * worker_threads 0 is one per CPU. NULL if it could not start. */
OrcherRuntime *orcher_runtime_new(uint32_t worker_threads);
/* Ends running requests without completing them, frees finished ones not
 * yet taken, and wakes orcher_wait (which returns 0). Returns once no
 * thread is in orcher_wait. Free hosts and clients first. */
void orcher_runtime_free(OrcherRuntime *runtime);
/* Waits up to timeout_ms, then writes at most cap finished requests to out,
 * oldest first. Returns how many it wrote. */
size_t orcher_wait(const OrcherRuntime *runtime, OrcherDone *out, size_t cap,
                   uint64_t timeout_ms);
/* Cancels a running request: it completes ORCHER_CANCELLED. For pulls. */
void orcher_cancel(const OrcherRuntime *runtime, uint64_t id);

/* Calls that wait return -1 for a NULL runtime, host or client (nothing is
 * queued then) and 0 once the request is queued. */

/* HostOptions bytes; completes with the host in OrcherDone.handle. */
int32_t orcher_host_start(const OrcherRuntime *runtime, uint64_t id,
                          const uint8_t *options, size_t options_len);
/* Frees the handle; does not stop the worker (shut it down first). */
void orcher_host_free(OrcherHost *host);
int32_t orcher_host_shutdown(const OrcherHost *host, uint64_t id);

/* Pulls: complete ORCHER_OK with the work, or ORCHER_ENDED. */
int32_t orcher_host_next_activation(const OrcherHost *host, uint64_t id); /* RunActivation */
int32_t orcher_host_next_task(const OrcherHost *host, uint64_t id); /* TaskAssignment */
int32_t orcher_host_next_actor_operation(const OrcherHost *host, uint64_t id); /* ActorOperation */

/* Results handed back. */
int32_t orcher_host_complete_activation(const OrcherHost *host, uint64_t id,
                                        const uint8_t *result, size_t len); /* RunActivationResult */
int32_t orcher_host_complete_task(const OrcherHost *host, uint64_t id,
                                  const uint8_t *outcome, size_t len); /* TaskOutcome */
int32_t orcher_host_complete_actor_operation(const OrcherHost *host, uint64_t id,
                                             const uint8_t *result, size_t len); /* ActorResult */
/* Completes with one byte: 1 once the task is asked to cancel, 0 once its
 * outcome is reported. */
int32_t orcher_host_task_cancelled(const OrcherHost *host, uint64_t id,
                                   const uint8_t *token, size_t len);
int32_t orcher_host_append_stream(const OrcherHost *host, uint64_t id,
                                  const uint8_t *append, size_t len); /* StreamAppend -> StreamAppended */

/* Actor state. */
int32_t orcher_host_get_state(const OrcherHost *host, uint64_t id,
                              const uint8_t *call, size_t len); /* GetState -> StateEntry */
int32_t orcher_host_set_state(const OrcherHost *host, uint64_t id,
                              const uint8_t *call, size_t len); /* SetState -> StateWritten */
int32_t orcher_host_delete_state(const OrcherHost *host, uint64_t id,
                                 const uint8_t *call, size_t len); /* DeleteState -> StateDeleted */
int32_t orcher_host_list_state_keys(const OrcherHost *host, uint64_t id,
                                    const uint8_t *call, size_t len); /* ListStateKeys -> StateKeys */

/* Calls that never wait: return a status at once, with bytes in out (an
 * encoded ClientError on ORCHER_ERROR). out may be NULL. */
int64_t orcher_host_heartbeat(const OrcherHost *host, const uint8_t *heartbeat,
                              size_t len, OrcherBytes *out); /* TaskHeartbeat -> HeartbeatAnswer */
int64_t orcher_host_checkpoint_activation(const OrcherHost *host, const uint8_t *progress,
                                          size_t len, OrcherBytes *out); /* RunActivationResult */
int64_t orcher_host_release_run(const OrcherHost *host, const uint8_t *run_id,
                                size_t len, OrcherBytes *out); /* UTF-8 run id */
int64_t orcher_host_report_pressure(const OrcherHost *host, const uint8_t *pressure,
                                    size_t len, OrcherBytes *out); /* kernel Pressure */
/* What the worker's calls to the engine have done so far: out is an encoded
 * orcher.host.v1.WireMetrics. Counts only grow. Answers until the host is
 * freed, after orcher_host_shutdown too. */
int64_t orcher_host_wire_metrics(const OrcherHost *host, OrcherBytes *out);

/* Core's log records, which tracing would otherwise drop in a language that
 * loads this library. Process-wide: one queue of 1,024 records, the oldest
 * dropped when full (LogRecord.dropped_before counts them).
 * orcher_log_next completes ORCHER_OK with an encoded
 * orcher.host.v1.LogRecord once there is one; keep one pull running and
 * re-issue it after each record. Only core's own targets are kept. */
int32_t orcher_log_next(const OrcherRuntime *runtime, uint64_t id);
/* The least severe level kept, as an orcher.host.v1.LogLevel number (1 trace
 * to 5 error), or 0 for none; 4 (warn) until set. Returns the level before,
 * or -1 for a number that is no level. */
int32_t orcher_log_level(int32_t level);

/* Tokens from a function of the language, for a connection whose
 * ConnectOptions.api_key_provider names it. Process-wide, like the log
 * records: orcher_api_key_next completes ORCHER_OK with an encoded
 * orcher.host.v1.ApiKeyRequest when core needs a token; keep one pull running
 * and re-issue it after each request. Answer each request with an encoded
 * orcher.host.v1.ApiKeyAnswer naming its request_id, within 10 seconds; a
 * later answer is dropped. orcher_api_key_answer copies the bytes and returns
 * 0, or -1 for bytes that are no answer. */
int32_t orcher_api_key_next(const OrcherRuntime *runtime, uint64_t id);
int32_t orcher_api_key_answer(const uint8_t *answer, size_t len);

/* The client. Connects on its first call. */
int64_t orcher_client_connect(const OrcherRuntime *runtime, const uint8_t *options,
                              size_t len, OrcherClient **client,
                              OrcherBytes *error); /* ConnectOptions */
void orcher_client_free(OrcherClient *client);
/* ClientCall; completes ORCHER_OK with a ClientAnswer, which carries the
 * call's own error. */
int32_t orcher_client_call(const OrcherClient *client, uint64_t id,
                           const uint8_t *call, size_t len);

/* Replaying recorded activations (encoded
 * orcher.v1.PollWorkflowExecutionResponse) in a test. These never wait and
 * need no runtime. Each returns ORCHER_OK with its answer in out, or
 * ORCHER_ERROR with an encoded ClientError there. */

/* out is one byte: 1 when the activation carries its run's whole journal (a
 * replay can start from it), 0 when it does not. */
int64_t orcher_replay_carries_whole_journal(const uint8_t *recorded, size_t len,
                                            OrcherBytes *out);
/* out is the encoded orcher.kernel.v1.RunActivation the language is given.
 * ns is the worker's namespace, UTF-8. */
int64_t orcher_replay_resolve(const uint8_t *recorded, size_t len,
                              const uint8_t *ns, size_t ns_len,
                              OrcherBytes *out);
/* Checks an encoded orcher.kernel.v1.RunActivationResult against the history.
 * out is an encoded orcher.host.v1.ReplayCheck, with no violations when the
 * answer replays it. */
int64_t orcher_replay_check(const uint8_t *recorded, size_t len,
                            const uint8_t *result, size_t result_len,
                            OrcherBytes *out);

#ifdef __cplusplus
}
#endif

#endif /* ORCHER_CORE_H */
