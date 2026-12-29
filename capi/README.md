# orcher_core: the C interface

A C interface over orcher-sdk-core, for language SDKs that load core as a
library instead of linking it: Go loads it with purego (no C compiler,
cross-compiling still works), and Java loads the same library through JNI. The
language runs workflow, task and actor code; core does everything else:
connecting, polling or the worker stream, the governor, replay.

The contract is [`include/orcher_core.h`](include/orcher_core.h).

## Shape

- **Bytes only.** The host's work crosses as `orcher.kernel.v1` and
  `orcher.host.v1` messages (the same bytes the Python and TypeScript SDKs
  exchange with core), client calls as `orcher.client.v1`, options as
  `orcher.host.v1.HostOptions` and `ConnectOptions`, and errors as an
  encoded `orcher.client.v1.ClientError` with its `ErrorCode`. No C struct
  carries an option, so an option added later changes no signature.
- **No upcalls.** The library never calls into the language. A call that
  can wait takes a request id the language picks and returns at once. One
  language thread takes finished requests in batches with `orcher_wait`.
  Each request id completes exactly once: `ORCHER_OK`, `ORCHER_ENDED` (a
  pull whose worker stopped), `ORCHER_CANCELLED` (`orcher_cancel`), or
  `ORCHER_ERROR`. A panic inside the library completes its request as
  `ORCHER_ERROR`.
- **Calls that never wait** (`orcher_host_heartbeat`, `_checkpoint_activation`,
  `_release_run`, `_report_pressure`, `_wire_metrics`) answer at once.
- **Wire metrics.** `orcher_host_wire_metrics` copies out what the worker's
  calls to the engine have done (calls, latency buckets, outcomes and
  retries by RPC method, and the work handed to the language) as an
  `orcher.host.v1.WireMetrics`, for the language to report through its own
  metrics library. It still answers after shutdown, until the host is freed.
- **Logs.** Core logs through tracing, which a language loading the
  library would never see. The first runtime installs a subscriber that
  keeps core's own events (warn and above until `orcher_log_level` says
  otherwise) in a process-wide queue of 1,024, dropping the oldest when
  full. The language keeps one `orcher_log_next` pull running and writes
  each `orcher.host.v1.LogRecord` it completes with through its own logging.
  Records carry ids and messages, never payloads or tokens.
- **Memory.** Bytes the library hands out belong to the language until it
  passes them to `orcher_bytes_free`. Empty bytes are always `NULL`/0,
  never a dangling pointer a garbage collector could trip on. Bytes passed
  in are copied before the call returns.
- **Versioning.** `orcher_abi_version()` must equal the header's
  `ORCHER_ABI_VERSION`. A new function keeps the version; a changed
  signature or meaning raises it.

## Java

Java 21 has no stable way to call C functions, so the library also exports
JNI functions for the Java SDK's `io.orcher.internal.NativeCore`
([`src/jni.rs`](src/jni.rs)), one per C function, with the same meaning.
Handles are `long`, messages `byte[]` (null for none). `poll` is
`orcher_wait`: it fills arrays the caller passes in and returns how many it
filled. The calls that never wait write their answer to the first place of a
`byte[][]`. Every byte the library hands out is copied into a Java array and
freed before the call returns, the library never calls into Java, and a
panic ends the call with an error instead of reaching the JVM.
[`tests/java`](tests/java) declares the class exactly as the Java SDK does,
and CI loads the library from Java on Linux, macOS and Windows.

## Builds

Each sdk-core release attaches `orcher_core-<target>.tar.gz` (the library,
the header and the license) and its `.sha256`, built by
`.github/workflows/c-libraries.yml`:

| Target | Library | Notes |
| --- | --- | --- |
| `x86_64-unknown-linux-gnu`, `aarch64-unknown-linux-gnu` | `liborcher_core.so` | glibc 2.17 and later; libgcc linked in, so it loads on distroless images |
| `x86_64-unknown-linux-musl`, `aarch64-unknown-linux-musl` | `liborcher_core.so` | Alpine; needs musl's libc at run time |
| `x86_64-apple-darwin`, `aarch64-apple-darwin` | `liborcher_core.dylib` | |
| `x86_64-pc-windows-msvc`, `aarch64-pc-windows-msvc` | `orcher_core.dll` | |

The library needs the C library at run time, so a program loading it can't
run on a `scratch` image.

To build one yourself: `cargo build -p orcher-core-c --profile release-c`.
The Linux builds use `cargo zigbuild` to target glibc 2.17; see the workflow.
