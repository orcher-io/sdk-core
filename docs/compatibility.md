# Compatibility

What sdk-core keeps working with, and for how long. It follows the Orcher
stability plan: the engine accepts SDK releases from the last 12 months, and
each SDK release works with the engine's current minor and the two before it.
sdk-core itself stays internal: only the language SDKs depend on it, so these
promises are made through them.

sdk-core sits between two protocols and also reads history written by older
releases. Each has its own rule.

```text
engine ──orcher.v1 (gRPC)──► sdk-core ──orcher.kernel.v1 / orcher.host.v1──► language SDK
                                 │                 (in process, or the C interface)
                                 └── reads history written by older SDK and engine releases
```

## The engine's API (`orcher.v1`)

- An sdk-core release works with every engine release from the newest one at
  the time it is released back to the third minor before it (with engine 1.4
  current: 1.2, 1.3 and 1.4). Before engine 1.0, features arrive in patch
  releases, so the oldest engine for each feature is listed below.
- A call an older engine does not know (`UNIMPLEMENTED`, or HTTP 404 through a
  proxy) is never an error on its own. sdk-core falls back to what that engine
  has: polling where there is no worker session, one activation or task per
  poll where batches are unknown, one heartbeat per call, a message sent as
  its own call where the worker session does not take it. A feature with no
  fallback fails only the call that needs it.
- What a worker can handle is reported, never assumed: the worker protocol
  version (`WorkerCapabilities.protocol_version`, see `worker_protocol` in
  the crate docs) is sent when it registers and on each workflow completion,
  so an engine asks nothing of a worker that the worker did not report. A
  version stays defined once released; new behaviour gets a new number.

| Needs at least | Feature |
| --- | --- |
| engine 0.5.0 | worker registration and shutdown notice |
| engine 0.7.11 | everything else in the Go and Java SDKs' contract suites (tested) |
| engine 0.7.12 | `RecordPatch` (patched workflow changes); on 0.7.11 a run that records one is retried and never finishes |
| engine 0.7.15 | run and actor streams, external payload storage, per-task rate limits, task usage and cost |

## The language SDKs (`orcher.kernel.v1`, `orcher.host.v1`, the C interface)

- The kernel and host protocols only gain fields and messages within `v1`.
  A field is never renumbered, retyped or reused; a removed field is marked
  reserved. An SDK built against an older `orcher-proto` reads and writes
  messages a newer sdk-core understands, and the reverse
  (`scripts/check-proto-literals.py` keeps core's own code ready for new
  fields).
- A change that `v1` cannot carry is a new package (`orcher.kernel.v2`).
  sdk-core then speaks both for at least 12 months after the first release
  with `v2`, so every SDK release in the engine's window keeps working.
- The C interface reports its version with `orcher_abi_version()` (now 1).
  Functions are only added within a version. A change to an existing
  function's signature or meaning is a new version, and the previous
  version's functions stay exported for 12 months.
- Breaking changes to the Rust API are listed in
  [CHANGELOG.md](../CHANGELOG.md) and [UPGRADING.md](../UPGRADING.md), and
  released as a new minor until 1.0. The Python, TypeScript, Go and Java SDKs
  pin the sdk-core version they ship.

## Recorded history

A run open during an upgrade is replayed by the new kernel from history the
old SDK and engine wrote. The replay corpus
([verify/corpus](../verify/corpus/README.md)) keeps one frozen snapshot per
released SDK and engine pair, recorded weekly, and CI resolves and replays
every snapshot on each change. A change that would read any of them
differently fails before it is released. A snapshot is removed only once its
SDK release is older than the 12-month window.
