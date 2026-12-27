# Shared worker host (sdk-core#29): design

Status: agreed design for #29. Evidence: inventories of the sdk-py native module (2,148-line `worker.rs`), the sdk-ts native module (1,770-line `worker.rs`) and sdk-rust's `crates/orcher-sdk/src/worker`, all on main in October 2026.

## 1. What it is, and what it is not

**The host is one worker's plumbing, written once.** It assembles core's drivers from one config, runs the worker's lifecycle, hands work to the language and takes results back, tracks running tasks (heartbeats, cancellation), runs sessions, registers and deregisters the worker, and talks to the actor service. Today three copies of this exist: the Python bridge, the TypeScript bridge, and the Rust SDK's `worker/`.

**It is not the governor.** The governor (`sdk-core/src/worker/governor`) decides *how much work the worker takes*; it stays in core, and the host uses it through the drivers. **It is not the kernel.** Resolution, step identity and determinism stay in `sdk-core/src/kernel`; the host carries their messages.

```
orcher-sdk-core
├── kernel            resolution, step ids, random
└── worker            private machinery: drivers, poll, governor
    └── host          Host: one worker — config → drivers, lifecycle, work hand-off,
                      running tasks, sessions, registration, actor service, shutdown/drain
        ▲                       ▲                        ▲
   sdk-rust (direct)      sdk-ts (Neon binding)     sdk-py (PyO3 binding)
```

The host began as its own crate, `orcher-sdk-host`, and now lives in core as `orcher_sdk_core::Host` (#31): it is the only consumer of the drivers and pollers, and inside core those can be private, so an SDK can run a worker only through the host.

**Rust uses it too.** The Rust SDK wires core's drivers itself today, so it is the third copy; the host's native API is a Rust API, and the Python and TypeScript modules become thin bindings over the same API. One implementation, three users.

## 2. Evidence: the same layer, three times, with bugs in each

Identical policy, retyped three times: poll timeouts 60/60/30 s, workflow cache 1000, `strict_determinism=false`, `protocol_version = CANCEL_REQUEST`, task `auto_heartbeat` with a 30 s interval, a 10 s driver stop timeout. None of the three uses core's `NeededDrivers`; the workflow and task drivers always start.

Bugs found in this layer (each a host responsibility the host fixes once):

| bug | py | ts | rust |
|---|---|---|---|
| worker never deregisters on shutdown | | ✗ | |
| actor driver never stopped (keeps polling, claimed operations stranded) | ✗ | ✗ | aborted |
| actor RPCs without the worker's TLS / API key / organization | partly (own interceptor) | ✗ | ✗ (new connection per operation) |
| shutdown does not drain in-flight work (results sent after the drivers stop are lost; work stays claimed until timeout) | | | ✗ |
| drivers stopped one after another, each with its own wait, so a worker's shutdown took the sum | ✗ | ✗ | ✗ |
| actor driver stops at once on shutdown, dropping results of operations already handed over (core) | ✗ | ✗ | ✗ |
| an activation that fails conversion is dropped and stays claimed until timeout | ✗ | ✗ | |
| session heartbeats never sent; sessions not closed on shutdown | | | ✗ |
| a task's own error reported as "Internal SDK error" | | | ✗ |
| workflow-activation and actor failures drop the error type the language gave | ✗ | | |
| zero pollers panics (`slot % 0`) | ✗ | | |
| identity regenerated on each call when unset | | ✗ | |
| one full slot channel blocks distribution to every slot | ✗ | ✗ | |
| `block_on` while holding the GIL; two tokio runtimes | ✗ | | |
| worker/actor errors untagged; language matches message text | | ✗ | |
| actor re-registration on `ReRegistrationRequired` | ✓ | logged only | ✓ (metadata differs) |
| dead config (poll intervals, actor concurrency, force-shutdown timeout) | | ✗ | ✗ |
| a completed session's queue polled until the worker stops, one more poller per session (core) | ✗ | ✗ | ✗ |
| a session's execution timeout never enforced | ✗ | ✗ | ✗ |
| session creation fails at once when slots are full, instead of waiting up to its creation timeout | ✗ | ✗ | |
| actor failures reported with no error code or duration (core) | ✗ | ✗ | ✗ |
| re-registration's new registration id never reaches the heartbeats | (never re-registers) | (never re-registers) | ✗ |
| actor operations' shared mode lost (`mode` compared as a string) | ✗ | | ignored |

Sessions are split three ways: Rust runs them natively; Python and TypeScript keep session logic in the language and only add or remove queues through the bridge.

## 3. Principles

1. **Pull, never callback.** The language asks the host for the next piece of work and returns its result; the host never calls into the language. This is what works the same over Rust async, a Node promise, a Python awaitable, a sidecar socket and WASM, and it is the kernel protocol's rule (one round trip, no callbacks).
2. **A pull is a credit.** The language pulls only when it has room to run something, so a pending pull is exactly the governor's unit of capacity (#33): the host claims work from the engine only against outstanding pulls. Per-slot channels and fan-out distributors go away, and with them the hoarding (claimed work buffered behind a busy language) and the one-full-slot-blocks-all bug.
3. **Messages at the edge are the protocol's.** Workflow activations cross as the kernel protocol's `RunActivation` / `RunActivationResult` (protobuf bytes over FFI, structs in Rust). Tasks and actor operations, which the kernel protocol leaves out in v1, cross as host messages defined the same way (protobuf, §5), so the boundary is binary everywhere (#37) and a sidecar carries the same bytes.
4. **One config, one set of defaults.** The host owns every default listed in §2, the stable identity (generated once), TLS normalization, credentials for every connection it opens, and registration metadata (the binding supplies the SDK name and version).
5. **Nothing claimed is stranded.** Every piece of work the host takes is either handed to the language, completed, failed, or released back to the engine at once (conversion failure, shutdown), never left to a claim timeout.

## 4. The host API (one API for every language, Rust's included)

Work crosses as encoded kernel and host messages; each SDK decodes and encodes them with generated code of its own, at the protocol version it implements. The public API names no generated type (`scripts/check-public-surface.py`), so a new `orcher-proto` in core changes nothing an SDK compiles against.

```rust
let host = Host::start(HostConfig { … }, Registrations { workflow_types, task_types, actor_types }).await?;
// decides drivers with NeededDrivers; refuses to start when nothing is registered
let work = host.encoded();

work.next_activation().await -> Option<Vec<u8>>                // a RunActivation; None: draining, no more
work.complete_activation(&RunActivationResult bytes).await?

work.next_task().await      -> Option<Vec<u8>>                  // a TaskAssignment
work.heartbeat(&TaskHeartbeat bytes) -> Vec<u8>                 // a HeartbeatAnswer { cancel_requested }
work.task_cancelled(&token).await -> bool                       // true: cancel; false: already reported
work.complete_task(&TaskOutcome bytes).await?                   // value | Failure (type, non-retryable)

work.next_actor_operation().await -> Option<Vec<u8>>            // an ActorOperation
work.complete_actor_operation(&ActorResult bytes).await?        // value | Failure (type kept as the error code)
host.get_actor_state(&scope, key) / set_actor_state(…, expected_version) / delete_actor_state / actor_state_keys
                                                                // on the host's channel, with the worker's credentials

work.report_pressure(&Pressure bytes)?                          // { loop_delay_ms, queue_depth }: the language's signal for the pressure gate
host.metrics() -> WorkerMetrics

host.shutdown().await                                           // §6; the grace is HostConfig::shutdown_grace
```

- Sessions are the host's: the built-in create/complete session tasks are handled inside the host, never surfaced to the language; a task on a session queue reaches the language like any other task. A creation waits for a slot up to its creation timeout (less a margin, then fails with type `ResourceExhausted`); a session ends on its completion, its workflow ending (every `session_check_interval`, 10 s by default, the worker asks the engine with `CheckRuns` which of its sessions' runs are no longer open; an engine without it, `UNIMPLEMENTED`, is asked once and its sessions last until their timeout; a later run of the workflow seen on the session queue, a reset or retried one, carries its sessions on), its execution timeout, or the worker stopping; its queue is polled from its creation to its end. The wire stays the one the SDKs' workflow code already speaks (`SessionInfo` JSON with `state: "Open"`, which the Rust SDK decodes strictly and the others ignore). Two session options are accepted but not enforced, because nothing can enforce them yet: `heartbeat_interval` (the engine has no session liveness to report to) and `max_concurrent_tasks` (all of a worker's sessions share one queue).
- Actors are registered by the host from `Registrations::with_actor_handlers` (each operation exclusive or shared), before the actor driver polls; an actor type with no operation is refused at start. When the actor service asks for the handlers again, the host registers them again and the driver's heartbeats and polls name the new registration. On shutdown the driver ends its registration (`DeregisterHandlers`), so the actor service ends its open polls and hands it nothing more; what those polls brought is still handed over and answered within the shutdown grace. An engine that cannot end a registration is stopped as before. Every actor-service call (registration, polls, completions, heartbeats, state) carries the worker's TLS, API key and organization, and all but completions name the worker's namespace: actors, their state and registrations belong to one namespace, as workflows and tasks do.
- Pressure (#39): with `HostConfig::with_pressure_limits` set, the host stops claiming new work while the worker is over a limit: the process's CPU share or resident memory, which core samples every second, or the language runtime's event-loop delay or queue depth, which the SDK reports (about once a second; a report counts for ten). Work in hand, its results and heartbeats go on; claiming resumes once every signal is under 80% of its limit. No limit is set by default. Pressure only decides whether to claim more, never how a run or task goes.
- Transport: with `HostConfig::with_transport(Transport::Stream)` the host opens one worker session (`WorkerSession.Open`, orcher-proto 0.34) instead of long-polling for workflow activations and tasks; polling (`Transport::Poll`) stays the default and stays supported. The driver's first poller grants the engine exactly the credits it holds from the work budget, so the worker holds no more work on the stream than on polls, and the engine never pushes more than was granted; credit not used is withdrawn when the source goes. The session is the worker's registration (no `RegisterWorker`), carries the worker's load, and is reopened when it ends, naming the session it had: within the engine's resume window the new stream keeps that session's claims and what it pushed is still handed out, and past it what was pushed and not taken is dropped. Credit is granted afresh on every stream, and the runs held are restated whole. On shutdown, tasks pushed and never taken are handed back (`ReleaseTask`) without spending an attempt. The host polls instead, for the life of the process, when the engine does not serve sessions (`UNIMPLEMENTED`) or three opens in a row fail or end within ten seconds, and then registers the worker as a polling worker does. While the session is open, what the worker reports goes on it too: workflow completions, failures, releases, verdicts and checkpoints, task completions, failures and heartbeats, and stream appends, each answered by its request id and retried as the unary call would be. A report whose stream ends before its answer is sent again, as the unary call when no stream is open, and one the engine answers `UNIMPLEMENTED` goes as the unary call for the rest of that stream. The engine's cancel message stops a running task at once, without waiting for its next heartbeat, and its evict message drops the journals kept for runs it no longer routes here; wake messages are ignored, since the worker grants credit whenever it has room. Actor operations come on the session too: its hello registers the actor handlers (no `RegisterHandlers`, heartbeats or `DeregisterHandlers` while it serves), operations are pushed against the actor driver's credit, state calls and completions go on it with the service id left to the session, and operations pushed and never started are handed back on shutdown (`ReleaseActorOperation`). Once the worker polls instead, the handlers are registered the polling way. a pressure gate that closes stops new grants but does not withdraw credit already granted (at most one batch).
- A C interface (`capi/`, `liborcher_core`) offers the same encoded API to languages that load core as a library instead of linking it (Go through purego): options cross as `orcher.host.v1.HostOptions`/`ConnectOptions`, finished requests are taken from a completion queue (`orcher_wait`), so the host still never calls into the language. Prebuilt libraries are attached to each release. See `capi/README.md`.
- Errors cross with core's `ErrorCode` (#61), never as text the language parses.
- `next_*` returning `None` is the only end-of-work signal; there is no 30-second empty wake-up (the bindings cancel a pending pull instead).

## 5. Host messages for tasks and actors

A small protobuf package beside the kernel protocol, `orcher.host.v1` (in protos), carrying what crosses for work the kernel protocol does not cover: `TaskAssignment` (token, task type, run, input payloads, attempt, timeouts), `TaskOutcome` (value or failure), `HeartbeatAnswer`, `ActorOperation` / `ActorResult`. Kept out of `orcher.kernel.v1` so the kernel protocol stays the semantic contract, as agreed; carried the same way.

## 6. Shutdown and drain, once

1. Stop claiming: every driver is told at once and stops polling; work a poll already brought back is still handed over, and pulls stay open for it.
2. The language finishes and reports what it holds within the shutdown grace (`HostConfig::shutdown_grace`, default 10 s). It is configuration, not a `shutdown` argument, because the drivers are built with it: they keep sending results for the grace plus a release margin.
3. When the grace ends, workflow activations still held are handed back to the engine (released, not failed) for another worker to run at once. Tasks and actor operations still running are asked to cancel and stop being heartbeated; the engine has no way to take them back early, so they wait out their timeouts and are retried. Failing them instead would spend a retry attempt, and fail a workflow whose policy allows one.
4. The drivers stop (aborted if past the grace, the margin and a short stop timeout); `next_*` return `None`.
5. Close sessions; deregister the worker (bounded wait).

## 7. Rollout

Each SDK switches in one release, with no period where its old wiring and the host both run.

1. **Host crate** in the sdk-core workspace, with protos `orcher.host.v1`. Tested against a live engine and the recorded corpus; the bugs in §2 each get a test.
2. **sdk-rust** switches first (no FFI): deletes its driver wiring, keeps its macros, contexts and handler model. Gate: its suite, the contract suite, the corpus, the benchmark.
3. **sdk-ts**, then **sdk-py**: their native modules become bindings over the host (target: a few hundred lines each, from ~1,800 and ~2,100), and switching to the host is also when each adopts the kernel protocol for workflows (§3.3), so they migrate once, not twice.
4. Then the governor work (#33, #39, #40) lands in core and reaches every SDK through the host.

## 8. Decisions

1. **Rust uses the host**: otherwise the Rust copy stays and drifts.
2. **Pull-based API, a pull is a credit**: it is the only shape that works across every deployment, and it removes the hoarding and fan-out bugs.
3. **Host messages as a separate `orcher.host.v1` package** rather than adding tasks and actors to the kernel protocol.
4. **Sessions move into the host** for all three SDKs: Python and TypeScript stop implementing session semantics.
5. **Migrate to the host and the kernel protocol in one step per SDK**, rather than two migrations.
6. **Released with core**: the host and core change together. It started as a crate in the sdk-core workspace and was folded into core itself (#31).
