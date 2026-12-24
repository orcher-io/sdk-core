# Benchmark suite

An on-demand suite that measures what a worker built on this checkout's
`orcher-sdk-core`, and the engine it talks to, spend on
a fixed set of workloads. It exists so that each kernel and governor change
(the worker cache #36, capacity-aware polling #33, batched heartbeats #35,
binary encoding #37, a shared connection #38) lands with before and after
numbers (#41).

It measures resources, not speed: Postgres work from `pg_stat_statements`
and the table statistics, RPCs counted on the wire, and the worker's CPU
time and allocations. Wall-clock time is recorded only to compute rates; a
laptop's timings are not compared. Every scenario reports its success rate
next to its numbers, and a scenario where not every run succeeded says so in
the summary.

It is not run in CI: it needs Docker and takes a while. CI builds it and runs
its unit tests (it is a workspace member, `publish = false`), so it keeps up
with the core and host APIs it uses.

## Running it

```bash
bench/run.sh my-change                       # every scenario, engine :latest
bench/run.sh my-change --only sequential-100,heartbeat-100
bench/run.sh my-change --engine-version 0.5.5
bench/run.sh my-change --engine-image orcher-local/engine:abc1234   # an unreleased engine build
bench/run.sh my-change --only throughput-1,throughput-10   # sustained load: runs/s, latency
bench/run.sh my-change --only scaling-1,scaling-2,scaling-4   # runs/s on 1, 2 and 4 worker processes
bench/run.sh my-change --only scaling-1,scaling-2 --worker python   # the same for an SDK
bench/run.sh my-change --only throughput-10 --in-flight 50,100,200,400 --secs 60 \
  --worker-processes 4 --stop-at-p99-ms 1000   # raise the load step by step
bench/run.sh my-change-shared --upstream shared   # see "#38" below
bench/compare.sh bench/results/baseline-2026-10-18.json bench/results/my-change.json
```

On a hosted runner, which is quieter and more repeatable than a laptop
shared with other work, run the `Benchmark` workflow
(`.github/workflows/bench.yml`) from the Actions tab or with
`gh workflow run bench.yml -f label=my-change [-f only=a,b] [-f engine_version=0.5.5]`;
the results are the run's artifact. The committed baseline was made this
way; compare it only with runs made on the same kind of runner.

To measure an engine change before it is released, build its image locally and pass it with `--engine-image`; it is used as it is, never pulled, and its version and revision labels are recorded like a release's.

`run.sh` needs `docker`, `curl` and `cargo`. It starts Postgres 17 with
`pg_stat_statements` and the engine image
`ghcr.io/orcher-io/orcher:<version>` (default `latest`, the latest release)
on a Docker network of their own, publishes them on free localhost ports,
gives the engine every database setting explicitly, and removes the
containers, their volumes and the network when it ends, however it ends. It
never touches a database or engine already running on the machine. It then
builds `orcher-bench` in release mode from this checkout and writes
`bench/results/<label>.json` (everything measured) and
`bench/results/<label>.md` (a summary), after every scenario, so a run
stopped half-way keeps what it measured.

`orcher-bench list` names every scenario. Set `RUST_LOG` (for example `RUST_LOG=orcher_sdk_core=warn`) to see the measured workers' logs on stderr. Set `BENCH_ENGINE_ENV` to space-separated `NAME=VALUE` engine settings (for example `ORCHER_JOURNAL_HOLDER_HOLD_MS=0`) to measure one; they are recorded in the results as `engine_env`, so compare only runs made with the same. Set `BENCH_ENGINE_LOG_LEVEL` (default `warn`; for example `info,orcher_dispatch=info`) for a more detailed engine log in `bench/results/LABEL.engine.log`, to trace a slow run through the engine; more logging slows the engine, so compare only runs logged alike. A full run takes from tens of
minutes to a few hours depending on the machine, most of it in
`sequential-1000` and `fanout-10000`, whose cost is the point.

To compare a change, run the suite on main and on the change, on the same
machine and engine version, and compare the two files. Keep machine load
low: `load_average_at_start` is recorded in each result. Results are
counts, so they are much steadier than timings, but an overloaded engine
times out claims and polls, and retries change the counts; check
`rpc_errors` and the success rate before reading a difference.

## Transports

`--transport stream` runs the Rust worker on the worker session's stream
(`WorkerSession.Open`), where the engine pushes work and the worker reports on
the stream, instead of long-polling; it needs an engine started with
`ORCHER_WORKER_SESSIONS_ENABLED=true` (`BENCH_ENGINE_ENV` passes it to
`run.sh`'s engine). The proxy passes the stream through and counts it as one
`Open` call with its bytes each way; it does not decode the work pushed on it,
so the poll-derived columns (bytes and journal entries per activation, RPCs per
activation) read 0, and the worker's own counts, CPU and the Postgres columns
are what compare. The default, `poll`, is what every run before it measured.

```bash
BENCH_ENGINE_ENV=ORCHER_WORKER_SESSIONS_ENABLED=true bench/run.sh poll-label --only throughput-10
BENCH_ENGINE_ENV=ORCHER_WORKER_SESSIONS_ENABLED=true bench/run.sh stream-label --only throughput-10 --transport stream
bench/compare.sh bench/results/poll-label.json bench/results/stream-label.json
```

## Python and TypeScript workers

`--worker python` or `--worker typescript` runs the same scenarios on a worker
written against that SDK's public API (`bench/workers/`), instead of this
checkout's core driven directly. The workflow `bench.program` and the task
`bench.task` do what the Rust worker's do, through `execute_task`/`executeTask`,
`sleep`, `wait_for_event`/`waitForEvent` and the task's heartbeat, so the
difference between the three is what each language's SDK, native module and
runtime add on top of core.

```bash
python3 -m venv /tmp/bench-py && /tmp/bench-py/bin/pip install -r bench/workers/python/requirements.txt
BENCH_PYTHON=/tmp/bench-py/bin/python bench/run.sh py-label --worker python
npm ci --prefix bench/workers/typescript
bench/run.sh ts-label --worker typescript          # BENCH_NODE names node if needed
gh workflow run bench.yml -f label=py-label -f worker=python
```

The SDK versions are pinned (`bench/workers/python/requirements.txt`,
`bench/workers/typescript/package-lock.json`); a run records the one it
measured as `worker_sdk`, and the worker as `worker`.

What differs from the Rust worker:

- Activations are counted at the proxy: an SDK does not say how many it ran.
  Tasks, heartbeats and ended runs are the worker's own counts.
- The worker reports its CPU time and peak resident memory
  (`worker_max_rss_bytes`), not allocations, its live heap or tokio tasks:
  those metrics are left out of its results rather than shown as 0.
- Scenarios that send their tasks to a queue of their own (`heartbeat-*`,
  `footprint-task-worker`) are not run: neither SDK's workflow API chooses a
  task's queue.

## How it measures

```
orcher-bench suite ──client──────────────────────────────► engine ──► Postgres 17
     │                                                       ▲        (pg_stat_statements,
     │ spawns, drives over stdin/stdout                      │         pg_stat_user_tables)
     ▼                                                       │
orcher-bench worker ──gRPC──► counting proxy (in the suite) ─┘
 (this checkout's host,
  workloads as its "language")
```

- **The worker** is a separate process running `orcher_sdk_core::Host` with
  the workloads' code as its language, exactly as a language SDK uses the
  host: it pulls activations (`RunActivation`) and answers with the kernel
  protocol's commands, and pulls tasks and reports their outcomes. Being its
  own process, its CPU time (`getrusage`), allocations (a counting global
  allocator) and memory are the worker's alone. A change to the kernel,
  host, drivers or governor is therefore what the worker numbers measure.
  The workflow code replays from the start on every activation (kernel
  protocol v1, §4) and supplies `KERNEL_V1` step ids (`task-3`, `timer-4`).
- **The proxy** sits between the worker and the engine and reads every RPC
  whole: per method it counts calls, bytes each way and non-OK statuses, and
  from the responses the activations and tasks claimed (eager tasks
  included) and the journal entries each activation carried. It also counts
  the worker's connections and RPCs in flight. Every RPC the worker makes is
  unary, so nothing is streamed.
- **Postgres** statistics are reset once the worker has registered and read
  when the workload ends. Statements are grouped into classes by verb and
  first table (`select workflow_execution_journal`), which survives the
  engine's SQL changing; the eight costliest statements are kept with their
  text. A statement that starts with a `WITH` is classed by the first verb
  in it.
- **Sampling**: five times a second the suite asks the worker for its
  counters, to find the work claimed from the engine but not yet handed to
  the language, and the peaks of heap and tokio tasks. The sampling's own
  cost is a few allocations per sample in the worker.

Each scenario runs on a fresh task queue with a fresh worker (100
workflow and 100 task slots, 4 pollers each: the host's defaults), against
one engine and database for the whole run, in a fixed order.

## The idle phase

A worker's first seconds are not idle. A runtime with a garbage collector
spends them collecting what loading the program left behind: the
TypeScript worker spends several milliseconds of CPU a second on V8's
collections for its first ten seconds or so, and almost nothing after.
That is a one-off start-up cost, not a cost of waiting, so the idle phase
does not start until the worker has settled:

1. **Warm-up.** From 1 s after the worker is up, its CPU rate is read
   over windows of 5 s. It has settled when the last three agree: their
   rates are within 250 µs/s of each other, or within 10% of the highest,
   whichever is larger. The warm-up ends there, or after 60 s, settled or
   not; a worker that did not settle is recorded as `startup.settled:
   false`, and the summary says its idle numbers include start-up. The
   worker's CPU from ready to the end of the warm-up is `startup_cpu_ms`,
   and each window's rate is in the results (`startup.warmup_cpu_us_per_s`).
2. **Idle windows.** The Postgres statistics are reset, then the worker is
   measured over six consecutive windows of 10 s (`idle_windows`, with each
   window's CPU time, resident set, live heap and tokio tasks). The idle
   metrics are the six together.
3. **Leak check.** A value that rises in at least four of the five steps
   between windows, and whose last window is above its first by more than a
   floor, is climbing: the CPU rate by at least 200 µs/s and a doubling, the
   resident set by 2 MiB and 5%, the live heap by 256 KiB and 5%, tokio
   tasks by 8. Noise rises and falls; a leak rises. What climbed is listed
   as `idle_climbing`, the scenario is listed under "Not clean" in the
   summary, and the suite exits 1 once every scenario has run and the
   results are written.

## Workloads

| scenario | what runs | what it is for |
|---|---|---|
| `idle` | a worker with a workflow and a task type registered, nothing to do: settled after start-up (see "The idle phase"), then 60 s in six windows of 10 s | the cost of waiting: polls, heartbeats, CPU, memory, tokio tasks, connections; start-up cost apart; a leak, as cost that climbs window after window |
| `sequential-10/100/300/1000` | one run of n no-op tasks in sequence | the O(n²) journal reads: every activation reads and ships the whole journal (#36) |
| `payload-1k/10k/100k/1m` | one run of 5 tasks in sequence, each returning a result of that size | boundary encoding and payload shipping per activation (#37) |
| `timers` | 20 runs of 10 timers of 1 s in sequence | timer-heavy runs: activations with no task. The timers are 1 s, not shorter: on engines up to 0.5.5, a timer shorter than the engine's delay in storing it failed the completion |
| `events` | 20 runs each waiting for 20 events in sequence; an event is sent to each run every 50 ms until it ends | event-heavy runs. How many events one activation picks up depends on timing, so `events_sent` is recorded; events are sent until the run ends so results stay comparable with earlier ones (sending each once also completes every run: no stall on 0.5.5 or later) |
| `fanout-1000`, `fanout-10000` | one run issuing n no-op tasks at once and waiting for all | one run's activations as its tasks complete; eager dispatch; claims in bulk (#33) |
| `concurrent-100x10` | 100 runs at once of 10 tasks each | many runs at once against 100 slots |
| `processes-1-10x100`, `processes-4-10x100` | 10 runs at once of 100 tasks each, on 1 or on 4 worker processes serving the queue | how often a run's next activation reaches the process that holds its journal (#36): `partial_activation_share`, and the journal rows it saves |
| `footprint-task-worker` | a task-only worker, settled after start-up, 60 s idle, then 1,000 tasks of 20 ms through 100 slots | a task-only worker's footprint idle and busy, and claimed-but-not-started tasks (#33) |
| `heartbeat-100/1000` | k tasks running at once for 15 s, heartbeat timeout 3 s, on a task-only worker | heartbeat RPC rate and Postgres writes per heartbeat against concurrency (#35) |
| `throughput-1`, `throughput-10` | sustained load: 100 (or 50) runs kept in flight for 60 s, each of 1 (or 10) no-op tasks, a new run started as each ends | runs/s and tasks/s at saturation, end-to-end p50/p99 from the client, and schedule-to-start p50/p99 from the engine's task rows (#108). Rates are a laptop's wall clock: compare them only on a hosted runner |
| `scaling-1`, `scaling-2`, `scaling-4` | sustained load on 1, 2 or 4 worker processes serving one queue, 50 runs in flight for each process (so 50, 100 or 200) for 60 s, each run of 3 no-op tasks in sequence | how runs/s grows with worker processes: `scaling_efficiency` against `scaling-1` run in the same suite. With `--worker python` or `typescript`, every process is that SDK. This replaces the engine's `scripts/benchmark.sh` (#108). Run on a laptop, the engine and Postgres share its CPUs with the workers, so the efficiency says more about the laptop than the engine there |

In the footprint and heartbeat scenarios the runs' workflows are run by a
second worker that is not measured (its RPCs are recorded as `helper_rpc`, for diagnosis); the
measured worker runs only tasks. Elsewhere one worker runs both, as an
application's worker usually does, so the worker's CPU and allocations per
activation include its tasks' share (the tasks are no-ops).

## Metrics

Every scenario's `derived` numbers are what `compare.sh` compares; the rest
of its JSON is the raw material (per-method RPCs, per-class and per-table
Postgres numbers, the top statements, the phase's worker cost).

| metric | meaning |
|---|---|
| `success_rate` | runs completed / runs started. Never read a number without it. |
| `activations`, `tasks` | workflow activations and tasks the worker's language ran |
| `rpc_calls`, `rpc_per_activation`, `rpc_per_task` | RPCs the worker made, in all and per unit of work; `rpc_per_activation` counts every worker process's RPCs and activations |
| `rpc_errors` | RPCs that ended with a non-OK status (engine timeouts under load show here) |
| `empty_polls` | polls that came back with no work |
| `worker_connections` | the most connections the worker had open to the engine (#38) |
| `journal_rows_read`, `journal_blocks` | rows returned by, and shared buffers touched by, statements reading `workflow_execution_journal` |
| `journal_rows_per_activation` | the same per activation, of every worker process: grows with n while every activation is the whole journal |
| `pg_rows`, `pg_blocks`, `pg_calls`, `pg_wal_bytes` | every statement the engine ran: rows returned or written, shared buffers hit + read, calls, WAL |
| `pg_write_rows` | rows written by insert, update and delete statements |
| `pg_blocks_per_activation`, `pg_wal_bytes_per_activation` | Postgres work per activation, of every worker process |
| `activation_bytes` | bytes of workflow poll responses per activation they carried, on average, polls for one and batch polls alike |
| `journal_entries_per_activation` | journal entries an activation carried, on average |
| `partial_activation_share` | activations that carried only the run's entries after those its worker process was sent before (#36), of all activations |
| `worker_cpu_us_per_activation`, `worker_allocs_per_activation`, `worker_alloc_bytes_per_activation` | the worker's CPU time and allocations per activation (including its tasks' share where it runs both) |
| `worker_cpu_us_per_task`, `worker_allocs_per_task` | the same per task |
| `worker_peak_heap_bytes`, `worker_peak_tokio_tasks` | the most live heap and tokio tasks sampled |
| `claimed_waiting_peak_tasks`, `claimed_waiting_peak_activations` | the most work sampled that the engine had handed the worker and its language had not started: claimed and waiting in the worker's buffers (#33) |
| `heartbeat_rpcs`, `heartbeat_rpcs_per_s` | `RecordTaskHeartbeat` calls, in all and per second (#35) |
| `task_updates_per_heartbeat` | `update task_executions` statements per heartbeat RPC: the Postgres writes heartbeats cost (#35) |
| `idle_rpc_per_s`, `idle_cpu_us_per_s` | RPCs and worker CPU time per second over the idle phase of `idle` and `footprint-task-worker`: the six idle windows together, after the worker settled. Results without `idle_windows`, the committed `baseline-2026-10-18` among them, measured 10 s from 1 s after the worker was ready, which included start-up: do not compare the two |
| `idle_rss_bytes`, `idle_heap_bytes`, `idle_tokio_tasks` | the worker's resident set (read with `ps`, every worker), live heap and tokio tasks (the Rust worker alone) at the end of the idle phase |
| `idle_climbing` | how many of CPU rate, resident set, live heap and tokio tasks kept climbing across the idle windows: 0, or a leak (see "The idle phase") |
| `startup_cpu_ms`, `startup_secs` | the worker's CPU time, and the time, from saying it was ready until it settled. CPU spent before ready is in the results as `startup.before_ready_cpu_us`, not here |
| `runs_per_s`, `tasks_per_s` | of a sustained-load scenario: runs completed and tasks run per second over the window, by every worker process together |
| `end_to_end_p50_ms`, `end_to_end_p99_ms` | of a sustained-load scenario: from a run's start request to its result, as the client saw it |
| `schedule_to_start_p50_ms`, `schedule_to_start_p99_ms` | of a sustained-load scenario: from a task being scheduled to being started, from the engine's task rows |
| `worker_processes` | of a sustained-load scenario: the worker processes serving its queue |
| `scaling_efficiency` | of a `scaling-n` scenario: its runs/s over n times the runs/s of `scaling-1` in the same suite; 1 is linear. Absent when `scaling-1` did not run |

## Regression gate

`bench/gate.json` names a few scenarios, an engine version and the counts to
watch: journal rows, journal entries, bytes, RPCs and Postgres blocks per
activation, and the share of activations that reached the worker holding the
run's journal. The `Bench gate` workflow (`.github/workflows/bench-gate.yml`)
runs those scenarios every night, and on demand, and fails when a count is
worse than the baseline by more than its tolerance:

```bash
gh workflow run bench-gate.yml --ref my-branch     # before merging a change
cargo run --release -p orcher-bench -- gate bench/gate.json bench/results/LABEL.json
```

Only counts are judged. Times and worker CPU move with the machine's load by
more than most changes move them, so they would fail the gate at random.

The baseline is the median of at least three runs on the hosted runner, and
each metric's tolerance is three times how far those runs spread from it, at
least 2%. Both are written by the bench, never by hand:

```bash
for n in 1 2 3 4 5; do
  gh workflow run bench.yml -f label=gate-base-$n -f engine_version=VERSION \
    -f only=$(jq -r '.scenarios | join(",")' bench/gate.json)
done
# download the five results, then
cargo run --release -p orcher-bench -- gate-baseline bench/gate.json gate-base-*.json
```

Make a new baseline when a change makes a count better on purpose (the gate
says so when one is better than its spread), and when moving `engine_version`
to a newer engine: a run against another engine is not judged at all.

## What each lever should move

- **#36 worker cache and incremental activations**: `journal_rows_per_activation`,
  `journal_entries_per_activation` and `activation_bytes` in `sequential-*`
  and `fanout-*` should stop growing with n; `pg_blocks_per_activation`
  should fall with them.
- **#37 binary encoding**: `activation_bytes` in `payload-*`, and the worker's
  CPU and allocations per activation.
- **#33 capacity-aware polling**: `claimed_waiting_*` and `empty_polls` in
  `fanout-*`, `concurrent-100x10` and `footprint-task-worker`; `idle_rpc_per_s`.
- **#35 batched heartbeats**: `heartbeat_rpcs_per_s` and
  `task_updates_per_heartbeat` in `heartbeat-*`; today both scale with k.
- **#38 shared connection**: see below.

## #38: one connection per driver, or one shared

Each driver builds its own channel, and the registration driver its own, so
the worker opens several connections (`worker_connections`). Sharing one in
the worker needs a change to the drivers, which this suite does not make. It
can try the engine's side without one: `--upstream shared` makes the proxy
carry every worker connection over one engine connection, so every long
poll, completion and heartbeat shares one HTTP/2 connection's flow control
into the engine, while `--upstream mirror` (the default) opens one engine
connection per worker connection. Comparing a run of each, for example
`--only sequential-100,concurrent-100x10,heartbeat-1000`, shows whether
sharing starves anything (success rate, errors, claimed-but-waiting work)
on the engine's side. It does not show the worker's side of sharing (the
worker-to-proxy hop stays one connection per driver), and the engine's
connection count across a fleet is `worker_connections` times the fleet.
Measuring the worker's side needs a hook that builds every driver from one
channel; when the drivers have one, run the suite with it on and off.

## Not measured yet

- **Engine resolution, eager versus polled activations
  and cache hit versus miss (#36)**: there is nothing to switch
  until those land; the numbers above are what they should move.
- **Per-SDK payload sweeps**: the suite drives the Rust host only. The
  Python and TypeScript bindings will cross the same host, so the same
  scenarios run through a binding would add the binding's own encoding cost.
- **Engine CPU**: the engine runs in Docker, where its CPU time depends on
  the host; its Postgres work is what is compared. Its `/metrics` endpoint
  has no per-RPC counters in 0.5.5, which is why the proxy counts them.

## Raising the load step by step

`--in-flight N,N,...` runs each chosen sustained-load scenario (`throughput-*`,
`scaling-*`) once for each count of runs kept in flight, as a scenario of its
own named `scenario@N`, for `--secs` seconds each (default: the scenario's
own), on `--worker-processes` worker processes (default: the scenario's own).
`--stop-at-p99-ms` ends a scenario's ramp after the first step whose run
start-to-end p99 passes it. Each step reports runs/s, tasks/s, and p50, p99 and
p99.9 of run start-to-end (from the client), start-to-first-activation and task
scheduled-to-started (from the engine's rows).

To drive another engine, such as a sharded one behind a balancer, run
`orcher-bench suite` directly on the worker host with `--engine` set to the
balancer and `--pg` given once for each database: latencies are read from
every database together, and the statement statistics from the first.
