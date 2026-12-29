# orcher-verify

Checks a workflow runtime, in any language, against the ORCHER kernel
protocol ([`docs/kernel-protocol-v1.md`](https://github.com/orcher-io/sdk-core/blob/main/docs/kernel-protocol-v1.md)),
without an engine and without this repository's Rust tests. With an engine,
it also runs the contract scenarios against the runtime's whole worker
([below](#the-contract-scenarios)).

A runtime is the part of a language SDK that runs workflow code: handed a
`RunActivation` (the outcomes the run observes, resolved by the kernel), it
runs the workflow's code against them and answers with a
`RunActivationResult` (the durable calls the code made). `orcher-verify`
hands a runtime the activations recorded from the SDKs' contract suites and
judges every answer with the kernel's own checks.

```sh
cargo install --git https://github.com/orcher-io/sdk-core orcher-verify
orcher-verify vectors --runtime node my-runtime.js
```

Everything after `--runtime` is the command that starts the runtime. The
vectors are built into the binary, so nothing else is needed. The run prints
a line per vector and a summary, and exits 0 only when every vector passes.

```text
ok    rust/08af7e2e-…/3f501568-…/0  task_input_roundtrip
FAIL  rust/08af7e2e-…/3f501568-…/1  task_input_roundtrip
        command 0 differs
          recorded: Command { command_type: CompleteWorkflow, … }
          answered: Command { command_type: CompleteWorkflow, … }
55 vectors: 54 passed, 1 failed
```

Options:

- `--sdk <sdk>`: only the vectors recorded from that SDK's contract suite
  (`rust`, `python`, `typescript`); may be given more than once.
- `--timeout <secs>`: how long to wait for each answer (default 30).
- `vectors` only: `--payloads exact|json|ignore-bytes` selects how payloads
  (task input, results, event payloads, failure details) are compared: as
  bytes (`exact`, the default), as JSON values (`json`), or not at all
  (`ignore-bytes`). Command structure, headers and every other field are
  compared in all three.
- `--vectors <dir>`: read the vectors from a directory laid out like
  [`vectors/`](https://github.com/orcher-io/sdk-core/tree/main/verify/vectors) instead of the built-in ones.

`orcher-verify list` lists the vectors with the workflow type each runs.

## The framing

The runner starts the runtime as a child process and talks to it over its
stdin and stdout:

- Each message is its length in bytes as a 4-byte unsigned big-endian
  integer, then that many bytes of the encoded protobuf message. A message is
  at most 64 MiB.
- The runner writes one `orcher.kernel.v1.RunActivation` and waits for one
  `orcher.kernel.v1.RunActivationResult`, whose `activation_id` echoes the
  activation's, before it writes the next. The vectors come in order, a
  run's activations one after another, but a runtime keeps nothing between
  activations: each carries the run's whole history.
- After the last vector the runner closes the runtime's stdin. The runtime
  should exit, with status 0, within 5 seconds.
- Nothing but frames may be written to stdout. The runtime's stderr is
  passed through, for its logs.

An answer that does not come within the timeout, a closed stdout, or bytes
that are not a frame fail that vector and every one after it.

## What a runtime must do

Each vector runs one of the contract suite's workflows, named by
`RunActivation.run.workflow_type` (`orcher-verify list` shows them). The
runtime registers its own implementation of each, as the SDK's contract suite
does, and runs the activation through the same code its worker uses. The
expected answer is the recorded one, payloads included: the bytes a workflow
passes to a task or completes with must be the bytes the recording SDK
produced. Pick the vectors of the SDK whose contract suite your workflows
implement with `--sdk`.

To check a runtime against every vector, whichever SDK recorded it, pass
`--payloads json`. Payloads are then compared as JSON values: key order and
whitespace do not matter, a whole number may be written `1` or `1.0`, and
integers are compared exactly; a payload that is not JSON is compared as
bytes. The values themselves must match, so a runtime that returns `null`
where `0` was recorded still fails. `--payloads ignore-bytes` skips payloads
altogether and checks only the shape of what is sent; use it only to narrow
down a failure. Keep the default, `exact`, to check one SDK's serialization.

## How an answer is judged

An answer passes when:

1. It decodes as a `RunActivationResult` for the activation it answers, and
   is not a `protocol_error`.
2. It replays the recorded history: the kernel's
   `kernel::encoded::check_recorded`, the checks a worker runs before it
   sends an answer to the engine, finds no determinism violation. A call
   answered from history (`satisfied`) sends nothing, so it is judged here
   only, by its step id.
3. The worker would send the engine for it what it sent when the run was
   recorded (`kernel::encoded::recorded_answer`): the same commands, in the
   same order and with the same payloads, and the same query and update
   answers; or, for a workflow the code failed, the same failure. Fields that
   are the worker's own (identity, protocol version, the activation token)
   are not compared.

The answer is not compared byte for byte with a recorded
`RunActivationResult`: what reaches the engine is what counts, and two
answers that send it the same thing are the same answer.

## The vectors

[`vectors/`](https://github.com/orcher-io/sdk-core/tree/main/verify/vectors) is language neutral; a runtime author can read it
without this binary.

- `replay/<sdk>/<workflow id>/<run id>/<order>-<kind>.pb` are the runs
  recorded from `<sdk>`'s contract suite (`ORCHER_RECORD_ACTIVATIONS`, see
  sdk-core's `worker::record`), one engine message per file, in the order
  `<order>` sorts them. `<kind>` is `activation` (an encoded
  `orcher.v1.PollWorkflowExecutionResponse`), `completion` (an encoded
  `orcher.v1.CompleteWorkflowExecutionRequest`) or `failure` (an encoded
  `orcher.v1.FailWorkflowExecutionRequest`).
- `replay/<sdk>/resolutions.json` maps `<workflow id>/<run id>/<n>`, the
  run's `n`th activation from 0, to the `RunActivation` the kernel resolves
  it to, encoded and in hex. sdk-core's `tests/kernel_resolution.rs` fails
  when the kernel resolves a recording differently.
- `index.json` lists every vector, one per recorded activation the worker
  answered:

```json
{
  "format": 1,
  "namespace": "contract",
  "vectors": [
    {
      "name": "rust/08af7e2e-…/3f501568-…/0",
      "sdk": "rust",
      "workflow_type": "task_input_roundtrip",
      "workflow_id": "08af7e2e-…",
      "run_id": "3f501568-…",
      "activation": 0,
      "run_activation": {
        "file": "replay/rust/resolutions.json",
        "key": "08af7e2e-…/3f501568-…/0"
      },
      "recorded_activation": "replay/rust/08af7e2e-…/3f501568-…/0001-activation.pb",
      "expected": {
        "kind": "completion",
        "file": "replay/rust/08af7e2e-…/3f501568-…/0002-completion.pb"
      }
    }
  ]
}
```

Paths are relative to `vectors/`. `run_activation` is what the runtime is
handed; `recorded_activation` is the history the answer is checked against;
`expected` is what the worker sent after it. `namespace` is the one the runs
were recorded in. A change to the format a reader must know of is a new
`format`.

The index is generated from the recordings; this crate's tests fail when it
is stale. After adding or changing recordings, write it again with

```sh
ORCHER_BLESS_VECTORS=1 cargo test -p orcher-verify
```

## The replay corpus

[`corpus/`](https://github.com/orcher-io/sdk-core/tree/main/verify/corpus)
keeps what each released SDK sent each released engine, one frozen snapshot
per pair, laid out like `vectors/`. Unlike the vectors, a snapshot is never
blessed or changed: the kernel must keep reading every one exactly as when it
was added. Any snapshot runs like the vectors:

```sh
orcher-verify vectors --vectors verify/corpus/rust/0.18.7+engine-0.7.18 --runtime my-runtime
```

`orcher-verify corpus-add --from <recording> --sdk <sdk> --sdk-version <v>
--engine-version <v>` adds a snapshot from a recording made with
`ORCHER_RECORD_ACTIVATIONS`; [corpus/README.md](corpus/README.md) says how
they are recorded.

## The reference runtime

`orcher-verify reference-runtime` runs no workflow code: it answers each
vector with its recorded answer, put back into the kernel protocol (a
satisfied call for each step the history recorded, then a call for each
command the worker sent). It is the smallest runtime that speaks the framing,
and the runner's own tests run it:

```sh
orcher-verify vectors --runtime orcher-verify reference-runtime
```

passes every vector, and with `--answers drop-command`, `change-task-type`
or `forget-history` it answers wrong on purpose, which the tests require the
runner to fail.

## The contract scenarios

The vectors check a runtime without an engine. The contract scenarios check
a whole worker with one: [`scenarios.json`](https://github.com/orcher-io/sdk-core/blob/main/verify/scenarios.json)
names, for each scenario, a workflow (or actor) of the contract catalog, the
input it is started with, and what a client must observe: the terminal
status, the JSON the workflow returns, the error a refused call reports,
the details of the last heartbeat a task's code sent as the engine records
them.
Every SDK's worker serves the same-named catalog (sdk-rust's
`contract/src/catalog.rs` is the reference), so one runner judges them all.

`scenarios.json` here is the only copy of the contract. A new scenario goes
here, its workflow into every SDK's catalog, and each SDK moves to the
sdk-core commit that has it. The file is built into the binary;
`--scenarios <file>` reads another.

### In CI: the contract action

Every SDK runs the scenarios with the composite action in
[`.github/actions/contract`](https://github.com/orcher-io/sdk-core/tree/main/.github/actions/contract),
after its own build steps, on a Linux runner with Docker:

```yaml
- uses: orcher-io/sdk-core/.github/actions/contract@<sdk-core commit>
  with:
    sdk: go
    worker-command: ./bin/contract-worker
```

It starts Postgres and the newest engine release whose image is published
(`engine-image` pins another; a release is tagged minutes before its image
exists, and in that window the one before it runs, with a warning) with the settings below, builds orcher-verify from the same sdk-core
commit, and runs every scenario against the worker command, the engine
restart included. The commit pinned is the version of the scenarios an SDK
runs. On a failure it prints the engine's log. Inputs: `sdk`,
`worker-command`, `engine-image`, `task-queue` (the queue of the worker that
serves the whole suite; one the runner names if empty), `parallel` (default
4), `result-timeout` (default 60 seconds), `only`.

### The worker command

With `--worker-command <cmd>` the runner starts the SDK's worker itself: the
worker under test, and the workers the crash and queued-task scenarios need,
each on a queue of its own. The command is run by `sh -c`, in the runner's
working directory and environment, plus:

| Variable | Meaning |
| --- | --- |
| `ORCHER_SERVER_URL` | The engine. |
| `ORCHER_NAMESPACE` | The namespace (`contract` unless `--namespace`). |
| `ORCHER_TASK_QUEUE` | The task queue to serve the contract catalog on. |
| `ORCHER_API_KEY` | Set when the runner has one. |
| `ORCHER_CONTRACT_DOOMED_WORKER=1` | The catalog's crash tasks exit the process, as a worker dying mid-task would. |
| `ORCHER_CONTRACT_NO_TASKS=1` | Serve `cancel_queued_task` (other workflows and actors may be served too), run no tasks. |

The worker serves until it is stopped: the command runs in a process group of
its own, which gets `SIGTERM`, then `SIGKILL` if any of it is left after 10
seconds. Exit statuses are not judged: a doomed worker only has to end by
itself, with any status, once its task has started.

Without `--worker-command`, the worker under test already serves
`--task-queue`, and the three scenarios that start workers of their own
(`cancel_queued_task`, `worker_crash`) are skipped.

### Running them by hand

1. Start an engine with durable task failures on, and with short heartbeat
   timeouts, so the liveness scenarios
   (`task-outlives-heartbeat-timeout-without-heartbeat-code` among them)
   time out a silent task within seconds rather than a minute:

   ```sh
   ORCHER_DURABLE_TASK_FAILURE=true
   ORCHER_DEFAULT_HEARTBEAT_TIMEOUT_SECS=3
   ORCHER_TIMEOUT_WATCHER_POLL_INTERVAL_SECS=1
   ORCHER_TIMEOUT_WATCHER_GRACE_SECS=1
   ```

2. Run the scenarios against it with your worker command:

   ```sh
   orcher-verify scenarios --server-url http://localhost:50051 \
     --worker-command '<starts your worker>' --sdk <your sdk>
   ```

   Or start your worker yourself, on a task queue of its own in the
   `contract` namespace, and pass `--task-queue <queue>` instead.

The runner creates the namespace if it is missing, runs each scenario
through core's client (`orcher_sdk_core::Connection`), and prints a line per
scenario and a summary, in the vectors' style. It exits 1 if any scenario
fails unexpectedly, 2 on a usage error.

```text
ok    echo  echo
FAIL  task-failure-carries-its-type  task_failure_type
        result mismatch
            expected: {"cancelled":false,"caught":true,"error_type":"CardDeclined"}
            actual:   {"cancelled":false,"caught":true,"error_type":"ExecutionError"}
ok    event-wakes-parked-workflow  wait_for_event_echo
        judged in part: the engine describes no wait on an event, …
xfail …
52 scenarios: 44 passed (4 judged in part), 6 failed, 1 expected failures, 1 skipped
```

A scenario is `ok`, `FAIL`, `xfail` (failed as its known gap says),
`skip` (not run, with the reason) or `ok` with "judged in part" (what a
client can see held; the line says what it could not see).

Options:

- `--worker-command <cmd>`: the SDK's worker, [above](#the-worker-command).
- `--task-queue <queue>`: the queue a worker you started serves; with
  `--worker-command`, the queue the runner's worker serves (one of its own
  if not given).
- `--namespace <ns>`: the namespace (default `contract`, not `default`: a
  child workflow started in the wrong namespace only shows as wrong in a
  namespace that is not `default`).
- `--sdk <name>`: whose known gaps apply. A scenario with `known_gap` (for
  every SDK, or the ones `known_gap_sdks` lists) is expected to fail: its
  failure is reported as `xfail` and does not fail the run, and a pass fails
  the run so the flag is removed. Without `--sdk` only gaps for every SDK
  apply.
- `--only <id>[,<id>…]`: only these scenarios; may be given more than once.
- `--parallel <n>`: run `n` scenarios at once (default 1). The scenarios
  that restart the engine then run alone, at the end.
- `--result-timeout <secs>`: how long to wait for a workflow to end
  (default 30).
- `--api-key <key>`: for an engine that authenticates callers (default
  `ORCHER_API_KEY`).
- `--restart-command <cmd>`: a shell command that restarts the engine, for
  `engine-restart-then-dispatch` (default `ORCHER_CONTRACT_RESTART_CMD`);
  without one it is skipped.
- `--scenarios <file>`: read the catalog from this file.

A workflow's input is sent as plain JSON, as sdk-py's and sdk-ts's clients
send it. sdk-rust's client wraps it in its payload envelope; its worker reads
either.
An actor operation's input is sent as it is too: a call carries one
argument value, which every SDK's operations decode whole.

### How each kind is judged

The judgement is sdk-rust's contract runner's (`contract/src/main.rs`), kind
by kind. Where that runner reads the worker's own process, this one says
what it judges instead.

| `kind` | judged by |
| --- | --- |
| absent (a workflow) | The terminal status. For `completed`, the result: the fields `expect.result` lists, or with `result_exact` the whole result as equal JSON; and `min_elapsed_ms`/`max_elapsed_ms` on the wall clock. For `failed`, that the surfaced failure contains `error_contains`. |
| `actor` | Each step's `parallel` invocations on a fresh key, every result matching `expect_each`. |
| `reset` | The run completes, is reset to `reset_to_event_id`, and the successor run's result matches. |
| `client_error` | The named call fails with core's error code `expect.error_code`. |
| `workflow_id_reuse` | A second start under the id while it runs is refused with `error_code`, naming the open run. Once it completed, `AllowDuplicateFailedOnly` is refused the same way, and `AllowDuplicate` starts a new run whose result matches. |
| `event` | Once parked, the event is sent by workflow id alone; the result, whole-run elapsed bounds, and `result_at_most` bounds are checked. |
| `cancel` | Once parked, the run is cancelled; it ends cancelled, or completes with a matching result. |
| `engine_restart` | After the restart command, a new workflow completes on the untouched worker. Skipped without a restart command. |
| `non_determinism_held` | In part, below. |
| `worker_crash` | On a queue of its own, served by a worker started doomed: once that process has ended by itself, a second worker is started, and the workflow must complete there with the result. Skipped without `--worker-command`. |
| `cancel_queued_task` | On a queue of its own, served by a worker that runs no tasks: once the engine lists the queued task, the run is cancelled, and only then is a worker that runs tasks started. The run must end cancelled, and `expect.observed` is read from the engine's record of the run's tasks: no worker ever claimed the queued task, the cleanup completed, and the cleanup's heartbeat details carry how the workflow's wait ended. Skipped without `--worker-command`. |

"Parked" is read from the engine: the run is open and its description shows
a pending timer or event. The engine describes a workflow parked on an event
alone as waiting on nothing, so for `event-wakes-parked-workflow` the runner
waits 3 seconds instead and reports the scenario as judged in part: the
result and its activation bound are judged, but that the event woke a parked
run, rather than reaching its first activation, is not seen.

A scenario a client cannot judge whole:

- `child-id-changed-on-replay-is-held` (`non_determinism_held`) is judged in
  part. Its `expect.observed`, that the worker replayed the run and how many
  times the child ran, is counted in the worker's process. The runner judges
  what that leaves in the engine instead: the catalog names the child
  `<key>-child-<n>`, `n` counting the parent's activations, so once
  `<key>-child-1` has completed (the parent is resumed with it: the replay
  under test) and `hold_ms` has passed, the run must still be running and
  `<key>-child-2` must not exist. That the replay happened is not observed.

sdk-rust's runner also checks, after the scenarios, the wire metrics its
in-process worker recorded. That is not a scenario, and is not run here.

