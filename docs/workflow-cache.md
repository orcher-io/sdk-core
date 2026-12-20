# Live runs: keeping a workflow's state between activations (#36)

Status: proposed. Builds on `kernel-protocol-v1.md` §9.3, where this was left
"later, optional, own design".

## Why now

The engine and the wire half of #36 is done. The worker keeps each run's
journal, the engine sends only the entries it lacks and routes a run's next
activation to the process that holds it (#145, #147, #164). What is left is
that every activation runs the workflow's code again from the start against
every outcome the run has had.

Measured on 2026-12-19, CPU for one activation of a sequential run, the code
replaying every settled step and issuing the next one:

| steps so far | Python | Rust (release) |
|---|---|---|
| 100 | 0.85 ms | 0.13 ms |
| 300 | 2.3 ms | 0.37 ms |
| 1,000 | 7.4 ms | 1.2 ms |

Linear per activation, so quadratic per run: a 1,000-step run spends about
3.7 s of worker CPU on replay in Python and 0.6 s in Rust. With live runs
each activation costs about one step's worth. Python goes first (Abdul,
2026-12-19), then TypeScript, then Rust.

## What changes, in one paragraph

An SDK that can keep a run's code suspended between activations says so when
it starts. The kernel then remembers, per run it handed to that SDK, how far
the SDK has got. The next activation of that run carries only the outcomes
after that point, flagged as a continuation. The SDK feeds them to the
suspended code and answers with only the calls made since. Anything the
kernel or the SDK is unsure of (a run it no longer holds, an eviction, an
answer that failed) turns the next activation into a full one. The SDK then
throws away whatever it held and replays from the start, as today.
Correctness never depends on a hit.

## Protocol (kernel.proto)

This sits on top of the patch fields (protos#68: `Command.patch = 23`,
`RunActivation.recorded_patches = 5`, `recorded_steps = 6`). Those are sent
in full on every activation, so a continuation needs nothing more for them.

- `RunActivation.continues = 7` (bool). The run's code is suspended in this
  SDK where the previous activation of the run left it. `resolutions` carries
  only the outcomes after the last one that activation carried, in the same
  order and with the same `sequence` numbering. Unset means a full activation,
  as today. **An SDK that receives a full activation for a run it holds
  drops what it holds and starts the code afresh.** That single rule is what
  makes every fallback safe.
- `RunActivation.resumes_after = 8` (uint64). On a continuation, the
  `sequence` of the last resolution the SDK is expected to have consumed. The
  SDK checks it against its own count, and on a mismatch answers `RunNotHeld`
  (below) instead of guessing.
- `RunActivationResult`: on a continuation, `commands` carries only the calls
  the code made in this activation. `satisfied` keeps its meaning: a call made
  now whose outcome was already in `resolutions`.
- `ProtocolErrorKind.RUN_NOT_HELD` on `protocol_error`. The SDK does not hold the
  run a continuation is for: it was evicted, the process restarted, or the
  count disagrees. The kernel answers by building a full activation of the
  same run from the journal it still has, and hands that to the SDK at once.
  The engine never sees it.
- SDK → host: `Workflows::release(run_id)`. The SDK dropped a run (cache
  full, run finished, code failed). The kernel forgets the run, so its next
  activation is full. This is advisory: a release that races a continuation
  is covered by `RUN_NOT_HELD`.

This is a **capability**, not a protocol version (§15): it never changes what
a replay produces, what the comparison accepts or what the engine does.
`WorkerHello` gains `live_runs { max_runs }`. `HelloAccepted` grants it or
not, and a kernel that does not grant it sends full activations only.

## Kernel (sdk-core)

Per run handed to a live-runs SDK, the host keeps a `LiveRun`:

- the `sequence` of the last resolution sent,
- the step ids the code has reached so far, and its answered calls. The
  driver checks each answer against the journal (`reached_steps`,
  `answered_calls`). A continuation's answer reports only what it reached
  now, so the kernel adds it to what it has before checking, and the check
  sees the whole run exactly as it does today.

`kernel::resolve` already builds the full, ordered resolution list from the
whole journal. A continuation is that list with the first
`resumes_after`-many resolutions dropped. Resolution stays as it is, and
`RunBinding`, `recorded_patches` and `recorded_steps` keep coming from the
full journal.

The kernel sends a full activation instead of a continuation when any of
these hold:

- it holds no `LiveRun` for the run,
- the worker's journal for the run was replaced rather than extended (the
  engine sent it whole: another worker had the run, or history was reset),
- the previous answer was a failure, a protocol error, or was never sent,
- the run's attempt or run id changed (retry, continue-as-new, reset),
- the activation is a query-only one from a run the SDK released.

Bounded by `max_runs`: the kernel tracks at most as many runs as the SDK
said it holds, and the SDK's LRU is the one that decides what goes. A run
the SDK evicted without saying so is caught by `RUN_NOT_HELD`.

### Which runs are held: the kernel's word

Left to an LRU on each side, a worker with more runs active than `max_runs`
holds almost none of them usefully: activations come round-robin, each new
run pushes out the one due next, and nearly every activation misses (a load
test: 50 runs, `max_runs = 20`, 539 s against 548 s with live runs off).
Neither side can fix that alone, since the other still evicts on its own.

An SDK that sets `Capabilities.kernel_holds_live_runs = 5` follows the
kernel's word instead, and evicts nothing on its own:

- `RunActivation.hold = 10`: keep the run's code after answering, when the
  answer goes on. Unset: keep nothing of it.
- `RunActivation.release_runs = 11`: drop these runs' code before running
  this activation; the kernel no longer holds them.

The kernel then decides, giving places to runs in turns. A new run takes a
free place. With none free, it takes the place of the held run whose turn
ended first, which is released; otherwise it is not held. A run's turn
starts when it pays for a replay to take or keep its place, and lasts ten
times as long as that replay took, never less than
`HostConfig::live_run_turn` (five seconds). A held run that has gone
`HostConfig::live_run_idle_after` (one minute) without an activation gives
its place up whatever its turn. Places are reserved while an activation told
to hold is out, so a hold is never broken by another run's answer.

While every place is taken and no turn is over, the workflow driver polls
only for the runs held (`PollWorkflowExecutionRequest.only_held_runs`), and
waits no longer than the first turn left. The other runs wait in the
engine's queue instead of being sent to this worker and replayed whole on
every step, which made a run's cost grow with the square of its length
(orcher#208). Once a turn ends, the driver polls for any run, and the engine
hands it the one that has waited longest. A run not held whose journal is
still short is let through all along (`HeldRuns.or_journal_up_to`): as many
entries as replay for about what a held run's step costs, learned from the
activations answered. Free slots then stay busy, and a new run starts at once
instead of waiting for a place. Replay then costs about a tenth of
a place's time at most, however long the histories grow, and a run waits
for a place for about (active runs / places) turns at most. An engine from
before the field ignores it: its runs replay as before.

The process's store of run journals keeps the journal of every run the
kernel holds, whatever its budget: dropping it would send the run's next
activation whole, though its state is in memory.

## Python (sdk-py)

Today a durable call that has no outcome yet **raises**
`WorkflowSuspendedError`. The coroutine is thrown away and runs again from
the start next time. Live runs need the opposite: the call **awaits** a
future that a later activation resolves.

- Each held run gets its own deterministic event loop, stepped by the worker:
  feed the new resolutions, then run the loop's ready callbacks until none are
  left. This is the approach the Temporal Python SDK takes for the same
  problem. It is what makes "the code has done everything it can with what
  it has been given" well defined. On the worker's shared asyncio loop,
  closures and other runs make that impossible to tell.
- Durable calls (`execute_task`, timers, children, event waits, closures
  through `ctx.execute`) register a future under their step id. A resolution
  completes it. `asyncio.gather` and friends then work as written.
- A run is evicted on LRU (default `max_cached_runs = 1000`), on completion,
  failure or continue-as-new, and on any exception out of the loop that is
  not the workflow's own failure. Eviction cancels the run's coroutine with a
  special exception that user code cannot meaningfully catch. That reuses
  today's warning for code that swallows `WorkflowSuspendedError`.
- The existing raise-to-suspend path stays as the full-replay path, and it is
  what runs when live runs are off (`WorkerConfig(live_runs=False)`), until
  the new path has been the default for a release.

Queries on a held run are answered from its live state, with no replay. An
update runs as a new coroutine on the run's loop.

## What could go wrong, and the answer

- **New code deployed while runs are held.** A new process starts empty, so
  every run replays fully under the new code, and non-determinism is caught
  as today. A held run never mixes old and new code.
- **Process killed mid-run.** Nothing was durable in the SDK. The next worker
  gets a full activation.
- **Memory.** A held run costs its coroutine frames and locals. Measure peak
  memory per held run in the bench (`sequential-1000`, `fanout-*`), and put
  the result in the defaults.
- **Non-determinism that replay would have caught.** Under live runs, code is
  only compared with history on a full replay. Every new process, eviction
  and retry does one, and `WorkerConfig(replay_check_every=N)` can force one
  every Nth activation for anyone who wants the old guarantee continuously.

## Plan

1. Protocol: the fields above, after protos#68 merges.
2. Kernel: `LiveRun`, continuation building, the reached-steps merge,
   `RUN_NOT_HELD` and `release`. Tests: continuation equals the tail of the
   full list, every fallback produces a full activation, and the checks see
   the same reached steps as a full replay.
3. sdk-py: per-run loop, future-based durable calls, LRU, release. Tests: the
   replay corpus passes with live runs on and off, an eviction mid-run
   replays to the same commands, and the microbenchmark above stays flat with
   history.
4. Bench: add `worker CPU µs/activation` for `--worker python` at
   sequential-100/1000, with live runs on and off.
5. sdk-ts, then sdk-rust, on the same protocol.
