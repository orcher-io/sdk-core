# Orcher workflow versioning: releases, checks and patches

Status: proposed design, for review. Builds on [kernel-protocol-v1.md](kernel-protocol-v1.md).

## Summary

Orcher should decide whether an open run can move to new code by replaying that run’s history against the new code, not by asking the developer to guess. Every open run whose replay passes moves to the new release at its next activation. Only runs that fail stay pinned to the old release. Developers write one call, `patched("id")`, and only when a change must reach runs that have already passed the changed point.

The design rests on three parts:

1. **Releases**, which already exist. A worker declares the code it runs, and a run is bound to a release.
2. **Checks**, which are new. The engine replays open runs on a candidate release without running anything, and records a verdict for each run.
3. **Patches**, which are new. A boolean marker kept in history outside the step sequence, so adding one never shifts a later step id.

**Goals**

- **Safe by default.** No deploy can break an open run without someone seeing the exact call that diverges before it goes live.
- **Fixes reach running work.** A run is pinned only when its replay proves it must be, never by policy alone.
- **One small API.** No version integers, no deprecation step, and no label queries to find old runs.
- **No workarounds.** No restarting a run to upgrade it, no signals to wake sleeping runs, and no cluster controller to drain old workers.
- **Future-proof.** Every rule lives in the shared kernel, behind one protocol version, so Rust, TypeScript and Python behave the same and a future SDK gets it for free.

## What Orcher has today

Orcher already has the two hard primitives: runs bound to a release, and a kernel that compares every durable call with history and holds a run instead of failing it. What’s missing is a way to prove that a run can move, and a way to branch code for runs that can’t.

| Mechanism | Where | What it does today | Gap |
| --- | --- | --- | --- |
| Release binding | `PollWorkflowExecutionRequest.version_id` in `protos/proto/execution_service.proto`; claimer in `orcher/crates/dispatch` | A run binds to the release that first claims it and is never moved automatically | Fixes never reach a bound run unless someone moves it by hand |
| Current release | `GET/PUT /task-queues/:q/current-release` in `handlers/releases.rs` | Chooses the release that new runs bind to | No signal that a release is safe for open runs |
| Drainage | `GET /task-queues/:q/releases` | Counts open runs waiting on each release | Says how many are waiting, not why or whether they could move |
| Rebind | `POST /executions/:id/rebind` | Moves one run to another release. Deliberately manual and unchecked: “only the operator can judge” | One run at a time, with no proof it will replay |
| Full command comparison | `sdk-core` kernel, `docs/kernel-protocol-v1.md` §8.2 | Compares each call on identity (task type, timer duration, child type and so on), never payloads | No way to branch code for old runs |
| Hold, don’t fail | Same doc, §7 | A determinism violation holds the run and retries with backoff; it is never failed | The violation is found only after go-live |
| Step ids | `sdk-core/src/kernel/step_ids.rs` (`KERNEL_V1`, frozen) | One call sequence: `task-0`, `timer-1` and so on | Any new kind of call that takes a sequence number shifts every later id |
| Offline replayer | `sdk-core/src/state/replayer.rs` | Replays a journal against commands | Not exposed as a check or a test helper |

## Problems this design avoids

Versioning in durable execution fails developers in a few recurring ways. Each one below is closed by the design itself, not by documentation or team discipline.

| Problem | How this design avoids it |
| --- | --- |
| Incompatible changes are found after a deploy, sometimes hours or days later, and chained changes can leave runs that no deployed code can replay | The release check replays real open runs before go-live and names the diverging call |
| Version branches pile up in workflow code, and nobody can tell when one is safe to delete | Most changes need no branch, because passing runs move. `orcher patches` shows open runs per branch, and the check proves a removal is safe |
| Integer version ranges and sentinel values are easy to misuse, and a wrong bound causes the very failure versioning exists to prevent | A boolean `patched("id")`, no integers, and no separate deprecation call |
| Pinning every run to its starting code keeps fixes from stuck runs and keeps old workers alive indefinitely, with cluster controllers, drain timers and wake-up signals to manage it | Runs are pinned one at a time, and only on proof. Sleeping runs move at their next activation, and old workers retire when drainage reaches zero |
| Upgrading a long run means restarting it as a new run, which only helps workflows built that way | Any run moves at any activation boundary, with no change to workflow code |
| Versioning APIs change shape between releases, forcing users and tools to migrate | One opaque release string on the worker, which already ships, and one SDK call. Everything else is engine policy that can change without touching user code |

## Release check

A release check replays open runs on a candidate release’s workers without running anything, and stores one verdict per run. It turns “will this deploy break running work?” into a list you can read before go-live.

**How it runs**

1. Deploy the candidate release’s workers next to the current ones. They poll with their own `version_id`, as today, and get no new runs because the release isn’t current yet.
2. Start the check: `orcher release check <release> --queue <q>`, or the same call from CI. By default it covers every open run on the queue. `--sample <n>` takes a random sample plus every run older than a set age, for very large queues.
3. The engine hands each selected run to a candidate worker as a **verify activation**: the full journal, marked verify-only. The SDK runs the workflow code as it does on any replay. The kernel compares the calls with history, then sends nothing on and returns a verdict instead of commands.
4. The engine stores the verdict against the run, the release, and the history length it was checked at.

**Verdicts**

| Verdict | Meaning | What happens at go-live |
| --- | --- | --- |
| Moves | The new code replays the whole history | The run moves at its next activation |
| Moves on old branch | It replays, and some `patched()` call returned false for this run | The run moves and keeps its old branch |
| Pinned | Determinism violation: the kernel’s `DeterminismViolation`, with call, step id, expected and actual | The run stays on its release, and the report shows the call |
| Not checked | The run was outside the sample, or grew past the checked length | Checked again at its next activation (see Run migration) |

**Why it is safe to run against production**

Workflow code only issues commands. Tasks, timers and events are not run in verify mode, and in verify mode the kernel drops every command the code produces. A verify activation never takes the run’s claim, so the run’s own release keeps serving it during the check.

**Where it also runs**

The same kernel replay runs offline. `orcher history export --open --queue <q>` writes journals to files, and each SDK gets a test helper (`replay_histories(dir)`) that fails a CI build with the same verdicts. Teams that want the check at pull-request time use the helper. Teams that want it against live data use the engine check. Both answer the same question with the same code.

## Run migration

When a release becomes current, each open run on an older release moves at its next activation if the new code replays its history, and stays pinned only if it doesn’t. The move happens inside the activation’s claim, so it can’t race the run’s own progress.

**Upgrade on activation**

1. A run bound to release A gets work (a task completes, a timer fires, an event arrives). Release B is current, and the queue’s move policy is `checked`.
2. Unless a release check already found the run diverges on B, the engine hands the activation to a B worker as a **candidate activation**: `candidate_from` names A, and the activation carries the whole history. Workers ask for candidates with `candidate_activations` on their polls, which sdk-core sends by default whenever a worker declares a release.
3. The worker replays the history and checks every command against it. If the replay is clean, it sends the new commands as usual, and the engine rebinds the run to B atomically with the completion.
4. If the replay diverges, or the code fails the run, the worker refuses the activation at once, with no pause, naming where it diverges. The engine pins the run to A, rebinds nothing, and hands the same activation to an A worker straight away. That run is never offered to B again. Only a newer release gets a new attempt.

A workers stop taking a moving run only while a B worker that answers candidates has polled in the last 30 seconds. With none polling, for example while B rolls out, A serves its runs as before, so a promotion never stalls a run.

```mermaid
flowchart LR
    W["Run on release A gets work"] --> V{"Pinned to A?"}
    V -- yes --> P["An A worker runs it"]
    V -- no --> C["Candidate activation:<br/>B replays the history"]
    C --> K{"Replay clean?"}
    K -- yes --> R["Rebind to B with the completion"]
    R -- later activations --> B["Runs on release B"]
    K -- no --> Q["Pin to A"]
    Q --> P
```

A run is tried once per release: a pinned run goes straight back to its own release, whether a candidate activation or a release check found it diverges.

Sleeping runs need nothing: they move whenever they next wake. Old workers retire when drainage for their release reaches zero, which the existing endpoint already reports.

**Move policy**

The policy is set per queue, with an override per workflow type. It is engine configuration, not workflow code.

| Policy | Behaviour | Use it when |
| --- | --- | --- |
| `checked` (default) | Upgrade on activation, as above | Almost always |
| `pinned` | Runs finish on the release that started them | Regulated flows where a run must finish on the code it started on, even if new code replays |
| `manual` | Only `orcher release move` moves runs: those the last finished check found replay, if their history has not grown since | Operators who want to move runs in waves |

**Replay proves the past, not the future**

A clean replay means the new code agrees with everything the run has done. It doesn’t mean the run’s remaining path is right for the business. That is the point of a release, so `checked` is the right default. A workflow whose remaining steps must not change mid-run opts into `pinned`.

**Rolling back**

Setting the current release back to A moves runs to A under the same rule: only runs that A can replay go back. A run that already took a step that only B knows stays on B. The report lists those runs by name, and a reset rewinds any of them past the step.

## Patches

`patched("id")` returns true for a run that reached this point on code that has the patch, and false for a run that passed it before. A patch is recorded in history but takes no step number, so adding one never shifts a later step id. A patch is needed only when a change must reach runs that are already past the changed point. Every other change ships as a plain release and moves by check.

**The rule**

At the call, the SDK knows which steps its code has issued so far. The activation tells it which patch ids the run’s history holds (`recorded_patches`) and every step history records, settled or still open (`recorded_steps`), keyed the way outcomes name them: a task’s or timer’s step id, a child’s workflow id, a recorded value’s name.

| History holds the id | Code is inside recorded history | Result | Recorded |
| --- | --- | --- | --- |
| Yes | Either | `true` | Already |
| No | Yes: some recorded step is not yet issued | `false`: the run predates the patch | Nothing |
| No | No: every recorded step is issued | `true`: new work takes the new path | A marker, at this place among the activation’s commands |

An id asked again in one activation repeats its first answer.

The second row is the one a naive design misses. A run started on old code has no marker at all. If the marker took a step number, the first step after it would land on the wrong id and every open run would diverge.

**Kernel semantics**

- **Not a step.** A marker carries a `seq` equal to the next step’s number, as `UpsertLabels` does, but takes no step id, does not advance the sequence, and stays outside the `KERNEL_V1` id rules. The frozen scheme doesn’t change.
- **Placed by step keys, not by a count.** The journal records no call sequence numbers, and the legacy step-id schemes don’t encode one, so “inside recorded history” is decided by which recorded steps the code has issued, not by comparing numbers. That works the same under every scheme.
- **Values count when read back.** A closure’s value read back from history sends no work, so the SDK sends it as a satisfied `RecordValue` (step id, no outcome) in its place among the calls. The kernel counts it as issued when it places a later `patched` call, and sends the engine nothing for it.
- **Sent in full.** `recorded_patches` and `recorded_steps` are sent whole on every activation, including incremental ones, so the SDK keeps nothing between activations for them.
- **Matched by id, not by position.** The kernel recomputes the answer from the same table and refuses one that differs as a protocol error: that is the SDK’s mistake, not the code’s, so the run is released for another worker, not held. A marker in history that the code no longer asks for is allowed. That makes removing a patch a single step, with no deprecate call.
- **Atomic.** New markers are written with the rest of the activation’s commands, in the same completion, so a crash can’t leave a marker without the steps it guards, or the reverse. An activation that records a new marker sends no step results ahead of its completion.
- **Indexed by the engine.** The engine records each marker as a run label, `orcher.patch.<id>`, with no `UpsertLabels` call and no search-attribute setup.
- **One id, one meaning.** Ids are unique per workflow type. Reusing an id for a different change is caught by the release check, because old runs replay against the wrong branch.

**Removing a patch**

`orcher patches --type <workflow>` lists each id with the number of open runs on the old branch (no marker, started before the patch’s first release) and on the new branch. When the old branch reaches zero, delete the `if` and the old code, ship it, and the release check proves the removal is safe. If a run still needs the old branch, the check reports it as Pinned before anything goes live.

**Protocol additions (protocol version 4)**

```proto
// kernel.proto
message Command {
  oneof what {
    // ... existing 10-22
    Patch patch = 23;          // seq = next step's number; not a step, no step id
  }
}
message Patch { string patch_id = 1; bool taken = 2; }

message RunActivation {
  // ... existing 1-4
  repeated string recorded_patches = 5;  // patch ids the history holds
  repeated string recorded_steps = 6;    // every recorded step, by its outcome key
  ActivationMode mode = 9;               // NORMAL, VERIFY; CANDIDATE comes with phase 4
}
enum ActivationMode { ACTIVATION_MODE_NORMAL = 0; ACTIVATION_MODE_VERIFY = 1; }
message Capabilities {
  // ... existing 1-3
  bool verify_activations = 4;           // the SDK runs nothing the history does not answer
}

// types.proto (engine wire)
enum CommandType { ... COMMAND_TYPE_RECORD_PATCH = 16; }
message Command { oneof attributes { ... RecordPatchCommandAttributes record_patch = 25; } }
message RecordPatchCommandAttributes { string patch_id = 1; }
enum EntryType { ... ENTRY_TYPE_PATCH_RECORDED = 100; }
message JournalEntry { oneof attributes { ... PatchRecordedEventAttributes patch_recorded = 100; } }
message PatchRecordedEventAttributes { string patch_id = 1; }

// execution_service.proto (engine wire): release checks
message PollWorkflowExecutionRequest { ... bool verify_activations = 12; }
message PollWorkflowExecutionResponse { ... string verify_token = 22; }  // set: a verify activation
rpc RecordReplayVerdict(RecordReplayVerdictRequest) returns (RecordReplayVerdictResponse);
message RecordReplayVerdictRequest {
  string namespace = 1; string identity = 2; string verify_token = 3;
  string workflow_id = 4; string execution_id = 5; ReplayVerdict verdict = 6;
}
message ReplayVerdict {
  oneof outcome {
    ReplayClean replays = 1;             // carries the patch ids answered false
    ReplayDiverged diverged = 2;         // the first disagreeing call
    ReplayFailed failed = 3;             // the replay could not be judged
  }
}
```

The patch fields are assigned (protos#68), and so are the release-check fields (protos#72). `RunActivation` fields 7 and 8 belong to the workflow cache’s continuations.

**How a verify activation runs.** The language SDK answers a verify activation as it answers any other: it runs the code against the resolutions and returns its calls. The SDK doesn't judge anything. sdk-core judges the answer with the same check it applies before sending any answer (and that `check_recorded` applies offline). Then it reports the verdict with `RecordReplayVerdict` instead of completing the activation:

- A clean replay reports `replays`, with the patch ids the code answered false.
- A disagreement reports `diverged`, with the first violation.
- An answer that fails the workflow, or that the worker cannot carry, reports `failed`.

A verify activation claims nothing, so it is never completed, released or checkpointed, and nothing is recorded ahead of it. It is always a full activation and is never held as a live run. The SDK's only part is in verify mode: it runs no closure whose value the history does not record, and waits there instead, so a check never runs user code that has side effects. A worker asks for verify activations only when its SDK says it can run them (`HostConfig::with_verify_activations`) and it declares a release (`version_id`).

A kernel that predates markers skips a `PATCH_RECORDED` entry, and code built on it has no `patched` calls to answer, so its workers replay runs with markers unchanged. An engine has to store markers before workers that send them are deployed.

## Developer experience

For most changes, a developer does nothing new: they change the code, ship a release, and the check tells them which runs move. They write `patched` only when a fix must reach runs that are already past the changed point.

**One call, three languages**

```rust
if ctx.patched("inventory-validation") {
    ctx.execute_task(validate_inventory, order.clone()).await?;
}
ctx.execute_task(charge_payment, order.clone()).await?;
```

```typescript
if (ctx.patched("inventory-validation")) {
  await ctx.executeTask(validateInventory, order);
}
await ctx.executeTask(chargePayment, order);
```

```python
if ctx.patched("inventory-validation"):
    await ctx.execute_task(validate_inventory, order=order)
await ctx.execute_task(charge_payment, order=order)
```

`patched` is synchronous: the answer comes from the activation, with no round trip. It is the whole versioning API in workflow code.

**Errors that say what to do**

A divergence names the call and the two ways out:

```text
Run order-123 can't move to release 2026-12-20.1.
Call 0 (task-0) was ChargePayment in history; the new code calls ValidateInventory.
Either ship this as a plain release (the run stays on 2026-12-19.3 and finishes there),
or wrap the new call in ctx.patched("<id>") so the run takes the old path.
```

**CLI**

| Command | What it answers |
| --- | --- |
| `orcher release check <release> --queue <q>` | Which open runs move, which stay pinned, and why |
| `orcher release promote <release> --queue <q>` | Makes it current and prints the move plan from the last check |
| `orcher release status --queue <q>` | Open runs per release, and when each old release can be retired |
| `orcher release move <release> --queue <q>` | Manual move under the `manual` policy: the runs the last check found replay |
| `orcher release policy --queue <q> [--type <t>] [checked\|pinned\|manual]` | Shows or sets the move policy of a queue or a workflow type |
| `orcher patches --type <workflow>` | Open runs per patch branch, and which patches are safe to delete |
| `orcher history export --open --queue <q>` | Journals for the offline test helper |

**Test helper**

Each SDK ships `replay_histories(dir)`, built on the kernel’s existing replay tools (`kernel::encoded`). A team runs it in CI against exported journals, and the build fails with the same verdicts the engine check gives.

**UI**

- A release page with the check verdicts, grouped by the diverging call, so that a thousand pinned runs read as one problem.
- Per run: its release, its patch markers, and, when pinned, the call that diverged.
- A retire button on a release only when its drainage is zero.

## Rollout

Ship in four phases, each useful on its own. Everything rides on protocol version 4. Workers below 4 keep today’s behaviour and get no verify or candidate activations, so mixed fleets stay safe.

1. **Offline check.** Add a read-only `QueryService.GetReplayActivation` that returns the activation a worker would get for a run (whole journal, step-id scheme, history lineage) without claiming it. Add `orcher history export`, which writes open runs in the recorder's layout. Expose `replay_histories(dir)` in all three SDKs on the existing `kernel::encoded::resolve_recorded` and `check_recorded`. Repos: `protos`, `orcher`, `cli`, `sdk-rust`, `sdk-ts`, `sdk-py`. No kernel protocol change; this gives CI a gate before the engine check.
2. **Patches.** Add `Patch`, `recorded_patches` and `recorded_steps` to `protos`; add the kernel rule, validation and conformance tests to `sdk-core`; add `patched` to the SDKs; have the engine store markers and labels. Repos: `protos`, `sdk-core`, the three SDKs, `orcher`.
3. **Engine check.** Verify activations, a verdict table, `orcher release check` and `promote`, and the release page in `ui`. Repos: `protos`, `sdk-core`, `orcher`, `cli`, `ui`.
4. **Upgrade on activation.** Candidate activations, the atomic rebind on completion, move policies, and rollback. The manual `rebind` endpoint keeps working, and gains the check. Repos: `orcher`, `sdk-core`, `cli`, `docs`.

**Tests that must exist before phase 4 ships**

- A cross-SDK conformance suite: the same journals and the same workflow source in all three SDKs, with identical patch answers and verdicts.
- Old runs with no marker take the old branch. New runs record one marker at the right position. A replay never records a second marker.
- A run that grows between its check and its activation is checked again, never moved on a stale verdict.
- Kill a worker mid-candidate-activation: the run is still bound to exactly one release.
- Rollback leaves runs that only the new release can replay on that release.

**Open questions**

- Should `promote` refuse when the check pins more than a set share of runs, or only warn? I’d make it warn and require `--yes` above a threshold.
- How long are verdicts kept? Proposal: until the run ends or a newer release is checked.
- Engine-side replay. `kernel-protocol-v1.md` §12 lists an engine-side deployment. If the kernel can host workflow code (WASM), the check could run without candidate workers. Worth keeping the verdict format independent of where replay runs.
- Should `patched` take an optional description that the UI shows next to the branch counts?
