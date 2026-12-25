# The replay corpus

What released SDKs sent released engines, kept so the kernel keeps reading
it. Each snapshot is one SDK release's contract suite run against one engine
release:

```text
verify/corpus/<sdk>/<sdk version>+engine-<engine version>/
  recorded.json       the SDK, both versions and the day it was recorded
  replay/<sdk>/…      every activation and answer, laid out like ../vectors
  resolutions.json    what the kernel resolved each activation to when added
  index.json          the runs and their workflow types
```

A workflow that is open while its engine or SDK is upgraded is replayed by
the newer kernel from history the older one wrote. CI checks every snapshot
on every change:

- `tests/kernel_resolution.rs` resolves each activation and compares it with
  `resolutions.json`. Unlike `../vectors`, a snapshot is never blessed: a
  difference is a change to how open runs are read, and fails.
- `every_corpus_snapshot_replays` (src/state) replays each recorded run.
- `verify/tests/corpus.rs` runs the reference runtime against each snapshot
  with `orcher-verify vectors --vectors`.

## Append-only

A snapshot is never changed, renamed or deleted once it is merged
(`scripts/check-corpus-append-only.sh` fails a pull request that does). If
the kernel must read a snapshot differently, that is a protocol change: it
needs a new protocol version, not an edited snapshot. A snapshot leaves the
corpus only when its SDK release is past the support window in
[docs/compatibility.md](../../docs/compatibility.md), in a pull request that
does nothing else.

## Adding snapshots

The `record-corpus` workflow runs weekly, and by hand. It records the newest
release of each SDK against the newest engine release, for each pair not
recorded yet, and opens a pull request with the new snapshots.

To record one by hand, start an engine as the SDK's `contract/README.md`
asks, check out the SDK at its release tag, and run:

```sh
scripts/record-corpus.sh <rust|python|typescript> <sdk tag> <engine version> <sdk checkout>
```

which runs the contract suite with `ORCHER_RECORD_ACTIVATIONS` and then
`orcher-verify corpus-add`. `corpus-add` refuses a snapshot that exists.
