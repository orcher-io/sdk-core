#!/usr/bin/env bash
# Records one SDK release's contract suite against an engine that is already
# running, into the replay corpus (verify/corpus, see verify/README.md).
#
#   scripts/record-corpus.sh <sdk> <sdk tag> <engine version> <sdk checkout>
#
# <sdk checkout> is the SDK's repository at <sdk tag>. The engine listens on
# ORCHER_SERVER_URL (default http://localhost:50051) with
# ORCHER_DURABLE_TASK_FAILURE=true and short heartbeat timeouts, as the
# contract suites' READMEs ask. The worker records every activation and
# answer (ORCHER_RECORD_ACTIVATIONS); orcher-verify corpus-add then adds them
# as verify/corpus/<sdk>/<version>+engine-<engine version>/, which is never
# changed after.
#
# A scenario that fails is recorded too: the runs are what that release did
# against that engine, which is what the kernel must keep reading.
set -euo pipefail

sdk="$1" tag="$2" engine="$3" checkout="$(cd "$4" && pwd)"
core="$(cd "$(dirname "$0")/.." && pwd)"
recording="$(mktemp -d)"

cargo build -q --release -p orcher-verify --manifest-path "$core/Cargo.toml"
verify="$core/target/release/orcher-verify"

cd "$checkout"
export ORCHER_RECORD_ACTIVATIONS="$recording"
# The suite's driver is this checkout's orcher-verify, not the revision the
# release pinned: what is recorded is the SDK's worker, and the driver must
# know what the engine expects now (an older one called actors in the wrong
# namespace).
export ORCHER_VERIFY="$verify"
case "$sdk" in
  rust)
    contract/run.sh || echo "record-corpus: the contract suite failed; its runs are recorded anyway" >&2
    ;;
  python)
    python -m venv "$recording.venv"
    # shellcheck disable=SC1091
    . "$recording.venv/bin/activate"
    pip install -q "maturin>=1.4,<2.0"
    maturin develop -q --release --extras dev
    contract/run.sh || echo "record-corpus: the contract suite failed; its runs are recorded anyway" >&2
    ;;
  typescript)
    npm ci --ignore-scripts
    npm run build:native --workspace packages/sdk
    npm run build:ts --workspace packages/sdk
    contract/run.sh || echo "record-corpus: the contract suite failed; its runs are recorded anyway" >&2
    ;;
  *)
    echo "record-corpus: no recipe for SDK $sdk" >&2
    exit 2
    ;;
esac
unset ORCHER_RECORD_ACTIVATIONS ORCHER_VERIFY

cd "$core"
"$verify" corpus-add --from "$recording" --sdk "$sdk" \
  --sdk-version "${tag#v}" --engine-version "${engine#v}" --corpus verify/corpus
