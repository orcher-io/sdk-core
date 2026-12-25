#!/usr/bin/env bash
# The replay corpus (verify/corpus) is append-only: a snapshot records what a
# released SDK sent a released engine, and the kernel must keep reading it
# exactly. A change may add snapshots (verify/corpus/<sdk>/<snapshot>/) but
# never change, rename or delete a file in one.
#
#   scripts/check-corpus-append-only.sh <base commit>
set -euo pipefail

base="$1"
changed="$(git diff --name-status --no-renames --diff-filter=DMT "$base"...HEAD -- ':(glob)verify/corpus/*/*/**')"
if [ -n "$changed" ]; then
  echo "The replay corpus is append-only; these files were changed or deleted:" >&2
  echo "$changed" >&2
  echo "Add a new snapshot instead (see verify/corpus/README.md)." >&2
  exit 1
fi
echo "verify/corpus: only additions"
