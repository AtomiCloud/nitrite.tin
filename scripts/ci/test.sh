#!/usr/bin/env bash
set -euo pipefail

# Usage: scripts/ci/test.sh <unit|integration>
# One coverprofile per test tier at reports/<tier>/coverage.out (never one merged file).
# Deterministic tiers only: live vendor checks (-tags live) are never run here.
tier="${1:?usage: test.sh <unit|integration>}"

case "${tier}" in
unit) task="test:unit" ;;
integration) task="test:int" ;;
*)
  echo "unknown tier '${tier}' (expected unit|integration)" >&2
  exit 1
  ;;
esac

out="reports/${tier}"
rm -rf "${out}"

pls "${task}"

if [[ ! -s "${out}/coverage.out" ]]; then
  echo "no coverage report produced for ${tier}" >&2
  exit 1
fi
echo "wrote ${out}/coverage.out"
