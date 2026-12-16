#!/usr/bin/env bash
# Prints the highest remote vX.Y.Z release tag (empty when there is none).
set -euo pipefail
git ls-remote --tags --refs origin 'v[0-9]*.[0-9]*.[0-9]*' |
  awk '{sub("refs/tags/", "", $2); print $2}' |
  sort -V |
  tail -n 1
