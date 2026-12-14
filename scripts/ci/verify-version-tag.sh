#!/usr/bin/env bash
set -euo pipefail

# Verifies a release tag before anything is published:
#   - plain semver with a leading v (vMAJOR.MINOR.PATCH[-prerelease])
#   - an annotated or lightweight tag whose commit is reachable from origin/main

tag="${1:-}"
if [[ -z "${tag}" ]]; then
  echo "❌ usage: verify-version-tag.sh <tag>"
  exit 1
fi

if [[ ! "${tag}" =~ ^v(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-[0-9A-Za-z.-]+)?$ ]]; then
  echo "❌ '${tag}' is not a version tag (vMAJOR.MINOR.PATCH)"
  exit 1
fi

if ! git rev-parse -q --verify "refs/tags/${tag}^{commit}" >/dev/null; then
  echo "❌ tag '${tag}' does not exist locally"
  exit 1
fi

if ! git merge-base --is-ancestor "refs/tags/${tag}^{commit}" "refs/remotes/origin/main"; then
  echo "❌ tag '${tag}' is not on main"
  exit 1
fi

echo "✅ '${tag}' is a version tag on main"
