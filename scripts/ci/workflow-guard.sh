#!/usr/bin/env bash
# Policy + lint guard for .github/workflows (runs in CI and locally):
#   nix develop .#ci -c ./scripts/ci/workflow-guard.sh
#
# - actionlint on every workflow (no wildcard runner labels)
# - GitHub-hosted runners only (ubuntu-*)
# - no secret other than the built-in GITHUB_TOKEN, no secrets: inherit
# - no pull_request_target, no live cloud/provider keys, no R2 cache
# - a permissions block on every workflow and job-level permissions on every job
set -euo pipefail
cd "$(dirname "$0")/../.."

shopt -s nullglob
files=(.github/workflows/*.yaml .github/workflows/*.yml)
fail=0
bad() {
  echo "❌ $1" >&2
  fail=1
}

if command -v actionlint >/dev/null 2>&1; then
  actionlint "${files[@]}" || fail=1
else
  echo "⚠️ actionlint not found on PATH: skipping lint (the policy checks below still run)"
fi

# secrets: only secrets.GITHUB_TOKEN
if grep -nE 'secrets\.[A-Za-z0-9_]+' "${files[@]}" | grep -vE 'secrets\.GITHUB_TOKEN'; then
  bad "a workflow reads a secret other than GITHUB_TOKEN"
fi
if grep -nE 'secrets:\s*inherit' "${files[@]}"; then
  bad "secrets: inherit is not allowed (only the built-in GITHUB_TOKEN may be used)"
fi
if grep -niE 'R2_KEY|r2\.cloudflarestorage|S3_KEY|AWS_(ACCESS|SECRET)|KTMB_[A-Z_]*(KEY|PASS|TOKEN|SECRET)' "${files[@]}"; then
  bad "a workflow references a cache/cloud/provider credential"
fi
if grep -nE 'pull_request_target' "${files[@]}"; then
  bad "pull_request_target is not allowed"
fi

# runners: GitHub-hosted only
if grep -nE '^\s*runs-on:' "${files[@]}" | grep -vE 'runs-on:\s*ubuntu-[0-9.]+(\s*#.*)?$'; then
  bad "only GitHub-hosted ubuntu-* runners are allowed"
fi
if grep -nE 'nscloud|namespacelabs:\s*.true.' "${files[@]}"; then
  bad "Namespace runners/caches are not allowed"
fi

# permissions: a top-level block per workflow, and one per job
for f in "${files[@]}"; do
  grep -qE '^permissions:' "$f" || bad "$f has no top-level permissions block"
  jobs=$(awk '/^jobs:/{j=1;next} j && /^  [A-Za-z0-9_-]+:\s*$/{n++} END{print n+0}' "$f")
  perms=$(awk '/^jobs:/{j=1;next} j && /^    permissions:/{n++} END{print n+0}' "$f")
  if [ "$jobs" != "$perms" ]; then
    # callers of a reusable workflow that need only the top-level read default may omit it
    uses=$(awk '/^jobs:/{j=1;next} j && /^    uses:/{n++} END{print n+0}' "$f")
    if [ "$uses" -lt "$jobs" ] || [ "$perms" -lt "$((jobs - uses))" ]; then
      bad "$f: every job that runs steps needs its own permissions block"
    fi
  fi
done

if [ "$fail" -ne 0 ]; then
  exit 1
fi
echo "✅ workflows ok"
