#!/usr/bin/env bash
set -euo pipefail

# The CI gate must be self-contained: every tool its steps call has to come from
# the shell it runs in (nix develop .#ci), not from the workstation.

missing=0
for tool in go pls helm yq jq git shellcheck golangci-lint kubeconform actionlint; do
  if ! command -v "${tool}" >/dev/null 2>&1; then
    echo "❌ ${tool} is not on PATH in this shell"
    missing=1
  fi
done

[[ "${missing}" -eq 0 ]] && echo "✅ CI tools present"
exit "${missing}"
