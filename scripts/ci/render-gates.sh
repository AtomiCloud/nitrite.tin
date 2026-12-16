#!/usr/bin/env bash
set -euo pipefail

# Every render/policy gate that needs no cluster, in one place (CI and local):
#   nix develop .#ci -c ./scripts/ci/render-gates.sh
cd "$(dirname "$0")/../.."

./scripts/ci/check-effect-fences.sh
./scripts/ci/check-drain-budget.sh
./scripts/ci/check-observability-envelope.sh
./scripts/ci/check-deploy-render.sh
./scripts/ci/test-verify-version-tag.sh
echo "✅ render gates ok"
