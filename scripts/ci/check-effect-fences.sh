#!/usr/bin/env bash
set -euo pipefail

# Asserts that the local landscapes render NO ticket-effect workers
# (buyer, reserver, loginer, withdrawer, terminator, recoverer). Offline: only `helm template`, no cluster.

chart="./infra/root_chart"
effects=("buyer" "reserver" "loginer" "withdrawer" "terminator" "recoverer")
status=0

for landscape in lapras tauros; do
  rendered="$(helm template fence "${chart}" \
    --values "${chart}/values.yaml" \
    --values "${chart}/values.${landscape}.yaml" 2>/dev/null)"
  clean=1
  for worker in "${effects[@]}"; do
    if grep -q "^# Source: root-chart/charts/${worker}/templates/" <<<"${rendered}"; then
      echo "❌ ${landscape}: ${worker} is rendered; ticket effects must be off locally"
      clean=0
      status=1
    fi
  done
  [[ "${clean}" = 1 ]] && echo "✅ ${landscape}: no ticket-effect workers rendered"
done

exit "${status}"
