#!/usr/bin/env bash
set -euo pipefail

# The deploy chart (infra/root_chart) must build and render with ONLY published
# dependencies and produce strictly valid Kubernetes YAML, for every landscape
# profile with the optional workloads on.
#   1. no unpublished dev-only chart (nitrite.zinc / nitrite.helium root-chart,
#      which live in infra/dev_chart) in Chart.yaml or Chart.lock;
#   2. `helm template` succeeds with the committed charts/ (no network pull);
#   3. buyer.payEnabled is not true in any committed profile;
#   4. kubeconform -strict accepts the render (duplicate keys, unknown fields).
# CRDs without a published schema are skipped, not guessed.

chart="./infra/root_chart"
status=0

if grep -nE "nitrite\.(zinc|helium|tin)/" "${chart}/Chart.yaml" "${chart}/Chart.lock"; then
  echo "❌ deploy chart depends on an unpublished dev-only root-chart; move it to infra/dev_chart"
  status=1
fi

# the second buy fence must stay off in every committed profile; enabling it is an explicit owner action
for f in "${chart}"/values.yaml "${chart}"/values.*.yaml; do
  if [[ "$(yq eval '.buyer.appSettings.buyer.payEnabled // false' "${f}")" != "false" ]]; then
    echo "❌ ${f}: buyer.payEnabled must not be true in a committed profile"
    status=1
  fi
done

for landscape in lapras tauros pichu pikachu raichu; do
  rendered="$(helm template tin "${chart}" \
    --values "${chart}/values.yaml" \
    --values "${chart}/values.${landscape}.yaml" \
    --set tags.active=true --set ktmbcostbackfill.enabled=true --set spawner.enabled=true 2>&1)" ||
    {
      echo "❌ ${landscape}: helm template failed: ${rendered}"
      status=1
      continue
    }

  if ! out="$(kubeconform -strict -ignore-missing-schemas -summary <<<"${rendered}" 2>&1)"; then
    echo "❌ ${landscape}: kubeconform -strict rejected the render"
    echo "${out}"
    status=1
    continue
  fi
  echo "ℹ️  ${landscape}: $(tail -1 <<<"${out}")"
done

[[ ${status} -eq 0 ]] && echo "✅ deploy chart renders strictly in every landscape"
exit "${status}"
