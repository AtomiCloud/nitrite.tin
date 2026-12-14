#!/usr/bin/env bash
set -euo pipefail

# Asserts every rendered Deployment/StatefulSet carries the drain budget:
# grace 18, preStop, readiness; Deployments also maxUnavailable 0 / maxSurge 1.
# Scope: tin workers (golang-chart). The bitnami livecache subchart is excluded: it is tracked as TIN-08.

chart="./infra/root_chart"
status=0

for landscape in lapras pichu; do
  rendered="$(helm template drain "${chart}" \
    --values "${chart}/values.yaml" \
    --values "${chart}/values.${landscape}.yaml" 2>/dev/null)"

  bad="$(yq eval-all '
    select((.kind == "Deployment" or .kind == "StatefulSet") and .metadata.labels."atomi.cloud/service" == "tin" and .metadata.name != "tin-livecache-master")
    | select(.spec.template.spec.terminationGracePeriodSeconds != 18
        or .spec.template.spec.containers[0].lifecycle.preStop == null
        or .spec.template.spec.containers[0].readinessProbe == null)
    | .metadata.name' - <<<"${rendered}")"
  if [[ -n "${bad}" ]]; then
    echo "❌ ${landscape}: missing grace/preStop/readiness: ${bad}"
    status=1
  fi

  bad="$(yq eval-all '
    select(.kind == "Deployment" and .metadata.labels."atomi.cloud/service" == "tin" and .metadata.name != "tin-livecache-master")
    | select(.spec.strategy.rollingUpdate.maxUnavailable != 0 or .spec.strategy.rollingUpdate.maxSurge != 1)
    | .metadata.name' - <<<"${rendered}")"
  if [[ -n "${bad}" ]]; then
    echo "❌ ${landscape}: Deployment strategy not 0/1: ${bad}"
    status=1
  fi

  count="$(yq eval-all 'select((.kind == "Deployment" or .kind == "StatefulSet") and .metadata.labels."atomi.cloud/service" == "tin" and .metadata.name != "tin-livecache-master") | .metadata.name' - <<<"${rendered}" | grep -c . || true)"
  [[ "${count}" -gt 0 ]] || { echo "❌ ${landscape}: no workloads rendered"; status=1; }
  echo "ℹ️ ${landscape}: checked ${count} workloads"
done

exit "${status}"
