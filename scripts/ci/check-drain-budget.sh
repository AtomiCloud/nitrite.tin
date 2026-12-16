#!/usr/bin/env bash
set -euo pipefail

# Asserts every rendered tin workload carries the drain budget, for EVERY distinct
# landscape profile with the optional workloads switched on:
#   Deployment/StatefulSet/CronJob (job pod template): grace 18, preStop, readiness
#   wiring (probe, ready file, emptyDir); Deployment also 0/1 surge.
# Presence is asserted per kind so an empty selection cannot pass vacuously.
# Scope: golang-chart workloads; the bitnami livecache subchart is excluded (TIN-08).

chart="./infra/root_chart"
status=0
kinds=("Deployment:.spec.template" "StatefulSet:.spec.template" "CronJob:.spec.jobTemplate.spec.template")

for landscape in lapras tauros pichu pikachu raichu; do
  rendered="$(helm template drain "${chart}" \
    --values "${chart}/values.yaml" \
    --values "${chart}/values.${landscape}.yaml" \
    --set ktmbcostbackfill.enabled=true --set spawner.enabled=true 2>/dev/null)" ||
    {
      echo "❌ ${landscape}: helm template failed"
      status=1
      continue
    }

  for entry in "${kinds[@]}"; do
    kind="${entry%%:*}"
    pod="${entry#*:}"
    mine="select(.kind == \"${kind}\" and .metadata.labels.\"atomi.cloud/service\" == \"tin\" and (.metadata.name | test(\"livecache\") | not))"

    count="$(yq eval-all "${mine} | .metadata.name" - <<<"${rendered}" | grep -c . || true)"
    if [[ ${count} -eq 0 ]]; then
      # StatefulSets are optional; Deployments and CronJobs must exist in every profile
      [[ ${kind} == "StatefulSet" ]] || {
        echo "❌ ${landscape}: no ${kind} rendered (selection would pass vacuously)"
        status=1
      }
      continue
    fi

    bad="$(yq eval-all "${mine}
      | select(${pod}.spec.terminationGracePeriodSeconds != 18 or ${pod}.spec.containers[0].lifecycle.preStop == null)
      | .metadata.name" - <<<"${rendered}")"
    [[ -z ${bad} ]] || {
      echo "❌ ${landscape}: ${kind} missing grace 18 / preStop: ${bad}"
      status=1
    }

    # readiness: probe present, NITRITE_READY_FILE set, and the file's directory is a writable emptyDir
    bad="$(yq eval-all "${mine}
      | select(${pod}.spec.containers[0].readinessProbe == null
            or ([${pod}.spec.containers[0].env[] | select(.name == \"NITRITE_READY_FILE\")] | length) != 1
            or ([${pod}.spec.volumes[] | select(.name == \"nitrite-run\" and .emptyDir != null)] | length) != 1
            or ([${pod}.spec.containers[0].volumeMounts[] | select(.name == \"nitrite-run\")] | length) != 1)
      | .metadata.name" - <<<"${rendered}")"
    [[ -z ${bad} ]] || {
      echo "❌ ${landscape}: ${kind} readiness wiring (probe/file/emptyDir) missing: ${bad}"
      status=1
    }

    if [[ ${kind} == "Deployment" ]]; then
      bad="$(yq eval-all "${mine}
        | select((.spec.strategy.type != \"Recreate\" and (.spec.strategy.rollingUpdate.maxUnavailable != 0 or .spec.strategy.rollingUpdate.maxSurge != 1))
              or (.spec.strategy.type == \"Recreate\" and (.metadata.name | test(\"terminator\") | not)))
        | .metadata.name" - <<<"${rendered}")"
      [[ -z ${bad} ]] || {
        echo "❌ ${landscape}: Deployment strategy must be RollingUpdate 0/1 (only the terminator may be Recreate): ${bad}"
        status=1
      }
      term="$(yq eval-all "${mine} | select(.metadata.name | test(\"terminator\")) | select(.spec.strategy.type != \"Recreate\") | .metadata.name" - <<<"${rendered}")"
      [[ -z ${term} ]] || {
        echo "❌ ${landscape}: the terminator Deployment must use the Recreate strategy: ${term}"
        status=1
      }
    fi
    echo "ℹ️ ${landscape}: ${kind} x${count} checked"
  done
done

exit "${status}"
