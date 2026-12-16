#!/usr/bin/env bash
set -euo pipefail

# Asserts every rendered tin workload (Deployment, StatefulSet, CronJob), for every
# landscape profile with optional workloads on: the four durian.cloud/* pod labels;
# POD_NAME and POD_UID from the downward API, defined BEFORE the
# OTEL_RESOURCE_ATTRIBUTES that expands them; and an attribute string using both.

chart="./infra/root_chart"
status=0
kinds=("Deployment:.spec.template" "StatefulSet:.spec.template" "CronJob:.spec.jobTemplate.spec.template")

for landscape in lapras tauros pichu pikachu raichu; do
  rendered="$(helm template obs "${chart}" \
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
    env="${pod}.spec.containers[0].env"
    labels="${pod}.metadata.labels"
    mine="select(.kind == \"${kind}\" and .metadata.labels.\"atomi.cloud/service\" == \"tin\" and (.metadata.name | test(\"livecache\") | not))"

    count="$(yq eval-all "${mine} | .metadata.name" - <<<"${rendered}" | grep -c . || true)"
    if [[ ${count} -eq 0 ]]; then
      [[ ${kind} == "StatefulSet" ]] || {
        echo "❌ ${landscape}: no ${kind} rendered (selection would pass vacuously)"
        status=1
      }
      continue
    fi

    bad="$(yq eval-all "${mine}
      | select(${labels}.\"durian.cloud/landscape\" == null or ${labels}.\"durian.cloud/platform\" == null
            or ${labels}.\"durian.cloud/service\" == null or ${labels}.\"durian.cloud/module\" == null)
      | .metadata.name" - <<<"${rendered}")"
    [[ -z ${bad} ]] || {
      echo "❌ ${landscape}: ${kind} missing durian.cloud labels: ${bad}"
      status=1
    }

    bad="$(yq eval-all "${mine}
      | select(([${env}[] | select(.name == \"POD_NAME\" and .valueFrom.fieldRef.fieldPath == \"metadata.name\")] | length) != 1
            or ([${env}[] | select(.name == \"POD_UID\" and .valueFrom.fieldRef.fieldPath == \"metadata.uid\")] | length) != 1
            or ([${env}[] | select(.name == \"OTEL_RESOURCE_ATTRIBUTES\" and (.value | contains(\"k8s.pod.uid=\$(POD_UID),k8s.pod.name=\$(POD_NAME)\")))] | length) != 1
            or ((${env} | map(.name) | join(\",\")) | test(\"POD_NAME.*POD_UID.*OTEL_RESOURCE_ATTRIBUTES\") | not))
      | .metadata.name" - <<<"${rendered}")"
    [[ -z ${bad} ]] || {
      echo "❌ ${landscape}: ${kind} POD_NAME/POD_UID/OTEL_RESOURCE_ATTRIBUTES wiring: ${bad}"
      status=1
    }
    echo "ℹ️ ${landscape}: ${kind} x${count} checked"
  done
done

exit "${status}"
