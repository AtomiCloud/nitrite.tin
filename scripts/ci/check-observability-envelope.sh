#!/usr/bin/env bash
set -euo pipefail

# Asserts every rendered tin workload (Deployment, StatefulSet, CronJob) carries the
# four durian.cloud/* pod labels and the downward-API OTEL_RESOURCE_ATTRIBUTES.

chart="./infra/root_chart"
status=0

for landscape in lapras pichu; do
  rendered="$(helm template obs "${chart}" \
    --values "${chart}/values.yaml" \
    --values "${chart}/values.${landscape}.yaml" \
    --set ktmbcostbackfill.enabled=true 2>/dev/null)"

  # shellcheck disable=SC2016
  bad="$(yq eval-all '
    select((.kind == "Deployment" or .kind == "StatefulSet" or .kind == "CronJob")
      and .metadata.labels."atomi.cloud/service" == "tin" and .metadata.name != "tin-livecache-master")
    | (.spec.template // .spec.jobTemplate.spec.template) as $pod
    | select($pod.metadata.labels."durian.cloud/landscape" == null
        or $pod.metadata.labels."durian.cloud/platform" == null
        or $pod.metadata.labels."durian.cloud/service" == null
        or $pod.metadata.labels."durian.cloud/module" == null
        or ([$pod.spec.containers[0].env[] | select(.name == "OTEL_RESOURCE_ATTRIBUTES" and (.value | test("k8s.pod.uid=\$\(POD_UID\)")))] | length) != 1
        or ([$pod.spec.containers[0].env[] | select(.name == "POD_UID" and .valueFrom.fieldRef.fieldPath == "metadata.uid")] | length) != 1)
    | .metadata.name' - <<<"${rendered}")"
  if [[ -n "${bad}" ]]; then
    echo "❌ ${landscape}: missing durian.cloud labels / OTEL_RESOURCE_ATTRIBUTES: ${bad}"
    status=1
  fi

  count="$(yq eval-all 'select((.kind == "Deployment" or .kind == "StatefulSet" or .kind == "CronJob") and .metadata.labels."atomi.cloud/service" == "tin" and .metadata.name != "tin-livecache-master") | .metadata.name' - <<<"${rendered}" | grep -c . || true)"
  [[ "${count}" -gt 0 ]] || { echo "❌ ${landscape}: no workloads rendered"; status=1; }
  echo "ℹ️ ${landscape}: checked ${count} workloads"
done

exit "${status}"
