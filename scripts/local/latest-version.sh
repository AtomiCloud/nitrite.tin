#!/usr/bin/env bash
set -euo pipefail

# Prints "<name>: <latest version>" for an OCI image/chart or a Helm repo chart.
#   latest-version.sh oci <name> <oci-ref-without-docker://>
#   latest-version.sh helm <chart-name> <repo-name> <repo-url>

kind="${1:-}"

if [[ "${kind}" = "oci" ]]; then
  name="${2:?name required}"
  ref="${3:?oci ref required}"
  latest="$(skopeo list-tags "docker://${ref}" | jq -r '.Tags[]' | sort -V | grep -v "v0.0.0" | tail -n 1)"
  printf '%s: %s\n' "${name}" "${latest}"
elif [[ "${kind}" = "helm" ]]; then
  chart="${2:?chart name required}"
  repo="${3:?repo name required}"
  url="${4:?repo url required}"
  helm repo add "${repo}" "${url}" >/dev/null
  helm repo update >/dev/null
  latest="$(helm search repo "${repo}/${chart}" --versions --max-col-width=0 | grep "${repo}/${chart}" | head -n 1 | awk '{print $2}')"
  printf '%s: %s\n' "${chart}" "${latest}"
else
  echo "usage: latest-version.sh oci <name> <ref> | helm <chart> <repo> <url>" >&2
  exit 1
fi
