# Vendored Bitnami Helm chart

An unmodified copy of the Bitnami chart that `infra/root_chart` depends on, so CI and
`helm dependency build` never pull from Docker Hub (`oci://registry-1.docker.io/bitnamicharts`).
GitHub-hosted runners pull Docker Hub anonymously from shared IPs and get throttled
(429 / 401), which broke CI across the nitrite repos.

| Chart | Version | Used as (alias) | Upstream OCI digest |
|---|---|---|---|
| redis | 18.6.1 | `livecache` | `sha256:a4e23fcc201149c22ed719f83f602eb78d23fcac1607cb9bc78e5afd8c4e768a` |

Source: `helm pull oci://registry-1.docker.io/bitnamicharts/redis --version 18.6.1`, unpacked
as-is (the directory is the chart root). It is byte-identical in content to the
`infra/root_chart/charts/redis-18.6.1.tgz` already committed. Do not edit these files; to update,
pull the new version, replace the directory, and bump `Chart.yaml` + `Chart.lock`.

**Licence:** Apache License 2.0 (the chart's `Chart.yaml` `annotations.licenses: Apache-2.0`;
Bitnami charts, Copyright Broadcom, Inc. and/or its subsidiaries). The licence text is in
`LICENSE` next to this file. Redistribution of unmodified copies is allowed under its terms.

Excluded from formatting and helm-docs (`nix/pre-commit.nix`, `.helmdocsignore`) so the copy
stays byte-identical to upstream.
