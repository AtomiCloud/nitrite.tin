# tin-dev-chart (local dev only)

Brings up zinc and helium beside a local tin (Tilt, `lapras`/`tauros`). Their
`root-chart` packages are **not published**, so they are not dependencies of the
deploy chart (`infra/root_chart`), which must build with `helm dependency build`
for Argo CD. `scripts/ci/check-deploy-render.sh` fails if they come back.

```bash
helm dependency update infra/dev_chart
helm template tin-dev infra/dev_chart -f infra/dev_chart/values.yaml -f infra/dev_chart/values.lapras.yaml
```
