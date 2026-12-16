# CI / CD / Release (GitHub Actions)

Follows the AtomiCloud standard (`AtomiCloud/shared` `docs/developer/standard/ci-cd.md`): three
orchestrator workflows that call `⚡reusable-*.yaml` workflows, each running a script from
`scripts/ci/` inside `nix develop` (so every step is reproducible locally).

| Workflow                 | Trigger                                | Does                                                                                                                                                                                |
| ------------------------ | -------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ci.yaml`                | every push                             | pre-commit, workflow guard (actionlint + policy), unit tests, integration tests, render gates, then a multi-arch image build pushed to `ghcr.io/atomicloud/nitrite.tin/nitrite-tin` |
| `release.yaml`           | `workflow_run` of CI success on `main` | semantic-release (version, changelog, tag), then dispatches CD for the new tag                                                                                                      |
| `cd.yaml`                | tag `vX.Y.Z` (or dispatch by Release)  | version-tagged image (`X.Y.Z`), then the deploy Helm chart to `oci://ghcr.io/atomicloud/nitrite.tin`                                                                                |
| `🛡️merge-gatekeeper.yml` | PR to `main`                           | waits for the required checks                                                                                                                                                       |

Local equivalents (all inside `nix develop .#ci -c ...`):

- `./scripts/ci/pre-commit.sh`
- `./scripts/ci/workflow-guard.sh`
- `./scripts/ci/test.sh unit` and `./scripts/ci/test.sh integration` (coverprofile in `reports/<tier>/`)
- `./scripts/ci/render-gates.sh` (effect fences, drain budget, observability envelope, deploy chart with `kubeconform -strict`, version-tag check)

## Rules this setup keeps

- GitHub-hosted `ubuntu-22.04` runners only. No Namespace runners or caches.
- The only secret is the built-in `GITHUB_TOKEN`. No `secrets: inherit`, no R2/S3 cache credentials,
  no provider keys. Docker layers use the GitHub Actions cache (`type=gha`).
- Least privilege: workflows default to `contents: read`; only image and chart publish jobs get
  `packages: write`; only the release job gets `contents/issues/pull-requests: write` and `actions: write`.
- Real KTMB is never contacted: tests use mocks, fixtures and in-process Redis, `-tags live` is never
  run, and no KTMB credential exists in CI.
- Matrix and user inputs reach scripts through `env:`, never interpolated into `run:`.
- Action pins follow R9: major tags for trusted actions (AtomiCloud, `actions/`), a full commit SHA
  with the tag as a comment for non-trusted ones (`upsidr/merge-gatekeeper`).
- `scripts/ci/workflow-guard.sh` enforces the policy above and runs actionlint in CI.
- The chart is published only for a plain `vX.Y.Z` tag whose commit is on `main`
  (`scripts/ci/verify-version-tag.sh`).

## Notes for the operator

- A tag pushed with `GITHUB_TOKEN` does not start workflows, so the Release workflow dispatches
  `cd.yaml` for the tag it created (`scripts/ci/latest-tag.sh` compares tags before and after).
- semantic-release pushes the `release:` commit and tag to `main` with `GITHUB_TOKEN`; if branch
  protection blocks that, allow `github-actions[bot]` to bypass it for this repository.
- First push of an image creates the ghcr package linked to this repository; set the package
  visibility there if the cluster pulls anonymously.
