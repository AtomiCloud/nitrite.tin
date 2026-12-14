#!/usr/bin/env bash
set -euo pipefail

go mod tidy
SKIP=a-golang-ci-lint pre-commit run --all
