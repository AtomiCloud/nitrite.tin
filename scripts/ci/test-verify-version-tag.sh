#!/usr/bin/env bash
set -euo pipefail

# Offline test of verify-version-tag.sh in a throwaway repository.

verify="$(pwd)/scripts/ci/verify-version-tag.sh"
work="$(mktemp -d)"
trap 'rm -rf "${work}"' EXIT
cd "${work}"

git init -q -b main .
git config user.email t@example.test
git config user.name t
git -c core.hooksPath=/dev/null -c commit.gpgsign=false commit -q --allow-empty -m "main commit"
git update-ref refs/remotes/origin/main HEAD
git tag v1.2.3
git tag vNEXT
git checkout -q -b side
git -c core.hooksPath=/dev/null -c commit.gpgsign=false commit -q --allow-empty -m "side commit"
git tag v9.9.9

expect_ok() { "${verify}" "$1" >/dev/null || {
  echo "❌ expected '$1' to pass"
  exit 1
}; }
expect_fail() { if "${verify}" "$1" >/dev/null 2>&1; then
  echo "❌ expected '$1' to fail"
  exit 1
fi; }

expect_ok v1.2.3
expect_fail vNEXT
expect_fail v9.9.9
expect_fail v1.2
expect_fail 1.2.3
expect_fail ""
expect_fail v1.2.3-
echo "✅ verify-version-tag behaves"
