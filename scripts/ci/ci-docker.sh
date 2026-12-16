#!/usr/bin/env bash
set -euo pipefail

# CI_DOCKER_DRY_RUN=true prints the tag plan and exits without logging in, building or pushing.
CI_DOCKER_DRY_RUN="${CI_DOCKER_DRY_RUN:-false}"

# check for necessary env vars
required=(
  DOMAIN GITHUB_REPO_REF GITHUB_SHA GITHUB_BRANCH
  CI_DOCKER_IMAGE CI_DOCKER_CONTEXT CI_DOCKERFILE CI_DOCKER_PLATFORM
  LATEST_BRANCH
)
if [[ ${CI_DOCKER_DRY_RUN} != 'true' ]]; then
  required+=(DOCKER_PASSWORD DOCKER_USER)
fi
for name in "${required[@]}"; do
  if [[ -z ${!name:-} ]]; then
    echo "❌ '${name}' env var not set"
    exit 1
  fi
done

onExit() {
  rc="$?"
  if [[ $rc == '0' ]]; then
    echo "✅ Successfully built and run images"
  else
    echo "❌ Failed to run Docker image"
  fi
}

trap onExit EXIT

echo "📝 Generating Image tags..."

# Obtain image
IMAGE_ID="${DOMAIN}/${GITHUB_REPO_REF}/${CI_DOCKER_IMAGE//[._-]*$//}"
IMAGE_ID=$(echo "${IMAGE_ID}" | tr '[:upper:]' '[:lower:]') # convert to lower case

# obtaining the version
SHA="$(echo "${GITHUB_SHA}" | head -c 6)"
# shellcheck disable=SC2001
BRANCH="$(echo "${GITHUB_BRANCH}" | sed 's/[._-]*$//')"
IMAGE_VERSION="${SHA}-${BRANCH}"

# Generate image references
COMMIT_IMAGE_REF="${IMAGE_ID}:${IMAGE_VERSION}"
BRANCH_IMAGE_REF="${IMAGE_ID}:${BRANCH}"
LATEST_IMAGE_REF="${IMAGE_ID}:latest"

# Optional release version (v1.2.3 -> image tag 1.2.3)
CI_DOCKER_VERSION="${CI_DOCKER_VERSION:-}"
CI_DOCKER_GHA_CACHE="${CI_DOCKER_GHA_CACHE:-false}"

echo "  ✅ Commit Image Ref: ${COMMIT_IMAGE_REF}"
echo "  ✅ Branch Image Ref: ${BRANCH_IMAGE_REF}"
echo "  ✅ Latest Image Ref: ${LATEST_IMAGE_REF}"

# 'latest' is only tagged for the LATEST_BRANCH (main)
tags=(-t "${COMMIT_IMAGE_REF}" -t "${BRANCH_IMAGE_REF}")
if [[ $BRANCH == "$LATEST_BRANCH" ]]; then
  echo "🔎 Detected branch is '${LATEST_BRANCH}', push 'latest' tag!"
  tags+=(-t "${LATEST_IMAGE_REF}")
fi

if [[ -n ${CI_DOCKER_VERSION} ]]; then
  tags+=(-t "${IMAGE_ID}:${CI_DOCKER_VERSION#v}")
  echo "  ✅ Version Image Ref: ${IMAGE_ID}:${CI_DOCKER_VERSION#v}"
fi

# Build cache: the GitHub Actions cache (type=gha), scoped per image. No external cache secret.
# A cache export failure (service outage) must never fail an otherwise good build.
cache=()
if [[ ${CI_DOCKER_GHA_CACHE} == 'true' ]]; then
  cache=(
    --cache-from "type=gha,scope=${CI_DOCKER_IMAGE}"
    --cache-to "type=gha,scope=${CI_DOCKER_IMAGE},mode=max,ignore-error=true"
  )
fi

if [[ ${CI_DOCKER_DRY_RUN} == 'true' ]]; then
  echo "ℹ️ Dry run: planned tags: ${tags[*]}"
  echo "ℹ️ Dry run: skipping login, build and push"
  exit 0
fi

# Login to GitHub Registry
echo "🔐 Logging into docker registry..."
echo "${DOCKER_PASSWORD}" | docker login "${DOMAIN}" -u "${DOCKER_USER}" --password-stdin
echo "✅ Successfully logged into docker registry!"

echo "🔨 Building Dockerfile..."
docker buildx build \
  "${CI_DOCKER_CONTEXT}" \
  -f "${CI_DOCKERFILE}" \
  --platform="${CI_DOCKER_PLATFORM}" \
  --push \
  "${cache[@]}" \
  "${tags[@]}"
echo "✅ Pushed branch image!"
