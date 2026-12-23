#!/bin/bash

# Build-and-upload step of the elasticsearch-perf-artifacts pipeline. Builds the Linux tarball for
# one arch from the checked out commit and publishes it to the ES Perf bucket. Uploaded by
# generate-steps.sh; see README.md in this directory.

set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

ARCH="${PERF_ARCH:?PERF_ARCH is required}"
BUILD_TYPE="${BUILD_TYPE:?BUILD_TYPE is required}"
SHA="${PERF_ES_COMMIT:?PERF_ES_COMMIT is required}"
ML_CPP_SOURCE="${ML_CPP_SOURCE:?ML_CPP_SOURCE is required}"
ML_CPP_WORKFLOW="${ML_CPP_WORKFLOW:?ML_CPP_WORKFLOW is required}"
ML_CPP_BUILD_ID="${ML_CPP_BUILD_ID:-}"

perf_validate_build_type "$BUILD_TYPE"
perf_validate_arch "$ARCH"

if [[ "$(git rev-parse HEAD)" != "$SHA" ]]; then
  perf_fail "$PERF_EXIT_INFRA_ERROR" "Checked out $(git rev-parse HEAD) but expected ${SHA}"
fi

BASE_VERSION="$(perf_es_base_version)"
ARTIFACT_VERSION="$(perf_artifact_version "$BASE_VERSION" "$BUILD_TYPE")"
TARBALL="$(perf_tarball_name "$ARTIFACT_VERSION" "$ARCH")"
PREFIX="$(perf_object_prefix "$SHA" "$BUILD_TYPE" "$ARCH")"

# Re-check inside the concurrency group: a concurrent request may have published it meanwhile.
if perf_artifact_complete "$PREFIX" "$TARBALL"; then
  echo "Already published: $(perf_object_url "${PREFIX}/${TARBALL}")"
  exit 0
fi

case "$ARCH" in
  x86_64) ARCHIVE_PROJECT=linux-tar ;;
  aarch64) ARCHIVE_PROJECT=linux-aarch64-tar ;;
esac

GRADLE_ARGS=()
if [[ "$BUILD_TYPE" == "release" ]]; then
  LICENSE_KEY="$(mktemp -d)/license.key"
  # Only the public key is read here, which isn't secret.
  vault read -field pubkey secret/ci/elastic-elasticsearch/migrated/license | base64 --decode > "$LICENSE_KEY" \
    || perf_fail "$PERF_EXIT_INFRA_ERROR" "Could not read the license public key"
  GRADLE_ARGS+=("-Dbuild.snapshot=false" "-Dlicense.key=${LICENSE_KEY}")
fi
if [[ "$ML_CPP_SOURCE" != "prelert" ]]; then
  GRADLE_ARGS+=(
    "-Ddra.artifacts=true"
    "-Ddra.workflow=${ML_CPP_WORKFLOW}"
    "-Ddra.artifacts.dependency.ml-cpp=${ML_CPP_BUILD_ID:?ML_CPP_BUILD_ID is required for DRA ml-cpp}"
  )
fi

echo "--- Building ${TARBALL}"
# No -Dorg.elasticsearch.build.cache.push: this pipeline only reads the remote build cache.
# A Gradle failure is treated as a code failure (exit 1) and reported to the caller.
.ci/scripts/run-gradle.sh "${GRADLE_ARGS[@]}" ":distribution:archives:${ARCHIVE_PROJECT}:assemble" || exit 1

DIST_DIR="distribution/archives/${ARCHIVE_PROJECT}/build/distributions"
TARBALL_PATH="${DIST_DIR}/${TARBALL}"
[[ -f "$TARBALL_PATH" ]] || perf_fail 1 "Expected ${TARBALL_PATH} was not built"
tar -tzf "$TARBALL_PATH" > /dev/null || perf_fail 1 "${TARBALL_PATH} is not a valid tarball"

echo "--- Preparing metadata"
(cd "$DIST_DIR" && sha512sum "$TARBALL" > "${TARBALL}.sha512")
jq -n \
  --arg filename "$TARBALL" \
  --arg version "$ARTIFACT_VERSION" \
  --arg build_type "$BUILD_TYPE" \
  --arg arch "$ARCH" \
  --arg commit "$SHA" \
  --arg branch "${BUILDKITE_BRANCH:-}" \
  --arg ml_cpp_source "$ML_CPP_SOURCE" \
  --arg ml_cpp_workflow "$ML_CPP_WORKFLOW" \
  --arg ml_cpp_build_id "$ML_CPP_BUILD_ID" \
  --arg buildkite_url "${BUILDKITE_BUILD_URL:-}" \
  --arg intake_green "${INTAKE_GREEN:-false}" \
  '{filename: $filename, version: $version, build_type: $build_type, arch: $arch, commit: $commit,
    branch: $branch, intake_green: ($intake_green == "true"),
    ml_cpp: {source: $ml_cpp_source, workflow: $ml_cpp_workflow, build_id: $ml_cpp_build_id},
    buildkite_url: $buildkite_url}' > "${DIST_DIR}/build-info.json"
cat "${DIST_DIR}/build-info.json"

echo "--- Publishing to s3://${PERF_ARTIFACTS_BUCKET}/${PREFIX}/"
# Credentials are fetched only after Gradle has finished and are scoped to the perf prefix.
VAULT_PATH="${PERF_ARTIFACTS_VAULT_AWS_PATH:-}"
[[ -n "$VAULT_PATH" ]] || perf_fail "$PERF_EXIT_INFRA_ERROR" "PERF_ARTIFACTS_VAULT_AWS_PATH is not configured"
AWS_CREDS="$(vault read -format=json "$VAULT_PATH")" || perf_fail "$PERF_EXIT_INFRA_ERROR" "Could not read AWS credentials from Vault"
AWS_KEY="$(echo "$AWS_CREDS" | jq -r .data.access_key)"
AWS_SECRET="$(echo "$AWS_CREDS" | jq -r .data.secret_key)"
AWS_TOKEN="$(echo "$AWS_CREDS" | jq -r '.data.security_token // empty')"
unset AWS_CREDS

upload() {
  local file="$1" content_type="$2"
  local headers=(-H "Content-Type: ${content_type}" -H "x-amz-content-sha256: UNSIGNED-PAYLOAD")
  if [[ -n "$AWS_TOKEN" ]]; then
    headers+=(-H "x-amz-security-token: ${AWS_TOKEN}")
  fi
  curl -sSf --retry 3 --retry-all-errors \
    --aws-sigv4 "aws:amz:${PERF_ARTIFACTS_REGION}:s3" \
    --user "${AWS_KEY}:${AWS_SECRET}" \
    "${headers[@]}" \
    -T "${DIST_DIR}/${file}" \
    "$(perf_object_url "${PREFIX}/${file}")" \
    || perf_fail "$PERF_EXIT_INFRA_ERROR" "Upload of ${file} failed"
}

upload "$TARBALL" application/gzip
upload "${TARBALL}.sha512" text/plain
# Completion marker; must be uploaded last.
upload build-info.json application/json

perf_artifact_complete "$PREFIX" "$TARBALL" || perf_fail "$PERF_EXIT_INFRA_ERROR" "Published artifacts are not publicly readable"

URL="$(perf_object_url "${PREFIX}/${TARBALL}")"
echo "Published ${URL}"
buildkite-agent meta-data set "perf-artifact-url-${ARCH}" "$URL"
buildkite-agent annotate --style success --context "perf-artifact-${ARCH}" "Published (${BUILD_TYPE}, ${ARCH}): ${URL}"
