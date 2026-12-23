#!/bin/bash

# Resolve step of the elasticsearch-perf-artifacts pipeline. Validates the request, skips
# artifacts that are already published, resolves the ml-cpp build once for all arch jobs and
# uploads one build-and-upload step per missing arch. See README.md in this directory.
#
# Inputs (build env):
#   BUILD_TYPE  snapshot (default) | release
#   ARCHS       comma separated, default "x86_64,aarch64"
# The commit to build is the commit of this Buildkite build (trigger with `commit:` and `branch:`).

set -euo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

BUILD_TYPE="${BUILD_TYPE:-snapshot}"
ARCHS="${ARCHS:-x86_64,aarch64}"
BRANCH="${BUILDKITE_BRANCH:?BUILDKITE_BRANCH is required}"

perf_validate_build_type "$BUILD_TYPE"
IFS=',' read -r -a ARCH_LIST <<< "$ARCHS"
for arch in "${ARCH_LIST[@]}"; do
  perf_validate_arch "$arch"
done

SHA="$(git rev-parse HEAD)"
echo "Requested ${BUILD_TYPE} build of ${SHA} (${BRANCH}) for ${ARCHS}"

echo "--- Checking that the commit is allowed"
# Only commits reachable from an upstream branch or an upstream pull request ref may be built.
# GitHub serves any SHA of the fork network by ID, so the checkout alone proves nothing.
if [[ "$BRANCH" =~ ^pull/([0-9]+)/head$ ]]; then
  PR_NUMBER="${BASH_REMATCH[1]}"
  # Same trust level as PR CI (.buildkite/pull-requests.json): only PRs from org members or collaborators.
  AUTHOR_ASSOCIATION="$(curl -sSf -H "Authorization: Bearer ${GH_TOKEN:?GH_TOKEN is required}" \
    "https://api.github.com/repos/elastic/elasticsearch/pulls/${PR_NUMBER}" | jq -r '.author_association')" \
    || perf_fail "$PERF_EXIT_INFRA_ERROR" "Could not look up pull request #${PR_NUMBER}"
  case "$AUTHOR_ASSOCIATION" in
    OWNER | MEMBER | COLLABORATOR) ;;
    *) perf_fail "$PERF_EXIT_REQUEST_ERROR" "Pull request #${PR_NUMBER} is from an external contributor (${AUTHOR_ASSOCIATION}); not allowed" ;;
  esac
  REF="refs/pull/${PR_NUMBER}/head"
else
  REF="refs/heads/${BRANCH}"
fi
git fetch --quiet origin "$REF" || perf_fail "$PERF_EXIT_REQUEST_ERROR" "Branch ${BRANCH} does not exist upstream"
git merge-base --is-ancestor "$SHA" FETCH_HEAD \
  || perf_fail "$PERF_EXIT_REQUEST_ERROR" "Commit ${SHA} is not reachable from upstream ${REF}"

BASE_VERSION="$(perf_es_base_version)"
ARTIFACT_VERSION="$(perf_artifact_version "$BASE_VERSION" "$BUILD_TYPE")"

echo "--- Checking for already published artifacts"
MISSING_ARCHS=()
for arch in "${ARCH_LIST[@]}"; do
  prefix="$(perf_object_prefix "$SHA" "$BUILD_TYPE" "$arch")"
  tarball="$(perf_tarball_name "$ARTIFACT_VERSION" "$arch")"
  if perf_artifact_complete "$prefix" "$tarball"; then
    echo "Already published: $(perf_object_url "${prefix}/${tarball}")"
    buildkite-agent annotate --style info --context "perf-artifact-${arch}" \
      "Already published (${BUILD_TYPE}, ${arch}): $(perf_object_url "${prefix}/${tarball}")"
  else
    MISSING_ARCHS+=("$arch")
  fi
done

if [[ ${#MISSING_ARCHS[@]} -eq 0 ]]; then
  echo "All requested artifacts are already published, nothing to build"
  exit 0
fi

echo "--- Checking whether the commit passed intake"
# Used to route failures: a commit that passed intake but fails here points at this pipeline
# or its environment, so Core/Infra gets notified.
INTAKE_GREEN=false
PASSED_BUILDS="$(curl -sSf -H "Authorization: Bearer ${BUILDKITE_API_TOKEN:?BUILDKITE_API_TOKEN is required}" \
  "https://api.buildkite.com/v2/organizations/elastic/pipelines/elasticsearch-intake/builds?commit=${SHA}&state=passed&per_page=1" \
  | jq 'length')" || PASSED_BUILDS=0
if [[ "$PASSED_BUILDS" -gt 0 ]]; then
  INTAKE_GREEN=true
fi
echo "intake_green=${INTAKE_GREEN}"
buildkite-agent meta-data set intake_green "$INTAKE_GREEN"

echo "--- Resolving ml-cpp"
# Resolved once so both arch jobs and their retries use the same ml-cpp build.
# The ml-cpp DRA workflow matches the build type: snapshot ml-cpp for snapshot builds, staging
# ml-cpp for release builds. Both are built from the same ml-cpp commit and differ only in naming.
# `master` is used as the ml-cpp branch for every ES branch; resolve-dra-manifest.sh falls back
# to the matching version branch when the version on master differs.
ML_CPP_BUILD_ID=""
ML_CPP_SOURCE=""
if [[ "$BUILD_TYPE" == "snapshot" ]]; then
  ML_CPP_WORKFLOW=snapshot
  # Prefer the exact ml-cpp build the ES snapshot DRA used for this commit, if DRA built it.
  ES_DRA_MANIFEST_URL="$(curl -sSf "https://artifacts-snapshot.elastic.co/elasticsearch/latest/${ARTIFACT_VERSION}.json" | jq -r '.manifest_url')" || ES_DRA_MANIFEST_URL=""
  if [[ -n "$ES_DRA_MANIFEST_URL" && "$ES_DRA_MANIFEST_URL" != "null" ]]; then
    ES_DRA_MANIFEST="$(curl -sSf "$ES_DRA_MANIFEST_URL")" || ES_DRA_MANIFEST=""
    if [[ -n "$ES_DRA_MANIFEST" && "$(echo "$ES_DRA_MANIFEST" | jq -r '.projects.elasticsearch.commit_hash')" == "$SHA" ]]; then
      ML_CPP_BUILD_ID="$(echo "$ES_DRA_MANIFEST" \
        | jq -r '.projects.elasticsearch.dependencies[] | select(.prefix == "ml-cpp") | .build_uri' \
        | sed -E 's#.*/ml-cpp/([^/]+)/.*#\1#')"
      ML_CPP_SOURCE=dra-es-manifest
    fi
  fi
  if [[ -z "$ML_CPP_BUILD_ID" ]]; then
    ML_CPP_BUILD_ID="$(.ci/scripts/resolve-dra-manifest.sh ml-cpp master "$BASE_VERSION" snapshot)" || ML_CPP_BUILD_ID=""
    ML_CPP_SOURCE=dra-latest
  fi
  if [[ -z "$ML_CPP_BUILD_ID" || "$ML_CPP_BUILD_ID" == "null" ]]; then
    # Non-DRA ml-cpp snapshot from prelert-artifacts, as used by intake and PR builds.
    echo "No ml-cpp DRA snapshot for ${BASE_VERSION}, falling back to the prelert snapshot"
    ML_CPP_BUILD_ID=""
    ML_CPP_SOURCE=prelert
  fi
else
  ML_CPP_WORKFLOW=staging
  ML_CPP_BUILD_ID="$(.ci/scripts/resolve-dra-manifest.sh ml-cpp master "$BASE_VERSION" staging)" || ML_CPP_BUILD_ID=""
  ML_CPP_SOURCE=dra-latest
  # No prelert fallback: prelert has no release builds of unreleased versions. Never fall back
  # to an ml-cpp of a different version, which can break the controller protocol check.
  if [[ -z "$ML_CPP_BUILD_ID" || "$ML_CPP_BUILD_ID" == "null" ]]; then
    perf_fail "$PERF_EXIT_INFRA_ERROR" "No ml-cpp staging build for version ${BASE_VERSION}. This is expected right after a version bump until ml-cpp publishes the new version."
  fi
fi
echo "ml-cpp: source=${ML_CPP_SOURCE} workflow=${ML_CPP_WORKFLOW} build_id=${ML_CPP_BUILD_ID:-n/a}"

notify_block() {
  local arch="$1"
  # Failures on commits that passed intake point at this pipeline or its environment.
  if [[ "$INTAKE_GREEN" == "true" ]]; then
    cat <<EOF
    notify:
      - slack:
          channels:
            - "#es-core-infra-alerts"
          message: "elasticsearch-perf-artifacts failed for intake-green commit ${SHA} (${BUILD_TYPE}, ${arch}): ${BUILDKITE_BUILD_URL:-}"
        if: step.outcome == "hard_failed"
EOF
  fi
}

agents_for() {
  case "$1" in
    x86_64)
      cat <<EOF
    agents:
      provider: gcp
      image: family/elasticsearch-ubuntu-2404
      machineType: custom-32-98304
      buildDirectory: /dev/shm/bk
EOF
      ;;
    aarch64)
      # Native ARM build avoids the slow QEMU build of the aarch64 server-launcher native image.
      cat <<EOF
    agents:
      provider: aws
      imagePrefix: elasticsearch-ubuntu-2404-aarch64
      instanceType: m6g.8xlarge
      diskSizeGb: 350
      diskType: gp3
      diskName: /dev/sda1
EOF
      ;;
  esac
}

echo "--- Uploading build steps for: ${MISSING_ARCHS[*]}"
{
  echo "steps:"
  for arch in "${MISSING_ARCHS[@]}"; do
    cat <<EOF
  - label: ":elasticsearch: ${BUILD_TYPE} tarball ${arch} @ ${SHA:0:12}"
    key: "perf-build-${arch}"
    command: .buildkite/scripts/perf-artifacts/build.sh
    timeout_in_minutes: 120
    concurrency_group: "perf-artifacts/${SHA}/${BUILD_TYPE}/${arch}"
    concurrency: 1
    env:
      PERF_ARCH: "${arch}"
      PERF_ES_COMMIT: "${SHA}"
      BUILD_TYPE: "${BUILD_TYPE}"
      ML_CPP_SOURCE: "${ML_CPP_SOURCE}"
      ML_CPP_WORKFLOW: "${ML_CPP_WORKFLOW}"
      ML_CPP_BUILD_ID: "${ML_CPP_BUILD_ID}"
      INTAKE_GREEN: "${INTAKE_GREEN}"
    retry:
      automatic:
        - exit_status: -1
          limit: 2
        - exit_status: 255
          limit: 2
        - exit_status: ${PERF_EXIT_INFRA_ERROR}
          limit: 2
EOF
    agents_for "$arch"
    notify_block "$arch"
  done
} | buildkite-agent pipeline upload
