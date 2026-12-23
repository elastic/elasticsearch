#!/bin/bash

# Shared helpers for the elasticsearch-perf-artifacts pipeline, which builds Elasticsearch
# tarballs on demand for ES Perf benchmarking. See README.md in this directory.
# Sourced by generate-steps.sh and build.sh; not meant to be executed directly.

PERF_ARTIFACTS_BUCKET="${PERF_ARTIFACTS_BUCKET:-es-perf-es-build-eu-west-1}"
PERF_ARTIFACTS_REGION="${PERF_ARTIFACTS_REGION:-eu-west-1}"
PERF_ARTIFACTS_PREFIX="${PERF_ARTIFACTS_PREFIX:-elasticsearch}"
PERF_ARTIFACTS_BASE_URL="${PERF_ARTIFACTS_BASE_URL:-https://${PERF_ARTIFACTS_BUCKET}.s3.${PERF_ARTIFACTS_REGION}.amazonaws.com}"

# Exit codes used to route failures (see README.md):
#   1  code failure (the requested commit does not build) - caller's problem
#   2  request error (bad parameters, commit not allowed)  - caller's problem
#   10 infra failure (credentials, upload, ml-cpp resolution) - retried, then Core/Infra
# shellcheck disable=SC2034 # used by the scripts sourcing this file
PERF_EXIT_REQUEST_ERROR=2
# shellcheck disable=SC2034
PERF_EXIT_INFRA_ERROR=10

perf_fail() {
  local code="$1"
  shift
  echo "ERROR: $*" >&2
  exit "$code"
}

perf_validate_build_type() {
  case "$1" in
    snapshot | release) ;;
    *) perf_fail "$PERF_EXIT_REQUEST_ERROR" "BUILD_TYPE must be 'snapshot' or 'release', got '$1'" ;;
  esac
}

perf_validate_arch() {
  case "$1" in
    x86_64 | aarch64) ;;
    *) perf_fail "$PERF_EXIT_REQUEST_ERROR" "ARCHS entries must be 'x86_64' or 'aarch64', got '$1'" ;;
  esac
}

# Base Elasticsearch version of the checked out commit, e.g. 9.7.0
perf_es_base_version() {
  grep '^elasticsearch' build-tools-internal/version.properties | sed 's/elasticsearch *= *//g'
}

# Version as it appears in the artifact name: 9.7.0-SNAPSHOT for snapshot, 9.7.0 for release
perf_artifact_version() {
  local base_version="$1" build_type="$2"
  if [[ "$build_type" == "snapshot" ]]; then
    echo "${base_version}-SNAPSHOT"
  else
    echo "$base_version"
  fi
}

perf_tarball_name() {
  local artifact_version="$1" arch="$2"
  echo "elasticsearch-${artifact_version}-linux-${arch}.tar.gz"
}

perf_object_prefix() {
  local sha="$1" build_type="$2" arch="$3"
  echo "${PERF_ARTIFACTS_PREFIX}/${sha}/${build_type}/${arch}"
}

perf_object_url() {
  echo "${PERF_ARTIFACTS_BASE_URL}/$1"
}

# Succeeds if the complete artifact set (tarball, .sha512, build-info.json naming that tarball)
# is already published. build-info.json is uploaded last and acts as the completion marker;
# partial sets (e.g. an interrupted upload or a lifecycle-expired tarball) are rebuilt.
perf_artifact_complete() {
  local prefix="$1" tarball="$2"
  local base
  base="$(perf_object_url "$prefix")"
  curl -sfI -o /dev/null "${base}/${tarball}" || return 1
  curl -sfI -o /dev/null "${base}/${tarball}.sha512" || return 1
  curl -sf "${base}/build-info.json" | jq -e --arg t "$tarball" '.filename == $t' > /dev/null 2>&1 || return 1
}
