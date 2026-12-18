#!/bin/bash

set -euo pipefail

WORKFLOW="${DRA_WORKFLOW:-snapshot}"
BRANCH="${BUILDKITE_BRANCH:-}"

# Don't publish main branch to staging
if [[ ("$BRANCH" == "main" || "$BRANCH" == *.x) && "$WORKFLOW" == "staging" ]]; then
  exit 0
fi

echo --- Preparing

# TODO move this to image
sudo NEEDRESTART_MODE=l apt-get update -y
sudo NEEDRESTART_MODE=l apt-get install -y libxml2-utils python3.10-venv

# Branch used to resolve dependency manifests (beats, ml-cpp). Defaults to the
# current Buildkite branch, but is overridable so feature branches can point at
# a real release branch's manifests when testing DRA changes (the ml-cpp / beats
# DRA pipelines only build the actual release branches, so a feature branch would
# otherwise fail manifest lookup).
RM_BRANCH="${RM_BRANCH:-$BRANCH}"
if [[ "$RM_BRANCH" == "main" ]]; then
  RM_BRANCH=master
fi

ES_VERSION=$(grep elasticsearch build-tools-internal/version.properties | sed "s/elasticsearch *= *//g")
BASE_VERSION="$ES_VERSION"
echo "ES_VERSION=$ES_VERSION"

VERSION_SUFFIX=""
if [[ "$WORKFLOW" == "snapshot" ]]; then
  VERSION_SUFFIX="-SNAPSHOT"
fi

if [[ -n "${VERSION_QUALIFIER:-}" ]]; then
  ES_VERSION="${ES_VERSION}-${VERSION_QUALIFIER}"
  echo "Version qualifier specified. ES_VERSION=${ES_VERSION}."
fi

BEATS_BUILD_ID="$(./.ci/scripts/resolve-dra-manifest.sh beats "$RM_BRANCH" "$ES_VERSION" "$WORKFLOW")"
echo "BEATS_BUILD_ID=$BEATS_BUILD_ID"

ML_CPP_BUILD_ID="$(./.ci/scripts/resolve-dra-manifest.sh ml-cpp "$RM_BRANCH" "$ES_VERSION" "$WORKFLOW")"
echo "ML_CPP_BUILD_ID=$ML_CPP_BUILD_ID"

LICENSE_KEY_ARG=""
BUILD_SNAPSHOT_ARG=""
VERSION_QUALIFIER_ARG=""
BUILD_CACHE_PUSH_ARG="-Dorg.elasticsearch.build.cache.push=true"

if [[ "$WORKFLOW" == "staging" ]]; then
  LICENSE_KEY=$(mktemp -d)/license.key
  # Notice that only the public key is being read here, which isn't really secret
  vault read -field pubkey secret/ci/elastic-elasticsearch/migrated/license | base64 --decode > "$LICENSE_KEY"
  LICENSE_KEY_ARG="-Dlicense.key=$LICENSE_KEY"

  BUILD_SNAPSHOT_ARG="-Dbuild.snapshot=false"

  # Staging builds produce the artifacts that get released, so they must be built from source and never
  # load outputs from the shared remote build cache. This keeps cached outputs out of released code and
  # keeps release artifacts traceable to the commit. run-gradle.sh appends EXTRA_GRADLE_ARGS after the
  # default --build-cache, so --no-build-cache wins. Nothing is pushed either, as the cache is not used.
  export EXTRA_GRADLE_ARGS="${EXTRA_GRADLE_ARGS:-} --no-build-cache"
  BUILD_CACHE_PUSH_ARG=""
fi

if [[ -n "${VERSION_QUALIFIER:-}" ]]; then
  VERSION_QUALIFIER_ARG="-Dbuild.version_qualifier=$VERSION_QUALIFIER"
fi

echo --- install qemu for aarch64 docker image builds
# NOTE: qemu-v9.2.2 mishandles openat2(O_NOFOLLOW) on aarch64 (glibc tar's
# CVE-2025-45582 fix triggers this), causing "tar: ...: Cannot open: Invalid
# argument" during linux/arm64 cross builds. qemu-v10.2.3 has the upstream
# fix. See https://github.com/tonistiigi/binfmt/issues/285.
docker run --privileged --rm tonistiigi/binfmt:qemu-v10.2.3 --install all
docker buildx create --driver docker-container --use --bootstrap

echo --- Building release artifacts

# Snapshot builds push to the remote build cache so expensive cacheable outputs (notably the QEMU-emulated
# :distribution:tools:server-launcher:nativeImageLinuxAarch64, ~28 min) are reused by later DRA builds.
# Staging builds do not use the build cache at all (see above).
.ci/scripts/run-gradle.sh -Ddra.artifacts=true \
  $BUILD_CACHE_PUSH_ARG \
  -Ddra.artifacts.dependency.beats="${BEATS_BUILD_ID}" \
  -Ddra.artifacts.dependency.ml-cpp="${ML_CPP_BUILD_ID}" \
  -Ddra.workflow="$WORKFLOW" \
  -Dcsv="$WORKSPACE/build/distributions/dependencies-${ES_VERSION}${VERSION_SUFFIX}.csv" \
  $LICENSE_KEY_ARG \
  $BUILD_SNAPSHOT_ARG \
  $VERSION_QUALIFIER_ARG \
  buildReleaseArtifacts \
  exportCompressedDockerImages \
  exportDockerContexts \
  :nmcpZipAggregation \
  :prepareDraSnapshotMavenAggregation \
  :distribution:generateDependenciesReport

PATH="$PATH:${JAVA_HOME}/bin" # Required by the following script
if [[ -z "${VERSION_QUALIFIER:-}" ]]; then
x-pack/plugin/sql/connectors/tableau/package.sh asm qualifier="$VERSION_SUFFIX"
else
x-pack/plugin/sql/connectors/tableau/package.sh asm qualifier="-$VERSION_QUALIFIER"
fi

# remove the stale checksum — dractl generates a fresh one during artifact classification
rm "build/distributions/elasticsearch-jdbc-${ES_VERSION}${VERSION_SUFFIX}.taco.sha512"

# Allow other users access to read the artifacts so they are readable in the
# container
find "$WORKSPACE" -type f -path "*/build/distributions/*" -exec chmod a+r {} \;

# Allow other users write access to create checksum files
find "$WORKSPACE" -type d -path "*/build/distributions" -exec chmod a+w {} \;

# Publish the exploded maven aggregation tree to snapshots.elastic.co /
# artifacts.elastic.co. The maven tree is published directly from the workspace;
# GCS publication of all other artifacts is handled by the dra-prep plugin below.
echo --- Publishing maven aggregation to S3
DRA_WORKFLOW="$WORKFLOW" \
  .buildkite/scripts/dra-maven-publish.sh

echo --- Consolidating distribution artifacts for DRA staging
mkdir -p artifacts

# Each cp block below mirrors a non-maven entry in the release-manager project
# config at elastic/infra/cd/release/release-manager/project-configs/master/elasticsearch.gradle.
# Keep this in sync with that file when artifact types or paths change.
# The Maven Central compliant aggregation zip (elasticsearch-maven-aggregation) is included below
# so it stays part of the DRA artifacts. The DRA-shaped maven/javadoc trees are published to S3
# separately via dra-maven-publish.sh.

# Binary distributions
cp distribution/archives/windows-zip/build/distributions/*.zip                artifacts/
cp distribution/archives/linux-tar/build/distributions/*.tar.gz               artifacts/
cp distribution/archives/linux-aarch64-tar/build/distributions/*.tar.gz       artifacts/
cp distribution/archives/darwin-aarch64-tar/build/distributions/*.tar.gz      artifacts/
cp distribution/packages/deb/build/distributions/*.deb                        artifacts/
cp distribution/packages/aarch64-deb/build/distributions/*.deb                artifacts/
cp distribution/packages/rpm/build/distributions/*.rpm                        artifacts/
cp distribution/packages/aarch64-rpm/build/distributions/*.rpm                artifacts/

# Generic ZIPs and TACO
cp build/distributions/elasticsearch-maven-aggregation-*.zip                   artifacts/
cp x-pack/rest-resources-zip/build/distributions/*.zip                        artifacts/
cp build/distributions/rolling-upgrade-compatible-*.zip                        artifacts/
cp build/distributions/elasticsearch-jdbc-*.taco                               artifacts/

# Official plugins (plugins/ and x-pack/extras/plugins/)
for plugin in \
  analysis-icu analysis-kuromoji analysis-nori analysis-phonetic analysis-smartcn \
  analysis-stempel analysis-ukrainian discovery-azure-classic discovery-ec2 \
  discovery-gce mapper-annotated-text mapper-murmur3 mapper-size repository-hdfs store-smb
do
  cp "plugins/$plugin/build/distributions/"*.zip                               artifacts/
done
cp x-pack/extras/plugins/microsoft-graph-authz/build/distributions/*.zip      artifacts/

# Docker images and build contexts
cp distribution/docker/build/distributions/*.tar.gz                            artifacts/
# The contexts verify the downloaded distribution against the checksums of the tarballs built above, so they must be
# published together with these tarballs
.buildkite/scripts/verify-docker-context-checksums.sh artifacts "${ES_VERSION}${VERSION_SUFFIX}"

# CSV dependency report
cp "build/distributions/dependencies-${ES_VERSION}${VERSION_SUFFIX}.csv"      artifacts/

echo "Artifacts to be staged:"
ls -1 artifacts/

echo --- Uploading artifacts to Buildkite store
buildkite-agent artifact upload 'artifacts/*'

echo --- Uploading DRA pipeline steps
cat <<EOF | buildkite-agent pipeline upload
steps:
  - wait: ~

  - label: ":package: DRA Prep"
    key: dra-prep
    command: ".buildkite/scripts/stage_artifacts.sh"
    env:
      DRA_WORKFLOW: "${WORKFLOW}"
    agents:
      provider: gcp
      image: family/elasticsearch-ubuntu-2204
      machineType: n2-standard-8
      diskSizeGb: 100
    plugins:
      - elastic/dra-prep#v0.1.6:
          product_id: elasticsearch
          stack_version: "${BASE_VERSION}"
          workflow: "${WORKFLOW}"
          dependencies:
            - "beats:https://artifacts-${WORKFLOW}.elastic.co/beats/${BEATS_BUILD_ID}/manifest-${ES_VERSION}${VERSION_SUFFIX}.json"
            - "ml-cpp:https://artifacts-${WORKFLOW}.elastic.co/ml-cpp/${ML_CPP_BUILD_ID}/manifest-${ES_VERSION}${VERSION_SUFFIX}.json"

  - label: ":pipeline: DRA processing for elasticsearch / ${BASE_VERSION} / ${WORKFLOW}"
    trigger: unified-release-dra-processing
    async: true
    depends_on: dra-prep
    build:
      env:
        DRA_PRODUCT_ID: elasticsearch
        DRA_STACK_VERSION: "${BASE_VERSION}"
        DRA_WORKFLOW: "${WORKFLOW}"

  - trigger: elasticsearch-hadoop-dra-workflow
    label: "Trigger DRA staging workflow for elasticsearch-hadoop"
    async: true
    depends_on: dra-prep
    build:
      branch: "${BUILDKITE_BRANCH}"
      env:
        DRA_WORKFLOW: staging
        USE_PROD_DOCKER_CREDENTIALS: "true"
    if: build.env('DRA_WORKFLOW') == 'staging'
EOF
