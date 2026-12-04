#!/bin/bash
# Checks that the default and Docker Hub build contexts in an artifacts directory verify the Elasticsearch download
# against the checksums of the Linux tarballs in the same directory. Their Dockerfiles download the published tarballs,
# which are not reproducible between builds, so the contexts and tarballs must be published by the same build.
#
# Usage: verify-docker-context-checksums.sh <artifacts-dir> <version>, e.g. artifacts 9.5.0-SNAPSHOT

set -euo pipefail

ARTIFACTS="$1"
VERSION="$2"

contexts=("$ARTIFACTS/elasticsearch-$VERSION-docker-build-context"*.tar.gz "$ARTIFACTS/elasticsearch-$VERSION-docker-hub-build-context"*.tar.gz)
for context in "${contexts[@]}"; do
  dockerfile="$(tar -xzOf "$context" Dockerfile)"
  for arch in x86_64 aarch64; do
    checksum="$(sha512sum "$ARTIFACTS/elasticsearch-$VERSION-linux-$arch.tar.gz" | cut -d' ' -f1)"
    if ! grep -q "es_sha512='$checksum'" <<< "$dockerfile"; then
      echo "$context does not verify the download against the checksum of elasticsearch-$VERSION-linux-$arch.tar.gz" >&2
      exit 1
    fi
  done
  echo "$context: checksums match"
done
