#!/bin/bash

#
# Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
# or more contributor license agreements. Licensed under the "Elastic License
# 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
# Public License v 1"; you may not use this file except in compliance with, at
# your election, the "Elastic License 2.0", the "GNU Affero General Public
# License v3.0 only", or the "Server Side Public License, v 1".
#

set -euo pipefail

if [[ -z "$BUILDKITE_PULL_REQUEST_BASE_BRANCH" ]]; then
   echo "Not a pull request, skipping PR upgrade tests."
   exit 0
fi

# Identify the merge base of the current commit (branch) and the base branch of the pull request.
# PR upgrade tests are run from the merge base to the current commit.
git fetch origin $BUILDKITE_PULL_REQUEST_BASE_BRANCH
BASE_COMMIT=$(git merge-base origin/$BUILDKITE_PULL_REQUEST_BASE_BRANCH $BUILDKITE_COMMIT)

VERSION=$(sed -n 's/^elasticsearch[[:space:]]*=[[:space:]]*\(.*\)/\1/p' build-tools-internal/version.properties)

echo "Running PR upgrade tests from $BUILDKITE_PULL_REQUEST_BASE_BRANCH [$BASE_COMMIT] to $BUILDKITE_BRANCH [$BUILDKITE_COMMIT]."

# One job per bc-upgrade part; the count is `parts` in .ci/test-parts/bc-upgrade.json.
BC_UPGRADE_PARTS=$(jq -c 'if (.parts | type) == "number" and .parts >= 1 then [range(1; .parts + 1) | tostring] else error("no parts") end' .ci/test-parts/bc-upgrade.json)

cat << EOF | buildkite-agent pipeline upload
steps:
    - group: "pr-upgrade $BUILDKITE_PULL_REQUEST_BASE_BRANCH -> $BUILDKITE_BRANCH"
      steps:
        - label: "pr-upgrade-part-{{matrix.PART}}"
          command: .ci/scripts/run-gradle.sh -Dbwc.checkout.align=true -Dorg.elasticsearch.build.cache.push=true -Dignore.tests.seed -Dscan.capture-file-fingerprints -Dtests.bwc.main.version=${VERSION}-SNAPSHOT -Dtests.bwc.refspec.main=${BASE_COMMIT} bcUpgradeTestPart{{matrix.PART}}
          timeout_in_minutes: 300
          retry:
            automatic:
              - exit_status: -1
                limit: 2
                signal_reason: none
              - exit_status: 47
                limit: 3
                signal_reason: none
              - signal_reason: agent_stop
                limit: 2
          agents:
            provider: gcp
            image: family/elasticsearch-ubuntu-2404
            machineType: n4-standard-16
            diskType: hyperdisk-balanced
            buildDirectory: /dev/shm/bk
            preemptible: true
            spotZones: 'asia-south2-a,asia-south2-b,asia-south2-c,europe-west2-a,europe-west2-b,europe-west2-c,northamerica-northeast2-b,northamerica-northeast2-c,southamerica-east1-a,southamerica-east1-b,southamerica-east1-c'
          matrix:
            setup:
              PART: ${BC_UPGRADE_PARTS}
EOF
