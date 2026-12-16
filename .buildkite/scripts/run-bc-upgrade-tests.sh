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

if [[ "${SKIP_BC_UPGRADE_TESTS:-}" == "true" ]]; then
  echo "SKIP_BC_UPGRADE_TESTS is set. Skipping BC upgrade tests."
  exit 0
fi

echo "Selecting the most recent build from branch [$BUILDKITE_BRANCH]."

# Select the most recent build from the current branch.
# We collect snapshots, order by date, then collect BCs, order by date, and concat them; then we select the last.
# So if we have one (or more) BC, we will always prefer to use that. Otherwise we will use the latest snapshot.
MANIFEST_URL="$(curl -s https://elastic-release-api.s3.us-west-2.amazonaws.com/public/future-releases.json |
jq ".releases[] |
select(.branch == \"$BUILDKITE_BRANCH\") |
select(.active_release == true) |
((.snapshots | to_entries | sort_by(.value.completed_at)) +
(.build_candidates | to_entries | sort_by(.value.completed_at))) |
last | .value.manifest_url")"

if [[ -z "$MANIFEST_URL" ]] || [[ "$MANIFEST_URL" == "null" ]]; then
   echo "No snapshots or build candidates for branch [$BUILDKITE_BRANCH]."
   echo "Skipping BC upgrade tests."
   exit 0
fi

echo "Getting build manifest from [$MANIFEST_URL]"

# Note: we use eval to perform variable substitution for the curl arguments, and command substitution to
# set the output variable. Double quotes are not enough in this case.
MANIFEST="$(eval "curl -s $MANIFEST_URL")"
if [[ -z "$MANIFEST" ]]; then
   echo "Cannot get the build manifest from [$MANIFEST_URL]"
   exit 1
fi

CURRENT_VERSION=$(sed -n 's/^elasticsearch[[:space:]]*=[[:space:]]*\(.*\)/\1/p' build-tools-internal/version.properties)

BC_VERSION=$(echo "$MANIFEST" | jq -r .version)
BC_BUILD_ID=$(echo "$MANIFEST" | jq -r .build_id)
BC_COMMIT_HASH=$(echo "$MANIFEST" | jq -r .projects.elasticsearch.commit_hash)

if [ "$CURRENT_VERSION-SNAPSHOT" != "$BC_VERSION" ]; then
    echo "Version [$BC_VERSION] of BC (or snapshot) does not match current version [$CURRENT_VERSION] of branch [$BUILDKITE_BRANCH]."
    echo "Skipping BC upgrade tests."
    exit 0
fi

echo "Running BC upgrade tests on $BUILDKITE_BRANCH [$BC_VERSION] using BC (or snapshot) build of commit [$BC_COMMIT_HASH] with build id [$BC_BUILD_ID]."

# One job per bc-upgrade part; the count is `parts` in .ci/test-parts/bc-upgrade.json.
BC_UPGRADE_PARTS=$(jq -c 'if (.parts | type) == "number" and .parts >= 1 then [range(1; .parts + 1) | tostring] else error("no parts") end' .ci/test-parts/bc-upgrade.json)

cat <<EOF | buildkite-agent pipeline upload
steps:
  - group: "bc-upgrade $BC_BUILD_ID -> $BUILDKITE_BRANCH"
    steps:
      - label: "bc-upgrade-tests-part{{matrix.PART}}"
        command: .ci/scripts/run-gradle.sh -Dbwc.checkout.align=true -Dorg.elasticsearch.build.cache.push=true -Dignore.tests.seed -Dscan.capture-file-fingerprints -Dtests.bwc.main.version=${BC_VERSION} -Dtests.bwc.refspec.main=${BC_COMMIT_HASH} bcUpgradeTestPart{{matrix.PART}}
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
