#!/bin/bash
#
# Check out a branch that is ahead of the PR's target branch and run its backwards compatibility
# tests, but build the old-version snapshot from the PR head instead of from the tip of the target
# branch. See .buildkite/pipelines/pull-request/later-branch-bwc.yml.

set -euo pipefail

# The bwc part count in a checkout's .ci/test-parts/bwc.json, or nothing if it has none.
bwc_part_count() {
  sed -n 's/^[[:space:]]*"parts":[[:space:]]*\([0-9][0-9]*\).*/\1/p' .ci/test-parts/bwc.json 2>/dev/null | head -n 1 || true
}

# The later branch's bwc parts that matrix part $1 runs, given $2 parts in the matrix and $3 parts on
# the later branch. The matrix comes from the PR's own part count, which the later branch can differ
# from: parts past the later branch's count run nothing, and the matrix's last part also runs the
# later branch's extra parts.
bwc_parts_to_run() {
  local part="$1" matrix_parts="$2" later_parts="$3"
  if ((part > later_parts)); then
    return 0
  fi
  if ((part == matrix_parts)); then
    seq "$part" "$later_parts"
  else
    echo "$part"
  fi
}

main() {
  PR_SHA="${BUILDKITE_COMMIT:-}"
  TARGET_BRANCH="${BUILDKITE_PULL_REQUEST_BASE_BRANCH:-${GITHUB_PR_TARGET_BRANCH:-}}"
  TARGET_VERSION=$(sed -n 's/^elasticsearch[[:space:]]*=[[:space:]]*//p' build-tools-internal/version.properties)
  MATRIX_PARTS=$(bwc_part_count)

  if [[ -z "$PR_SHA" || -z "$TARGET_BRANCH" || -z "$TARGET_VERSION" || -z "$MATRIX_PARTS" ]]; then
    echo "Could not determine the PR commit [$PR_SHA], target branch [$TARGET_BRANCH], version [$TARGET_VERSION] and bwc part count [$MATRIX_PARTS]"
    exit 1
  fi

  echo "--- Preparing $LATER_BRANCH checkout to test $TARGET_BRANCH ($TARGET_VERSION) at $PR_SHA"

  # Pin the PR head to a ref before we leave it. Buildkite fetches the pull request into FETCH_HEAD and
  # checks it out detached, so no ref points at the commit, and the bwc checkout is a clone of this
  # workspace, which only carries objects that are reachable from a ref.
  git branch --force "later-branch-bwc-pr-${BUILDKITE_BUILD_NUMBER}" "$PR_SHA"

  git fetch --no-tags --quiet origin "$LATER_BRANCH"
  git checkout --force -B "$LATER_BRANCH" "origin/$LATER_BRANCH"

  # The workspace is on the later branch now, but buildkite still describes the pull request. Anything
  # resolving a base ref from the environment, such as the transport version resources, has to compare
  # against the branch we are actually building.
  export BUILDKITE_PULL_REQUEST_BASE_BRANCH="$LATER_BRANCH"

  local later_parts tasks=() part
  later_parts=$(bwc_part_count)
  later_parts="${later_parts:-$MATRIX_PARTS}"
  for part in $(bwc_parts_to_run "$BWC_PART" "$MATRIX_PARTS" "$later_parts"); do
    tasks+=("v${TARGET_VERSION}#bwcTestPart${part}")
  done
  if [[ ${#tasks[@]} -eq 0 ]]; then
    echo "$LATER_BRANCH has $later_parts bwc parts, so part $BWC_PART has nothing to run"
    exit 0
  fi

  # -Dtests.bwc.mode=gradle is required: under "auto" the build may download a prebuilt DRA snapshot,
  # whose lookup keys off elastic/<branch> rather than the refspec below, and we would end up testing
  # the tip of the target branch while appearing to pass.
  .ci/scripts/run-gradle.sh \
    -Dignore.tests.seed \
    -Dtests.bwc.mode=gradle \
    -Dtests.bwc.git_fetch_latest=false \
    "-Dbwc.refspec.${TARGET_BRANCH}=${PR_SHA}" \
    "${tasks[@]}"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
