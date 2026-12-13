#!/bin/bash

# The Windows counterpart of packer_cache.sh. elastic/ci-agent-images runs it while baking the
# Windows agent images, from a checkout of main, to provision what Windows CI jobs would otherwise
# download at job time: the Gradle distribution, the JDK the Gradle daemon runs on and the Java
# toolchains of the tasks those jobs run.
#
# Unlike packer_cache.sh it doesn't run resolveAllDependencies, which also compiles the
# multi-release jar projects and builds BWC distributions. It runs Gradle with --dry-run, so no task
# runs. Gradle still resolves the toolchains of the tasks, provisioning the missing ones, because
# the build looks them up while it creates the tasks.
#
# Gradle uses the JDK in JAVA_HOME for tasks that need that Java version instead of downloading one,
# so each branch runs Gradle the way each kind of Windows CI job does:
# - .buildkite/scripts/windows-run-gradle.sh sets JAVA_HOME to ES_BUILD_JAVA and runs parts of
#   check (checkPart1 to checkPart10 and checkRestCompat), so check covers them all
# - .ci/scripts/packaging-test.ps1 unsets JAVA_HOME, puts ES_BUILD_JAVA on the PATH and runs
#   destructiveDistroTest
#
# HOME and GRADLE_USER_HOME must point to the agent user's home, as in the CI jobs.

set -euo pipefail

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)

resolve_toolchains() {
  local branch="$1"
  shift
  for attempt in 1 2; do
    # --dry-run prints a "<task> SKIPPED" line for each of the thousands of tasks, so drop those.
    # Thanks to pipefail the pipeline still fails if Gradle fails.
    "checkout/${branch}/gradlew" --project-dir "$CHECKOUT_DIR" --dry-run --no-daemon --no-configuration-cache --no-scan --console=plain -s -Dorg.gradle.warning.mode=none -DisCI --max-workers=4 "$@" 2>&1 |
      { grep --line-buffered -v -E '^:[^ ]+ SKIPPED' || true; } && break
    if [ "$attempt" -eq 2 ]; then
      echo "Failed to resolve toolchains for ${branch} branch" >&2
      exit 1
    fi
    sleep 60
  done
}

# -b, or jq.exe ends each line with CRLF in Git Bash
branches=($(jq -br '.branches[].branch' "$ROOT_DIR/branches.json"))
for branch in "${branches[@]}"; do
  echo "Resolving toolchains for ${branch} branch"
  rm -rf "checkout/$branch"
  git clone /c/git-mirrors/git-github-com-elastic-elasticsearch-git --branch "$branch" --single-branch --config core.autocrlf=false --config core.longpaths=true "checkout/$branch"

  CHECKOUT_DIR=$(cd "./checkout/${branch}" && pwd)
  CI_DIR="$CHECKOUT_DIR/.ci"

  source "$CI_DIR/java-versions.properties"
  export JAVA_HOME="$HOME/.java/$ES_BUILD_JAVA"

  # Like windows-run-gradle.sh
  resolve_toolchains "$branch" check "$@"
  # Like packaging-test.ps1
  (
    export PATH="$JAVA_HOME/bin:$PATH"
    unset JAVA_HOME
    resolve_toolchains "$branch" destructiveDistroTest "$@"
  )

  "checkout/${branch}/gradlew" --stop || true
  rm -rf "checkout/${branch}"
done
