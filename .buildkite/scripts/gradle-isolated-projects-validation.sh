#!/bin/bash

set -euo pipefail

readonly SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
readonly REPO_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"
readonly WORKSPACE_DIR="${WORKSPACE:-$REPO_ROOT}"

# Lower these baselines as isolated-projects issues are fixed. The target is zero.
# Gradle 9.9 reports these problems under the "Gradle:Isolated Projects:" problem
# group; older Gradle versions used "validation:configuration-cache:". Both prefixes
# are matched below so the count keeps working across versions. Each ceiling adds
# headroom for CI-specific setups (extra init scripts, agents, environment) that can
# surface a few more.
#
# :server:precommit: measured 493 violations on Gradle 9.9.
readonly DEFAULT_MAX_ISOLATED_PROJECTS_VIOLATIONS=550
readonly MAX_ISOLATED_PROJECTS_VIOLATIONS="${GRADLE_ISOLATED_PROJECTS_MAX_VIOLATIONS:-$DEFAULT_MAX_ISOLATED_PROJECTS_VIOLATIONS}"
# checkPart1 --dry-run: CI runs part tasks, which configure every project and resolve the
# part's task graph, so this catches violations that :server:precommit never reaches.
# Measured 647 violations on Gradle 9.9.
readonly DEFAULT_MAX_PART_TASK_ISOLATED_PROJECTS_VIOLATIONS=700
readonly MAX_PART_TASK_ISOLATED_PROJECTS_VIOLATIONS="${GRADLE_ISOLATED_PROJECTS_PART_TASK_MAX_VIOLATIONS:-$DEFAULT_MAX_PART_TASK_ISOLATED_PROJECTS_VIOLATIONS}"

# Written by the gradle-runner (.ci/scripts/run-gradle.sh) at the end of every invocation
readonly RUNNER_REPORT_FILE="$WORKSPACE_DIR/build/problems-status.json"
readonly ANNOTATION_CONTEXT_PREFIX="ctx-gradle-isolated-projects-validation"

annotate() {
  local context="$1"
  local style="$2"
  local annotation="$3"
  if command -v buildkite-agent >/dev/null 2>&1; then
    printf '%s\n' "$annotation" | buildkite-agent annotate --context "$context" --style "$style"
  fi
}

upload_report_artifact() {
  local artifact_path="$1"
  if command -v buildkite-agent >/dev/null 2>&1; then
    (
      cd "$WORKSPACE_DIR"
      buildkite-agent artifact upload "$artifact_path"
    ) || echo "Failed to upload problems report artifact: $WORKSPACE_DIR/$artifact_path"
  fi
}

# validate <name> <threshold> <gradle args...>
#
# Runs Gradle with isolated projects enabled and checks the number of isolated-projects
# violations it reports against <threshold>. Returns 0 when the count is within the threshold
# (even if Gradle itself failed, since this only ratchets the violation count), otherwise the
# Gradle exit code or 1.
validate() {
  local name="$1"
  local max_violations="$2"
  shift 2
  local title="Gradle isolated projects validation ($*)"
  local artifact_path="build/problems-status-$name.json"
  local report_file="$WORKSPACE_DIR/$artifact_path"
  local context="$ANNOTATION_CONTEXT_PREFIX-$name"
  local report_link="<a href=\"artifact://$artifact_path\">$artifact_path</a>"

  echo "--- $title"
  rm -f "$RUNNER_REPORT_FILE" "$report_file"

  local gradle_exit=0
  "$REPO_ROOT/.ci/scripts/run-gradle.sh" --isolated-projects -Dorg.gradle.isolated-projects.diagnostics=true "$@" || gradle_exit=$?

  if [[ ! -f "$RUNNER_REPORT_FILE" ]]; then
    echo "Expected Gradle problems report at $RUNNER_REPORT_FILE, but it was not created"
    annotate "$context" error "$(cat <<EOF
### $title

- Gradle exit code: $gradle_exit
- Violations: unavailable
- Threshold: $max_violations
- Report: $RUNNER_REPORT_FILE

Problems report was not produced, so isolated-projects validation did not complete.
EOF
)"
    if (( gradle_exit != 0 )); then
      echo "Gradle command failed before a problems report was produced"
      return "$gradle_exit"
    fi
    return 1
  fi

  # the next Gradle invocation overwrites the runner's report, so keep a copy per validation
  cp "$RUNNER_REPORT_FILE" "$report_file"
  upload_report_artifact "$artifact_path"

  local violation_count
  violation_count=$(jq -r '[.problems[] | select(.id | startswith("validation:configuration-cache:") or startswith("Gradle:Isolated Projects:")) | .count] | add // 0' "$report_file")
  # callers run this function in an || list, where set -e does not apply, so check the result explicitly
  if [[ ! "$violation_count" =~ ^[0-9]+$ ]]; then
    echo "Could not read the isolated-projects violation count from $report_file"
    return 1
  fi
  local summary
  summary=$(jq -r '
    (.problems // []) as $problems
    | ($problems | map(select(.id | startswith("validation:configuration-cache:") or startswith("Gradle:Isolated Projects:")))) as $isolatedProjectProblems
    | ["Severity breakdown (isolated-projects validation only):"]
    + (($isolatedProjectProblems | sort_by(.severity) | group_by(.severity) | map("- \(.[0].severity): \(map(.count) | add)")) // [])
    + [""]
    + ["Top 10 isolated-projects problem IDs:"]
    + (($isolatedProjectProblems[:10]) | map("- \(.count)x \(.id) (\(.severity))"))
    | join("\n")
  ' "$report_file")

  local annotation_style="info"
  if (( violation_count > max_violations )); then
    annotation_style="error"
  elif (( gradle_exit != 0 )); then
    annotation_style="warning"
  fi

  annotate "$context" "$annotation_style" "$(cat <<EOF
### $title

- Gradle exit code: $gradle_exit
- Violations: $violation_count
- Threshold: $max_violations
- Report: $report_file
- Artifact: $report_link

$summary
EOF
)"

  echo "Gradle exit code: $gradle_exit"
  echo "Isolated projects validation violations: $violation_count"
  echo "Allowed threshold: $max_violations"
  echo "Problems report: $report_file"
  if command -v buildkite-agent >/dev/null 2>&1; then
    echo "Problems report artifact: $artifact_path"
  fi
  printf '%s\n' "$summary"

  if (( violation_count > max_violations )); then
    if (( gradle_exit != 0 )); then
      echo "Gradle command failed with exit code: $gradle_exit"
    fi
    echo "Isolated projects violations exceed threshold"
    return 1
  fi

  if (( gradle_exit != 0 )); then
    echo "Gradle command failed, but isolated-projects violations are within threshold"
    echo "Treating the Gradle exit code as non-fatal because this validation only ratchets the isolated-projects violation count"
    return 0
  fi

  echo "Isolated projects violations are within threshold"
}

exit_code=0
validate server-precommit "$MAX_ISOLATED_PROJECTS_VIOLATIONS" :server:precommit || exit_code=$?
part_exit=0
validate check-part1 "$MAX_PART_TASK_ISOLATED_PROJECTS_VIOLATIONS" checkPart1 --dry-run || part_exit=$?
if (( exit_code == 0 )); then
  exit_code=$part_exit
fi
exit "$exit_code"
