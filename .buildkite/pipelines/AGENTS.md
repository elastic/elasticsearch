# Buildkite pipelines

## Pipeline YAML

- Edit `*.template.yml` and regenerate with `./gradlew updateCIBwcVersions`; commit template and generated file together (`periodic.template.yml` → `periodic.yml`). Release automation runs this task, so it works with the configuration cache and every template `build.gradle` expands is committed.
- Derive values scripts already know (EA JDK = bundled + 1), or document the manual bump.
- Step labels are an interface for dashboards, alerts and triage. Renaming or matrix-splitting a step gets a stable `key` and a check of its consumers.
- Long steps on spot/GCP agents carry `retry.automatic`, like existing steps.
- Triggered and publishing steps are idempotent: already-done work is a successful no-op, since pipelines get rerun.
- Choose deliberately which pipelines run a new step and whether it blocks. A soft-fail step the parent waits on still slows intake; consider release, emergency and promotion variants.
- Pipelines holding credentials keep a restrictive `branch_configuration` in `catalog-info.yaml`.

## Agent sizing

- Match `machineType`/`instanceType`/`diskSizeGb` to the job, not a neighbour's 32-core default.
  - Small (e.g. `n4-standard-2`): triggers, pipeline generation, `jq`/API calls, uploads, steps that only wait on a child build.
  - `n4-standard-16+`/`custom-32-*` and big disks: parallel Gradle build/test.
- Back every increase with a measurement (OOM, disk-full, timeout, utilisation) and cite it in the PR.
- Capacity assumptions track `machineType`: `.ci/scripts/run-gradle.sh` derives `--max-workers` from cores, and PR parts differ in size.
- Put agent-dependent tuning (concurrency, heap) in pipeline `env` beside `machineType`.
- Cap RAM-derived JVM heaps at ~31g (compressed oops).
- Use `buildDirectory: /dev/shm/bk` when the job fits in RAM alongside its heap.
- Spot (`preemptible: true`) GCP agents take their family and zones from `.buildkite/hooks/pre-command`; never hard-code them:
  - `machineType: ${GCP_SPOT_MACHINE_FAMILY?}-standard-16` (only the shape is per step), `diskType: hyperdisk-balanced`, `spotZones: '${GCP_SPOT_ZONES?}'`.
  - `buildkite-agent pipeline upload` (or bash, for heredoc scripts) fills them in; `?` fails the upload if one is unset.
  - In `*.bwc.template.yml` step templates write `\${...}`, since `updateCIBwcVersions` would otherwise read `${...}` as a regex group.
