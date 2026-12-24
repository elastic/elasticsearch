# Buildkite pipelines

## Pipeline YAML

- Pipelines with version or part placeholders (`$BWC_LIST`, `$BWC_STEPS`, `$CHECK_PARTS`, ...) are rendered at upload by the `.yml.sh` next to them (`scripts/pipelines/render.ts`); edit the `.yml` directly, nothing generated is committed. `./gradlew updateCIBwcVersions` only writes the `.ci/*Versions` files; release automation runs it, so it works with the configuration cache.
- A new templated pipeline needs a `.yml.sh` (copy an existing one) and its `pipeline_file` pointed at it.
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
- Spot (`preemptible: true`) GCP agents take machine type, disk type and zones from `.buildkite/hooks/pre-command`, which reads the spot advisor's recommendations (`scripts/spot-recommendations.sh`); never hard-code them:
  - Pick a size, 8, 16 or 32 vCPUs, and use all three of its variables: `machineType: ${GCP_SPOT_16_MACHINE_TYPE?}`, `diskType: ${GCP_SPOT_16_DISK_TYPE?}`, `spotZones: '${GCP_SPOT_16_ZONES?}'`.
  - The whole machine type comes from the recommendation (a standard shape of that size, family may change), so a step only picks its size; a job that needs more RAM takes the next size up.
  - `buildkite-agent pipeline upload` (or bash, for heredoc scripts) fills them in; `?` fails the upload if one is unset.
