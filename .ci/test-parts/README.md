# CI test parts

`checkPart1..N` split `check` across CI jobs, one whole project at a time. The `elasticsearch.ci-parts` plugin
(`build-tools-internal/.../ci/CiPartsPlugin.java`) reads `assignment.json` to decide which part runs each project's
`check`: that part's task depends on the project's `check`, and the project's other part tasks depend on nothing.
Running every part runs exactly what `check` runs.

| File | Edited by | Content |
|---|---|---|
| `config.json` | hand | part count, effective workers per job, whether the part jobs run a project's tasks in parallel (`parallelProjectTasks`, true when they use the configuration cache), and `heavyTestLimit` (cluster test tasks a part runs at once, see below) |
| `durations.json` | export script | measured only: median executed duration (s) of each test task, and of each project's non-test tasks (without compilation and jars) |
| `assignment.json` | `./gradlew generateCiPartAssignment` | the generated project to part assignment; do not edit |

The planner places projects longest first on the part where they finish earliest, assuming a part runs `workers` tasks at
a time and a project's tasks one after another (or, with `parallelProjectTasks`, its test tasks side by side).

Projects missing from `assignment.json` (for example ones added since it was generated) go to a part chosen by a stable
hash of their path, so the assignment only needs regenerating to keep the parts balanced, never to keep them correct. The
part job that runs such a project logs a warning naming it.

When part tasks are requested, test tasks that start clusters (REST, cluster and spec tests) share a throttle, by default
half the Gradle workers (8 on PR agents); `-Dtests.ci.maxParallelHeavyTests=N` overrides it and 0 turns it off.
`heavyTestLimit` in `config.json` tells the planner that limit; `CiHeavyTestThrottleTests` checks that the two match.

When the part count changes, every pipeline that runs `checkPartN` must list all parts;
`.buildkite/scripts/ci-parts.test.ts` checks that.

## Refreshing

1. Export durations from the CI stats cluster with a read-only key for its `gradle-tasks` index:
   ```bash
   CI_STATS_URL=... CI_STATS_API_KEY=... node .buildkite/scripts/ci-parts/export.ts --suite check
   ```
2. Regenerate the assignment and review the per-part estimates it prints:
   ```bash
   ./gradlew generateCiPartAssignment --rerun
   ```
3. Commit `durations.json` and `assignment.json` together.
