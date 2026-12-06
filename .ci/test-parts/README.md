# CI test parts

`checkPart1..N` split `check` across CI jobs, one whole project at a time. The `elasticsearch.ci-parts` plugin
(`build-tools-internal/.../ci/CiPartsPlugin.java`) reads `assignment.json` to decide which part runs each project's
`check` (its home part): the home part's task depends on the project's `check`. Running every part runs exactly what
`check` runs.

Splitting is off: test tasks may not be split across parts today, so every test task runs whole, in one part.
`config.json` sets `maxShards` to 1 and has no `pinnedSplits`, so the assignment has no splits. Keep both that way:
`pinnedSplits` split a task whatever `maxShards` says, and a missing or 0 `maxShards` means the default of 8. The rest of
this section and the next describe how splitting would work if it were turned on.

| File | Edited by | Content |
|---|---|---|
| `config.json` | hand | part count, effective workers per job, whether the part jobs run a project's tasks in parallel (`parallelProjectTasks`, true when they use the configuration cache), `heavyTestLimit` (cluster test tasks a part runs at once, see below), the lease model's `leases`, `forkBudget` and `forkTargetSeconds` (see below), and how to split long test tasks: `shardTargetSeconds` (longest a shard should take, fixed cost included), `maxShards`, `shardOverheadSeconds` (the fixed cost every shard of a split task pays again, where `durations.json` has no measured `overheads` entry), and optional `pinnedSplits` (tasks always split as given) and `neverSplit` |
| `durations.json` | export script | measured only: median executed duration (s) of each test task, of each project's non-test tasks (without compilation and jars), the fixed cost of one execution of a test task (`overheads`), for long test tasks the duration of each test class or YAML file they could be split by (`items`), and for every test task its lease time per build (`leases`: summed top-level class durations) and class count (`classes`) |
| `assignment.json` | `./gradlew generateCiPartAssignment` | the generated assignment: each project's home part, the split test tasks, and each shard's part; do not edit |

With splitting on, the planner splits a test task with `items` into the fewest shards whose longest one fits `shardTargetSeconds`,
estimating each shard from its items with the same hash the build uses to choose them, so one long class or YAML file is
never spread thin, and no shard is left without items. A task that fits as a whole is not split. It then places projects
and shards longest first on the part where they finish earliest, assuming a part runs `workers` tasks at a time and a
project's tasks one after another (or, with `parallelProjectTasks`, its test tasks side by side), and putting the shards
of one task in different parts.

Each part's task would also depend on the project's split test tasks it holds shards of. A shard runs a share of the task's test classes (the others are excluded) or, for YAML suites, of its YAML files (through
the `tests.rest.shard` system property read by `ESClientYamlSuiteTestCase`). A split task is still part of its project's
`check`, so it is in the home part's task graph too; the home part only runs the shards it holds, and skips the task if it
holds none. Every other invocation, including `check` and reproducing a failure, runs the whole task.

Projects missing from `assignment.json` (for example ones added since it was generated) go to a part chosen by a stable
hash of their path, a split test task that no longer exists is ignored, so the assignment only needs regenerating to keep the parts balanced, never to keep them correct. The
part job that runs such a project logs a warning naming it.

When part tasks are requested, a test task only runs if its own project's home part is requested, so a test task that
another project's `check` depends on still runs in exactly one part.

When part tasks are requested, test tasks that start clusters (REST, cluster and spec tests) are throttled. Without a
fork budget they share one throttle by count, by default half the Gradle workers (8 on PR agents); keep `heavyTestLimit`
in `config.json` in line with it. `-Dtests.ci.maxParallelHeavyTests=N` limits them by count to N in any case, and 0
turns every limit off.

### Lease model and fork budget

Every test JVM (fork) holds one of the job's Gradle worker leases (`--max-workers`) while it runs, so a part's real
capacity is its leases, not its task count: a REST task with 8 forks for 10 minutes holds up to 80 lease-minutes. With
`leases` in `config.json` (the leases a part keeps busy on average, calibrated from CI: 16 workers at about 75%), the
planner counts each test task's lease time (`leases` in `durations.json`) instead of its duration.

With a `forkBudget` as well, the planner gives each cluster test task one fork per `forkTargetSeconds` of lease time,
up to the budget's length and the task's class count, or one fork when its duration is at least 90% of its lease time
(its build script already runs it serially), as `forks` in `assignment.json`; the part jobs run it with that many forks. The planner models such a task as taking its lease time over its forks plus its fixed cost, and a one-fork task at least its measured duration. The budget's entries are the capacities of layers 1..N: a task with f forks takes one usage of each of
layers 1..f (`CiHeavyTestThrottle`), so cluster test tasks never hold more forks at once than the budget's sum. A layer with room for one task makes the
tasks that use it take turns, and the planner counts that too. That
leaves the other leases to unit tests and Worker API actions, which otherwise waited minutes for a lease. A build
script that sets `maxParallelForks` itself still wins; the part job warns when that is more than the task's reserved
forks. Builds that do not request part tasks keep the build's own fork counts and limits.

When the part count changes, every pipeline that runs `checkPartN` must list all parts;
`.buildkite/scripts/ci-parts.test.ts` checks that.

## bcUpgradeTest parts

`bc-upgrade/` holds the same three files for `bcUpgradeTestPart1..N`, which split the `bcUpgradeTest` tasks of all
projects across the `pr-upgrade` and `bc-upgrade` jobs (`.buildkite/scripts/run-pr-upgrade-tests.sh`,
`run-bc-upgrade-tests.sh`). Splitting is off here too (`maxShards` 1), so the longest task sets the slowest part. With
it on, long suites would be split by test class; each upgrade test class starts and upgrades its own cluster, so a class
never spans shards. Durations come from `pr-upgrade-part-*` jobs. Regenerate with
`./gradlew generateBcUpgradeTestPartAssignment`. One build runs the part tasks of one suite.

Unlike `check`, which every project has, the suite only holds the projects its assignment places: only their test tasks
are limited to their home part. A project with `bcUpgradeTest` that the assignment does not list (a new one) still runs
it, in the part its path hashes to, and that job logs a warning.

## ES|QL release test parts

`esql-release/` holds the same three files for `releaseTestCheckEsqlPart1..N`, the ES|QL release test jobs
(`.buildkite/pipelines/pull-request/esql-release-tests.yml`, release builds run on ES|QL-labelled PRs). Its `config.json`
also lists the projects those jobs cover (`roots`), each with the tasks its home part runs: `releaseTestCheck` for most,
only the test suites for `single-node`, whose precommit runs in `checkPartN`. Add a project there to cover it; only
listed projects are in the suite, so test tasks of other projects that the listed ones depend on run wherever needed. Durations
come from those jobs, because release builds turn feature flags off and test times differ from snapshot builds.
Regenerate with `./gradlew generateEsqlReleaseTestPartAssignment`.

## BWC test parts

`bwc/` holds the same three files for `v<version>#bwcTestPart1..N`, which split `v<version>#bwcTest` across the
`bwc-snapshots` jobs of the pull request and intake pipelines (one job per part and BWC version). One assignment serves
every version: its keys name the version `{V}`, as in `:qa:rolling-upgrade:v{V}#bwcTest`, and the exporter keeps the
slowest version's duration of each task. A split task that a version does not have is left out of that version's parts.
Splitting is off here too (`maxShards` 1), so the long upgrade suites set the slowest parts (with the `yamlBwcTest`
they wait for, which the planner does not count). With it on, long upgrade suites would be split by test class; each upgrade test class starts its own cluster, so a class never spans shards. Some BWC test tasks depend on another test task of their project (rolling upgrade's `bwcTest` on its
`yamlBwcTest`); those run in their project's home part only, like every test task that is not split. As for
`bcUpgradeTest`, the suite holds only the projects its assignment places. The pull request jobs run
with the configuration cache, which the planner assumes; intake does not use it yet, so its BWC parts take longer. Regenerate with `./gradlew generateBwcTestPartAssignment`.

## Refreshing

1. Export durations from the CI stats cluster with a read-only key for its `gradle-tasks` and `gradle-tests` indices:
   ```bash
   CI_STATS_URL=... CI_STATS_API_KEY=... node .buildkite/scripts/ci-parts/export.ts --suite check
   ```
   `--suite` is `check`, `bc-upgrade`, `esql-release` or `bwc`. By default it reads the last 14 days of the suite's pull request jobs
   (`--days`); `--builds` reads only the given builds instead, for when main doesn't run the part layout being planned.
2. Regenerate the assignment and review the per-part estimates it prints:
   ```bash
   ./gradlew generateCiPartAssignment --rerun
   ```
   (or `generateBcUpgradeTestPartAssignment`, `generateEsqlReleaseTestPartAssignment`, `generateBwcTestPartAssignment`).
3. Review the diffs of `durations.json` and `assignment.json`, and commit them together. With splitting on, a test task
   that a mute makes short looks cheap and stops being split; it could be pinned in `pinnedSplits` until it's unmuted.
