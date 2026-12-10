# CI test parts

`checkPart1..N` split `check` across CI jobs, one whole project at a time. The `elasticsearch.ci-parts` plugin
(`build-tools-internal/.../ci/CiPartsPlugin.java`) reads `assignment.json` to decide which part runs each project's
`check`: that part's task depends on the project's `check`, and the project's other part tasks depend on nothing.
Running every part runs exactly what `check` runs.

| File | Edited by | Content |
|---|---|---|
| `config.json` | hand | part count, effective workers per job, whether the part jobs run a project's tasks in parallel (`parallelProjectTasks`, true when they use the configuration cache), `heavyTestLimit` (cluster test tasks a part runs at once, see below), the lease model's `leases`, `forkBudget` and `forkTargetSeconds` (see below), and optionally `placeWithoutDurations` (projects to place at 0 s although `durations.json` has none of their work) |
| `durations.json` | export script | measured only: median executed duration (s) of each test task, of each project's non-test tasks (without compilation and jars), the fixed cost of one execution of a cluster test task (`overheads`), and for every test task its lease time per build (`leases`: summed top-level class durations) and class count (`classes`) |
| `assignment.json` | `./gradlew generateCiPartAssignment` | the generated project to part assignment; do not edit |

The planner places projects longest first on the part where they finish earliest, assuming a part runs `workers` tasks at
a time and a project's tasks one after another (or, with `parallelProjectTasks`, its test tasks side by side).

Projects missing from `assignment.json` (for example ones added since it was generated) go to a part chosen by a stable
hash of their path, so the assignment only needs regenerating to keep the parts balanced, never to keep them correct. The
part job that runs such a project logs a warning naming it.

When part tasks are requested, test tasks that start clusters (REST, cluster and spec tests) are throttled. Without a
fork budget they share one throttle by count, by default half the Gradle workers (8 on PR part agents, 4 on BWC part
agents); `heavyTestLimit` in `config.json` tells the planner that limit, and `CiHeavyTestThrottleTests` checks that the
two match. `-Dtests.ci.maxParallelHeavyTests=N` limits them by count to N in any case, and 0 turns every limit off.

### Lease model and fork budget

Every test JVM (fork) holds one of the job's Gradle worker leases (`--max-workers`) while it runs, so a part's real
capacity is its leases, not its task count: a REST task with 8 forks for 10 minutes holds up to 80 lease-minutes. With
`leases` in `config.json` (the leases a part keeps busy on average, calibrated from CI: 16 workers at about 75%), the
planner counts each test task's lease time (`leases` in `durations.json`) instead of its duration.

With a `forkBudget` as well, the planner gives each cluster test task one fork per `forkTargetSeconds` of lease time,
up to the budget's length and the task's class count, or one fork when its duration is at least 90% of its lease time
(its build script already runs it serially), as `forks` in `assignment.json`; the part jobs run it with that many forks.
The planner models such a task as taking its lease time over its forks plus its fixed cost (`overheads`), and a
one-fork task at least its measured duration. The budget's entries are the capacities of layers 1..N: a task with f
forks takes one usage of each of layers 1..f (`CiHeavyTestThrottle`), so cluster test tasks never hold more forks at
once than the budget's sum. A layer with room for one task makes the tasks that use it take turns, and the planner
counts that too. That leaves the other leases to unit tests and Worker API actions, which otherwise waited minutes for
a lease. A build script that sets `maxParallelForks` itself still wins; the part job warns when that is more than the
task's reserved forks. Builds that do not request part tasks keep the build's own fork counts and limits.

When the part count changes, every pipeline that runs `checkPartN` must list all parts;
`.buildkite/scripts/ci-parts.test.ts` checks that.

## Suites

`checkPartN` are one suite of part tasks. Each suite is declared once, in the `ciParts` block of `settings.gradle`:

```groovy
ciParts {
  suites {
    bcUpgradeTest {
      partTaskPrefix = 'bcUpgradeTestPart' // part tasks bcUpgradeTestPart1..N
      rootTask = 'bcUpgradeTest'           // what a project's home part runs
      directory = '.ci/test-parts/bc-upgrade'
    }
  }
}
```

From that declaration the `elasticsearch.ci-parts-settings` plugin (`CiPartsSettingsPlugin`) registers the part tasks in
every project with lifecycle tasks and `generate<Name>PartAssignment` in the root project (`generateTaskName` overrides
the name). `assembles = true` also has the home part run `assemble` in release builds; only `check` does. One build runs
the part tasks of one suite.

To add a suite, declare it there, add its directory with `config.json` and `durations.json` (then generate
`assignment.json`), and add an entry for its CI jobs to `.buildkite/scripts/ci-parts/suites.ts`, which the export script
reads; `ci-parts.test.ts` checks that both list the same directories.

Unlike `check`, which every project has, other suites only hold the projects that have their root task. A project that
has a suite's root task but that the suite's assignment does not place (a new one) still runs it, in the part its path
hashes to, and the job running that part logs a warning naming it.

### bcUpgradeTest parts

`bc-upgrade/` holds the three files for `bcUpgradeTestPart1..N`, which split the `bcUpgradeTest` tasks of all projects
across the `pr-upgrade` and `bc-upgrade` jobs (`.buildkite/scripts/run-pr-upgrade-tests.sh`, `run-bc-upgrade-tests.sh`),
one whole task at a time, so the longest task sets the slowest part. Durations come from `pr-upgrade-part-*` jobs.
Regenerate with `./gradlew generateBcUpgradeTestPartAssignment`.

### ES|QL release test parts

`esql-release/` holds the three files for `releaseTestCheckEsqlPart1..N`, the ES|QL release test jobs
(`.buildkite/pipelines/pull-request/esql-release-tests.yml`, release builds run on ES|QL-labelled PRs). Its `config.json`
also lists the projects those jobs cover (`roots`), each with the tasks its home part runs: `releaseTestCheck` for most,
only the test suites for `single-node`, whose precommit runs in `checkPartN`; so the suite declares no `rootTask`. Add a
project there to cover it; only listed projects are in the suite. Durations come from those jobs, because release builds turn feature flags off and test
times differ from snapshot builds. Regenerate with `./gradlew generateEsqlReleaseTestPartAssignment`.

### BWC test parts

`bwc/` holds the three files for `v<version>#bwcTestPart1..N`, which split `v<version>#bwcTest` across the
`bwc-snapshots` jobs of the pull request and intake pipelines (one job per part and BWC version), one whole task at a
time, so the long upgrade suites set the slowest parts (with the `yamlBwcTest` they wait for, which the planner does
not count). One assignment serves every version: its keys name the version `{V}`, as in
`:qa:rolling-upgrade:v{V}#bwcTest`, and the exporter keeps the slowest version's duration of each task; the suite
declares `versioned = true` for that. The part jobs run with the configuration
cache, which the planner assumes. Requesting the part task of a version the build has no BWC tasks for (not one of its
wire or index compatible versions) fails the build rather than running nothing. Its `config.json` lists in
`placeWithoutDurations` the projects whose `bwcTest` runs no test tasks (the `:qa:stable-api:*` API comparisons), which
the exporter never measures; the planner places them at 0 s, so no run warns that they are unplaced. Any suite's
`config.json` may list such projects. Regenerate with `./gradlew generateBwcTestPartAssignment`.

## Refreshing

1. Export durations from the CI stats cluster with a read-only key for its `gradle-tasks` and `gradle-tests` indices:
   ```bash
   CI_STATS_URL=... CI_STATS_API_KEY=... node .buildkite/scripts/ci-parts/export.ts --suite check
   ```
   `--suite` is `check`, `bc-upgrade`, `esql-release` or `bwc`. By default it reads the last 14 days of the suite's pull
   request jobs (`--days`); `--builds` reads only the given builds instead, for when main doesn't run the part layout being planned.
2. Regenerate the assignment and review the per-part estimates it prints:
   ```bash
   ./gradlew generateCiPartAssignment --rerun
   ```
   (or `generateBcUpgradeTestPartAssignment`, `generateEsqlReleaseTestPartAssignment`, `generateBwcTestPartAssignment`).
3. Commit `durations.json` and `assignment.json` together.
