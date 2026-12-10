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

## Refreshing

1. Export durations from the CI stats cluster with a read-only key for its `gradle-tasks` index:
   ```bash
   CI_STATS_URL=... CI_STATS_API_KEY=... node .buildkite/scripts/ci-parts/export.ts --suite check
   ```
   `--suite` is `check`, `bc-upgrade` or `esql-release`. By default it reads the last 14 days of the suite's pull
   request jobs (`--days`); `--builds` reads only the given builds instead, for when main doesn't run the part layout being planned.
2. Regenerate the assignment and review the per-part estimates it prints:
   ```bash
   ./gradlew generateCiPartAssignment --rerun
   ```
   (or `generateBcUpgradeTestPartAssignment`, `generateEsqlReleaseTestPartAssignment`).
3. Commit `durations.json` and `assignment.json` together.
