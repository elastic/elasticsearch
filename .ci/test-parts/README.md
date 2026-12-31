# CI test parts

Three suites run in parts, one whole project at a time:

| Suite | Part tasks | Assignment | Jobs |
|---|---|---|---|
| `check` | `checkPart1..N` | `check.json` | pull request `part-N` jobs, release tests, intake, periodic |
| `bwc` | `v<version>#bwcTestPart1..N` | `bwc.json` | pull request `bwc-snapshots` and `later-branch-bwc` |
| `bc-upgrade` | `bcUpgradeTestPart1..N` | `bc-upgrade.json` | `pr-upgrade` and `bc-upgrade` |

In each project, `build.gradle` (next to `splitForCI`) registers each suite's part task only in the part that the
suite's assignment gives the project; that task depends on the project's `check`, `v<version>#bwcTest` or
`bcUpgradeTest`. A project an assignment doesn't list goes to a part picked by a stable hash of its path, so an
assignment only needs regenerating to keep the parts balanced, never to keep them complete. Running every part of a
suite runs exactly what its root task runs. The part tasks exist only on CI; to run one locally, add `-DisCI`.

The assignments are generated; do not edit them. `.buildkite/scripts/ci-parts/export.ts` reads the median executed
duration of every task in a suite's pull request part jobs from the CI stats cluster and places projects longest first
on the part where they make the slowest part least slow, and among those on the part with the least work. With the
configuration cache Gradle runs a project's tasks side by side, so the model takes a part to last as long as its
longest task, or its total work spread over `workers` tasks at a time if that is longer. `estimatedMinutes` in each
file is that model's estimate for each part.

- `check` counts every task of a project except compilation, jars and resources, which other parts also run.
- `bwc` and `bc-upgrade` count only test tasks: their jobs also build the distributions they upgrade from, in every
  part. `bwc` folds the `v<version>#` task names to one task, at its slowest version.

`N` is `parts` in the suite's file, and it is the only place a part count is set:

- The pull request pipeline generator (`.buildkite/scripts/pull-request/pipeline.ts`) reads it when it uploads the
  pipelines: `part-N<variant>.yml` templates expand into one pipeline per part, and `$CHECK_PARTS`, `$BWC_PARTS` and
  `- $CHECK_PART_TASKS` into the part lists.
- `run-pr-upgrade-tests.sh` and `run-bc-upgrade-tests.sh` read it with `jq` when they run.
- The other pipelines that run parts are rendered by `.buildkite/scripts/pipelines/render.ts` when they are
  uploaded (each through the `.yml.sh` next to it), which expands the same placeholders.

`.buildkite/scripts/ci-parts.test.ts` checks that every pipeline runs every part of every suite.

## Part counts

`export.ts` picks each suite's part count within the suite's bounds (`partCount` in `export.ts`): the fewest parts
whose slowest part is within a minute of the best any allowed count reaches, which is the suite's longest task whenever
some count reaches it. Every part is a job per variant, so parts beyond that only cost agents. The count in the
checked-in file changes only when the new count's slowest part is at least 2 minutes faster, or when fewer parts are
as fast, so a week of noise doesn't flip it. `--parts N` sets the count.

## Refreshing

The `elasticsearch-ci-parts-refresh` pipeline (`.buildkite/scripts/ci-parts/refresh.sh`) runs weekly: it regenerates
all three files from the last 7 days, checks the result and opens or updates one pull request from the
`ci-parts/auto-rebalance` branch. The pipelines read the part counts from these files, so nothing else changes. Run it
locally with `DRY_RUN=true` and `CI_STATS_URL`/`CI_STATS_API_KEY` set to see what it would propose.

By hand, with a read-only key for the CI stats cluster's `gradle-tasks` index:

```bash
CI_STATS_URL=... CI_STATS_API_KEY=... node .buildkite/scripts/ci-parts/export.ts --suite check
```

Use `--suite bwc` and `--suite bc-upgrade` for the others. `--builds` limits the input to some pull request builds, for
a change that alters task durations before main runs it. Review the estimates it prints and commit the file. Durations
of projects removed or renamed in the last weeks still count until they drop out of the window; they only make the
estimates a little pessimistic.
