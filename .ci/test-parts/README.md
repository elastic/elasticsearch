# CI test parts

Two suites run in parts, one whole project at a time:

| Suite | Part tasks | Assignment | Jobs |
|---|---|---|---|
| `check` | `checkPart1..6` | `check.json` | pull request `part-N` jobs, release tests, intake, periodic |
| `bwc` | `v<version>#bwcTestPart1..6` | `bwc.json` | pull request `bwc-snapshots` |

In each project, `build.gradle` (next to `splitForCI`) registers each suite's part task only in the part that the
suite's assignment gives the project; that task depends on the project's `check` or `v<version>#bwcTest`. A project an
assignment doesn't list goes to a part picked by a stable hash of its path, so an assignment only needs regenerating
to keep the parts balanced, never to keep them complete. Running every part of a suite runs exactly what its root task
runs. The part tasks exist only on CI; to run one locally, add `-DisCI`.

The assignments are generated; do not edit them. `.buildkite/scripts/ci-parts/export.ts` reads the median executed
duration of every task in a suite's pull request part jobs, of pull requests against this branch, from the CI stats
cluster and places projects longest first on the part where they make the slowest part least slow, and among those on
the part with the least work. With the configuration cache Gradle runs a project's tasks side by side, so the model
takes a part to last as long as its longest task, or its total work spread over `workers` tasks at a time if that is
longer. `estimatedMinutes` in each file is that model's estimate for each part.

- `check` counts every task of a project except compilation, jars and resources, which other parts also run.
- `bwc` counts only test tasks: its jobs also build the distributions they upgrade from, in every part. `bwc` folds
  the `v<version>#` task names to one task, at its slowest version.

When a part count changes, every pipeline that runs the suite's part tasks must list all parts;
`.buildkite/scripts/ci-parts.test.ts` checks that against `parts` in the assignments.

## Refreshing

With a read-only key for the CI stats cluster's `gradle-tasks` index:

```bash
CI_STATS_URL=... CI_STATS_API_KEY=... node .buildkite/scripts/ci-parts/export.ts --suite check
```

Use `--suite bwc` for the other. `--builds` limits the input to some pull request builds, for a change that alters
task durations before main runs it. Review the estimates it prints and commit the file. Durations of projects removed
or renamed in the last weeks still count until they drop out of the window; they only make the estimates a little
pessimistic.
