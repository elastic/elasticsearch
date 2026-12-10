# CI test parts

`checkPart1..N` split `check` across CI jobs, one whole project at a time: in each project, the part that
`assignment.json` gives it gets a `checkPartN` task that depends on the project's `check` (`build.gradle`, next to
`splitForCI`). A project the assignment doesn't list goes to a part picked by a stable hash of its path, so the
assignment only needs regenerating to keep the parts balanced, never to keep them complete. Running every part runs
exactly what `check` runs.

The BWC (`bwcTestPartN`) and `bcUpgradeTestPartN` part tasks are not affected: they still follow the project path
patterns in `build.gradle`, since their jobs run six parts.

`assignment.json` is generated; do not edit it. `.buildkite/scripts/ci-parts/export.ts` reads the median executed
duration of every task in the pull request part jobs from the CI stats cluster and places projects longest first on
the part where they make the slowest part least slow, and among those on the part with the least work. Without the configuration cache Gradle runs a project's tasks one after another,
so the model takes a part to last as long as its longest project, or its total work spread over `workers` tasks at a
time if that is longer. `estimatedMinutes` in the file is that model's estimate for each part.

When the part count changes, every pipeline that runs `checkPartN` must list all parts;
`.buildkite/scripts/ci-parts.test.ts` checks that against `parts` in `assignment.json`.

## Refreshing

With a read-only key for the CI stats cluster's `gradle-tasks` index:

```bash
CI_STATS_URL=... CI_STATS_API_KEY=... node .buildkite/scripts/ci-parts/export.ts
```

Review the estimates it prints and commit `assignment.json`. Durations of projects removed or renamed in the last
weeks still count until they drop out of the window; they only make the estimates a little pessimistic.
