# Buildkite hooks

Hooks (`pre-command`, `post-command`, `pre-command.bat`) run for **every job in every pipeline** (PR, periodic, release, Windows). See `../AGENTS.md` for shell, security and network rules.

- Gate feature work behind the env flag that produces the data, e.g. `[[ "${JACOCO_REPORTING_ENABLED:-}" == "true" ]]`, and skip workspace-wide `find` otherwise.
- The pipeline upload step runs before generated PR steps exist, so per-step env from `pipelines/pull-request/.defaults.yml` is unavailable there; decide with `BUILDKITE_PIPELINE_SLUG`.
- Create an annotation context once in `pre-command`, then `--append`. A skipped first write turns later appends into a broken annotation.
- Windows: after `refreshenv`, `find` may resolve to `FIND.EXE`; keep stderr visible.
- Every later consumer, `post-command` included, honours an agent-property gate that `pre-command` honours (for example a flag that skips tool setup).
