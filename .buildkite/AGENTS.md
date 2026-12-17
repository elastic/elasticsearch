# Buildkite CI

Read `README.md` first. Scripts, hooks and pipelines here run on every CI job, on reused agents, across Linux, Windows and ARM. Review findings here are mostly **silent failures**. Make every change fail loudly, explain itself, and leave no state behind.

## Shell

- Start new or modified bash scripts with `set -euo pipefail`; a lone `|| exit 1` still lets an unguarded `git clone`, `source` or empty `jq` result exit 0. Existing hooks that tolerate failures on purpose (e.g. `hooks/post-command` OOM detection) are exempt. `.bat` and `.ps1` files need the equivalent (`$ErrorActionPreference = 'Stop'` and explicit exit-code checks).
- Keep the real status through filters: `cmd | { grep -v SKIPPED || true; }`.
- Capture a failing command's status with `rc=0; cmd || rc=$?`, or in the `else` branch of `if cmd`. Inside `if ! cmd; then` and after `fi`, `$?` is 0.
- Loops over branches or platforms: fail fast and name the item (`echo "Failed resolving deps for ${branch}" >&2`), or run every item, collect failures, and exit non-zero after the loop.
- Change `PATH`, `JAVA_HOME` and other globals inside a per-iteration subshell.
- Treat empty and literal `null` from `jq` as errors before passing IDs on.
- Take defaults from the Gradle plugin, not from `sed` over build files.
- Never use Python in CI/Buildkite logic (scripts, hooks, pipeline steps, inline `python -c`). Agents don't reliably have it installed, so a step that works on one image fails on another. Write build/CI logic in bash + `jq`, or TypeScript when complex.
- Keep header docs (purpose, trigger comment, args/env) current in comment-triggered scripts.

## Security

- Pass secrets on stdin (`--password-stdin`). Scope credentials (signing keys, S3 write keys) to the commands that need them.
- Build uploaded YAML/JSON with `jq` or env vars, never by expanding user-controlled values (`TARGET_BRANCH`, PR comment vars) into heredocs. Validate against a strict regex or allowlist (e.g. `lucene_snapshot*` prefix).
- `buildkite-agent pipeline upload` interpolates `$VAR`. Use `--no-interpolation` (or escape `$`) for rendered payloads carrying forwarded values like `BUILDKITE_MESSAGE`, or a commit message containing `${BUILDKITE_API_TOKEN}` leaks the token.
- Pipelines holding credentials keep a restrictive `branch_configuration` in `catalog-info.yaml`.

## Network

- Give every `curl` `-fsS --max-time <n>`, on every call in the script.
- Verify the response: HTTP status and required fields (`version`, `build_id`, `commit_hash`), not just non-empty.
- Retry with bounds and backoff via `vault_with_retry` / `docker_login_with_retry` in `hooks/pre-command`. `--connect-timeout` covers only the handshake; add `--speed-limit/--speed-time` for stalls and fit retries inside `--retry-max-time`.
- A failed download a later step depends on is a failure; `|| true` belongs only on downloads whose result is never trusted.

## Reused workspaces

Leftover files from earlier builds are inputs.
- Delete expected outputs and markers (plans, `*-skipped.json`, `build_failed`, tarballs) **before** producing or downloading them, or download into a fresh temp directory.
- Select modes through explicit contracts (env vars, declared counts), not by inspecting which artifacts exist.

## Hooks (`hooks/pre-command`, `hooks/post-command`)

- Hooks run for **every job in every pipeline** (PR, periodic, release, Windows). Gate feature work behind the env flag that produces the data, e.g. `[[ "${JACOCO_REPORTING_ENABLED:-}" == "true" ]]`, and skip workspace-wide `find` otherwise.
- The upload step runs before generated PR steps exist, so per-step env from `pipelines/pull-request/.defaults.yml` is unavailable there; decide with `BUILDKITE_PIPELINE_SLUG`.
- Create an annotation context once in `pre-command`, then `--append`. A skipped first write turns later appends into a broken annotation.
- Windows: after `refreshenv`, `find` may resolve to `FIND.EXE`; keep stderr visible.
- Every later consumer, `post-command` included, honours an agent-property gate that `pre-command` honours (for example a flag that skips tool setup).

## Pipeline YAML

- Pipelines with version or part placeholders (`$BWC_LIST`, `$BWC_STEPS`, `$CHECK_PARTS`, ...) are rendered at upload by the `.yml.sh` next to them (`scripts/pipelines/render.ts`); edit the `.yml` directly, nothing generated is committed. `./gradlew updateCIBwcVersions` only writes the `.ci/*Versions` files; release automation runs it, so it works with the configuration cache.
- A new templated pipeline needs a `.yml.sh` (copy an existing one) and its `pipeline_file` pointed at it.
- Derive values scripts already know (EA JDK = bundled + 1), or document the manual bump.
- Step labels are an interface for dashboards, alerts and triage. Renaming or matrix-splitting a step gets a stable `key` and a check of its consumers.
- Long steps on spot/GCP agents carry `retry.automatic`, like existing steps.
- Triggered and publishing steps are idempotent: already-done work is a successful no-op, since pipelines get rerun.
- Choose deliberately which pipelines run a new step and whether it blocks. A soft-fail step the parent waits on still slows intake; consider release, emergency and promotion variants.

## Agent sizing

- Match `machineType`/`instanceType`/`diskSizeGb` to the job, not a neighbour's 32-core default.
  - Small (e.g. `n4-standard-2`): triggers, pipeline generation, `jq`/API calls, uploads, steps that only wait on a child build.
  - `n4-standard-16+`/`custom-32-*` and big disks: parallel Gradle build/test.
- Back every increase with a measurement (OOM, disk-full, timeout, utilisation) and cite it in the PR.
- Capacity assumptions track `machineType`: `.ci/scripts/run-gradle.sh` derives `--max-workers` from cores, and PR parts differ in size.
- Put agent-dependent tuning (concurrency, heap) in pipeline `env` beside `machineType`.
- Cap RAM-derived JVM heaps at ~31g (compressed oops).
- Use `buildDirectory: /dev/shm/bk` when the job fits in RAM alongside its heap.

## Image bake (`packer_cache*.sh`)

- Fail when dependency resolution fails, and prove the warm-up provisions what it claims (e.g. toolchain directories exist after `--dry-run`); otherwise the image stays cold silently.
- Confirm mirror/checkout paths against the image: Linux `/opt/git-mirrors/...`, Windows `/c/git-mirrors/...`.
- Keep Linux and Windows variants structurally aligned (retry loop, `branches.json` handling).

## TypeScript (`scripts/**/*.ts`)

- Install with `cd .buildkite && corepack pnpm install --frozen-lockfile`.
- Put vitest `*.test.ts` beside the source and assert the literal user-visible output rather than importing the constant under test.
- Ship only code paths in use now.
- Guard or note tests relying on `openssl -addext` or curl `connect-to`; they may fail on macOS LibreSSL.
- Validate hand-edited data too: `.ci/test-parts` assignments lie in `1..parts` and every part has a project, or tests skip silently.
- A new flakiness outcome category is checked against every marker (suite timeout, temp-dir exhaustion, OOM) for `rc == 0` and `rc != 0`, with the analyzer README updated. State precedence for overlapping rules (a short rc 137 stays `oom_killed` even with a heap dump).
- Give skip/exemption lists (e.g. `NON_BLOCKING_TESTS`) a `reason`, ideally an issue; keep them short and temporary.
- Extract data such as seeds before truncating failure text.
