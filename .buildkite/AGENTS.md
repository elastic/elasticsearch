# Buildkite CI

Read `README.md` first. Scripts, hooks and pipelines here run on every CI job, on reused agents, across Linux, Windows and ARM. Review findings here are mostly **silent failures**. Make every change fail loudly, explain itself, and leave no state behind.

## Shell

- Start every script with `set -euo pipefail`. A lone `|| exit 1` still lets an unguarded `git clone`, `source` or empty `jq` result exit 0 when the last command (often `rm -rf`) succeeds.
- Keep the real status through filters: `cmd | { grep -v SKIPPED || true; }`.
- Capture `$?` inside the `if` branch; after an `if` without `else` it is always 0.
- Loops over branches or platforms: fail fast and name the item (`echo "Failed resolving deps for ${branch}" >&2`), or run every item, collect failures, and exit non-zero after the loop.
- Change `PATH`, `JAVA_HOME` and other globals inside a per-iteration subshell.
- Build URLs and commands as data; `eval` never sees variables.
- Treat empty and literal `null` from `jq` as errors before passing IDs on.
- Check inputs against what the mode promises (e.g. a mode that verifies `head` must be given a chain that ends in `head`).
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

- Edit `*.template.yml` and regenerate with `./gradlew updateCIBwcVersions`; commit template and generated file together (`periodic.template.yml` → `periodic.yml`). Release automation runs this task, so it works with the configuration cache and every template `build.gradle` expands is committed.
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

## Gradle

- The configuration cache (CC) is on by default. New jobs and tasks work with it or opt out with a comment saying why. Watch Packer `resolveAllDependencies`, `branchConsistency`, and tasks reading `gradle.startParameter`/`project` at execution time.
- Drop a plugin's exclusions from `.buildkite/scripts/gradle-configuration-cache-validation.sh` once it is CC-compatible.
- Put CI-only build logic behind a CI check.
- Keep test-task inputs free of measurement-only values; they change every test task's cache key.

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

## Verification and PRs

- Cover release/DRA script changes with a regression test that stubs the external tool (see `dra-maven-publish.test.sh`); a syntax check is not a test.
- After moving or renaming Gradle tasks, every pipeline and runner script that calls them (benchmarks `run.sh`, nightly jobs) is updated.
- Link the manual test build in the PR and state what is untested end-to-end: `status` and post-merge workflows run only from `main`.
- Check backport labels; CI changes often don't apply to `8.19`.
- Keep PR title and body in sync with what ships (e.g. dependency versions).
