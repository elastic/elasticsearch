# Buildkite CI

Read `README.md` first. Scripts, hooks and pipelines here run on every CI job, on reused agents, across Linux, Windows and ARM. Review findings here are mostly **silent failures**. Make every change fail loudly, explain itself, and leave no state behind.

Before changing hooks, read `hooks/AGENTS.md`; pipeline YAML or agent sizing, `pipelines/AGENTS.md`; scripts, `scripts/AGENTS.md` (plus `scripts/flakiness-detection/AGENTS.md` or `scripts/ci-parts/AGENTS.md` for those areas).

## Shell

- Start new or modified bash scripts with `set -euo pipefail`; a lone `|| exit 1` still lets an unguarded `git clone`, `source` or empty `jq` result exit 0. Existing hooks that tolerate failures on purpose (e.g. `hooks/post-command` OOM detection) are exempt. `.bat` and `.ps1` files need the equivalent (`$ErrorActionPreference = 'Stop'` and explicit exit-code checks).
- Capture a failing command's status with `rc=0; cmd || rc=$?`, or in the `else` branch of `if cmd`. Inside `if ! cmd; then` and after `fi`, `$?` is 0.
- Treat empty and literal `null` from `jq` as errors before passing IDs on.

## Network

- Give every `curl` `-fsS --max-time <n>`, on every call in the script.
- Retry with bounds and backoff via `vault_with_retry` / `docker_login_with_retry` in `hooks/pre-command`. `--connect-timeout` covers only the handshake; add `--speed-limit/--speed-time` for stalls and fit retries inside `--retry-max-time`.
- Pass secrets on stdin (`--password-stdin`).

## Conventions

- Never use Python in CI/Buildkite logic (scripts, hooks, pipeline steps, inline `python -c`). Agents don't reliably have it installed, so a step that works on one image fails on another. Write build/CI logic in bash + `jq`, or TypeScript when complex.
- Take defaults from the Gradle plugin, not from `sed` over build files.
- Scope credentials (signing keys, S3 write keys) to the commands that need them.

## Pipeline upload

- Build uploaded YAML/JSON with `jq` or env vars, never by expanding user-controlled values (`TARGET_BRANCH`, PR comment vars) into heredocs. Validate against a strict regex or allowlist (e.g. `lucene_snapshot*` prefix).
- `buildkite-agent pipeline upload` interpolates `$VAR`. Use `--no-interpolation` (or escape `$`) for rendered payloads carrying forwarded values like `BUILDKITE_MESSAGE`, or a commit message containing `${BUILDKITE_API_TOKEN}` leaks the token.

## Reused workspaces

Leftover files from earlier builds are inputs.
- Delete expected outputs and markers (plans, `*-skipped.json`, `build_failed`, tarballs) **before** producing or downloading them, or download into a fresh temp directory.
- Select modes through explicit contracts (env vars, declared counts), not by inspecting which artifacts exist.

## Image bake (`packer_cache*.sh`)

- Fail when dependency resolution fails, and prove the warm-up provisions what it claims (e.g. toolchain directories exist after `--dry-run`); otherwise the image stays cold silently.
- Confirm mirror/checkout paths against the image: Linux `/opt/git-mirrors/...`, Windows `/c/git-mirrors/...`.
- Keep Linux and Windows variants structurally aligned (retry loop, `branches.json` handling).
