# Buildkite CI

Read `README.md` first. Scripts, hooks and pipelines here run on every CI job, on reused agents, across Linux, Windows and ARM. Review findings here are mostly **silent failures**. Make every change fail loudly, explain itself, and leave no state behind.

Directory-specific rules live next to the code: `hooks/AGENTS.md`, `pipelines/AGENTS.md`, `scripts/AGENTS.md`, `scripts/flakiness-detection/AGENTS.md`, `scripts/ci-parts/AGENTS.md`.

## Conventions

- Never use Python in CI/Buildkite logic (scripts, hooks, pipeline steps, inline `python -c`). Agents don't reliably have it installed, so a step that works on one image fails on another. Write build/CI logic in bash + `jq`, or TypeScript when complex.
- Take defaults from the Gradle plugin, not from `sed` over build files.
- Reuse `vault_with_retry` / `docker_login_with_retry` from `hooks/pre-command` for retries.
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
