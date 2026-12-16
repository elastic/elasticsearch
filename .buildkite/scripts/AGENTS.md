# Buildkite scripts

See `../AGENTS.md` for repo-wide conventions.

- TypeScript: install with `cd .buildkite && corepack pnpm install --frozen-lockfile`.
- Cover release/DRA script changes with a regression test that stubs the external tool (see `dra-maven-publish.test.sh`).
- Tests relying on `openssl -addext` or curl `connect-to` may fail on macOS LibreSSL; guard or note them.
