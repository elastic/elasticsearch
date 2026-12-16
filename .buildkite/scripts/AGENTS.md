# Buildkite scripts

See `../AGENTS.md` for shell, security and network rules.

## TypeScript (`**/*.ts`)

- Install with `cd .buildkite && corepack pnpm install --frozen-lockfile`.
- Put vitest `*.test.ts` beside the source and assert the literal user-visible output rather than importing the constant under test.
- Ship only code paths in use now.
- Guard or note tests relying on `openssl -addext` or curl `connect-to`; they may fail on macOS LibreSSL.
- Give skip/exemption lists (e.g. `NON_BLOCKING_TESTS`) a `reason`, ideally an issue; keep them short and temporary.
- Extract data such as seeds before truncating failure text.

## Shell

- Cover release/DRA script changes with a regression test that stubs the external tool (see `dra-maven-publish.test.sh`).
