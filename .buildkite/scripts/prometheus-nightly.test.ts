import { spawnSync } from "child_process";
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, resolve } from "path";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { parse } from "yaml";

const PROMCHECK_ENV = parse(readFileSync(resolve(import.meta.dirname, "../pipelines/pull-request-validate-prometheus-compliance.yml"), "utf8")).env;
const SCRIPT = resolve(import.meta.dirname, "validate-prometheus-compliance.sh");
const COUNTS = { type: "summary", total: 6, inspected: 6, match: 1, mismatch: 1, es_4xx: 1, es_5xx: 1, error: 1, request_filtered: 0, response_filtered: 0, flaky: 1 };
const ROOT = { type: "group_summary", label: "$", path: [], value: null, query_total: 4, query_match: 1, success_pct: 25 };
const verdict = (counts: typeof COUNTS) => [counts, ROOT].map((row) => JSON.stringify(row)).join("\n");
const VERDICT = verdict(COUNTS);

describe("validate-prometheus-compliance.sh nightly", () => {
  let dir: string;
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "prometheus-nightly-"));
    mkdirSync(join(dir, "bin"));
    // Only external services and the downloaded executable are replaced. The real script builds the bulk requests.
    writeFileSync(join(dir, "promcheck"), '#!/bin/bash\nprintf "%s\\n" "$*" > "$TEST_DIR/args.log"\nprintf "nightly diagnostics\\n" >&2\nprintf "%s\\n" "$TEST_LOG"\nexit "$TEST_RC"\n', { mode: 0o755 });
    // The runner sizes Linux CI nodes via getconf; these tests run on developer machines too.
    writeFileSync(join(dir, "bin", "getconf"), '#!/bin/bash\ncase "$1" in _NPROCESSORS_ONLN) echo 8;; _PHYS_PAGES) echo 2097152;; PAGESIZE) echo 4096;; *) exit 1;; esac\n', { mode: 0o755 });
    writeFileSync(join(dir, "bin", "vault"), `#!/bin/bash\nprintf '%s' '{"data":{"url":"https://vault-results.example","api_key":"vault-key"}}'\n`, { mode: 0o755 });
    writeFileSync(join(dir, "bin", "curl"), `#!/bin/bash
out= url=
while (($#)); do
  case "$1" in
    -H) [[ $2 == @- ]] && cat >/dev/null; shift ;;
    -o) out=$2; shift ;;
    --data-binary) cp "\${2#@}" "$TEST_DIR/upload.json"; cat "\${2#@}" >> "$TEST_DIR/uploads.jsonl"; shift ;;
    https://*) url=$1 ;;
  esac
  shift
done
case "$url" in
  */releases/tags/*) printf '{"assets":[{"name":"promcheck-linux-amd64","url":"https://assets/binary"},{"name":"promcheck-linux-arm64","url":"https://assets/binary"},{"name":"grafanalabs-top100.tar.gz","url":"https://assets/corpus"},{"name":"compliance-tester.tar.gz","url":"https://assets/corpus"}]}' ;;
  https://assets/binary) cp "$TEST_DIR/promcheck" "$out" ;;
  https://assets/corpus) touch "$out" ;;
  */_bulk) printf '%s' "$url" > "$TEST_DIR/upload.url"; printf '%s' "$TEST_RESPONSE" > "$out"; exit "$TEST_UPLOAD_RC" ;;
  *) exit 99 ;;
esac
`, { mode: 0o755 });
  });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  function run(overrides: Record<string, string> = {}) {
    return spawnSync("bash", [SCRIPT, "nightly"], {
      encoding: "utf8",
      env: {
        ...process.env,
        PATH: `${join(dir, "bin")}:${process.env.PATH}`,
        ...PROMCHECK_ENV,
        PROMCHECK_WORKLOAD: "compliance-tester",
        PROMCHECK_GROUP_BY: "$.labels.dashboard[*]",
        GH_TOKEN: "fake-github-token",
        GRADLEW: "./gradlew --build-cache --scan",
        PROMCHECK_RESULTS_NAMESPACE: "experimental",
        PROMCHECK_RESULTS_URL: "https://results.example/",
        PROMCHECK_RESULTS_API_KEY: "fake-results-key",
        PROMCHECK_OUTPUT_DIR: join(dir, "output"),
        BUILDKITE_JOB_ID: "job-123",
        BUILDKITE_BUILD_CREATED_AT: "2026-12-01T04:00:00Z",
        BUILDKITE_BRANCH: "main",
        BUILDKITE_BUILD_URL: "https://buildkite.com/elastic/promcheck/builds/123",
        TEST_DIR: dir,
        TEST_LOG: VERDICT,
        TEST_RC: "1",
        TEST_RESPONSE: '{"errors":false}',
        TEST_UPLOAD_RC: "0",
        BUILDKITE_BUILD_NUMBER: "123",
        BUILDKITE_PIPELINE_SLUG: "elasticsearch-pull-request-validate-prometheus-compliance",
        ...overrides,
      },
    });
  }

  test("forwards every event with its run identity, including fields added by promcheck", () => {
    const events = [
      { type: "build_info", version: "v1" },
      { type: "query", error: "timeout" },
      COUNTS,
      ROOT,
      { ...ROOT, label: "$.labels.dashboard[*]", value: "api", success_pct: 33.33, new_field: true },
      { type: "group_distribution", threshold_pct: 80, group_count: 2 },
    ];
    const r = run({ TEST_LOG: events.map((row) => JSON.stringify(row)).join("\n") });
    expect(r.status, r.stdout + r.stderr).toBe(0);
    const lines = readFileSync(join(dir, "uploads.jsonl"), "utf8").trim().split("\n").map((row) => JSON.parse(row));
    expect(lines).toEqual(events.flatMap((row, i) => [
      { create: { _id: `job-123-${i + 1}` } },
      { "@timestamp": "2026-12-01T04:00:00Z", run_id: "job-123", dataset: "compliance-tester",
        buildkite: { build_number: 123 }, promcheck: { [row.type]: row } },
    ]));
    expect(readFileSync(join(dir, "upload.url"), "utf8")).toBe("https://results.example/synthetics-promql.support-experimental/_bulk");
    expect(r.stdout + r.stderr).not.toContain("fake-results-key");
  });

  test("keeps bulk action and document pairs together across batches", () => {
    const row = JSON.stringify({ type: "query", status: "match" });
    const r = run({ TEST_LOG: Array(501).fill(row).join("\n") });
    expect(r.status, r.stderr).toBe(0);
    const lastBatch = readFileSync(join(dir, "upload.json"), "utf8").trim().split("\n");
    expect(lastBatch).toHaveLength(2);
    expect(JSON.parse(lastBatch[0])).toEqual({ create: { _id: "job-123-501" } });
    expect(readFileSync(join(dir, "uploads.jsonl"), "utf8").trim().split("\n")).toHaveLength(1002);
  });

  test("forwards ungrouped output the same way", () => {
    const r = run({ PROMCHECK_GROUP_BY: "", TEST_LOG: JSON.stringify(COUNTS) });
    expect(r.status, r.stderr).toBe(0);
    expect(readFileSync(join(dir, "args.log"), "utf8")).not.toContain("--groupby");
    expect(JSON.parse(readFileSync(join(dir, "upload.json"), "utf8").trim().split("\n")[1]).promcheck.summary).toEqual(COUNTS);
  });

  test("uses the shared JSON runner, agent sizing, and CI Gradle options", () => {
    const r = run();
    expect(r.status, r.stderr).toBe(0);
    const args = readFileSync(join(dir, "args.log"), "utf8");
    expect(args).toContain("--output json --concurrency 8 --groupby $.labels.dashboard[*] -- --build-cache --scan --configuration-cache");
    expect(args).toContain("-Dtests.es.node.processors=8 -Dtests.heap.size=2048m");
    expect(readFileSync(join(dir, "output", "promcheck.stderr.log"), "utf8")).toBe("nightly diagnostics\n");
    expect(readFileSync(join(dir, "output", "promcheck.log"), "utf8")).not.toContain("diagnostics");
  });

  test("accepts already-created records on bulk retry", () => {
    const r = run({ TEST_RESPONSE: '{"errors":true,"items":[{"create":{"status":201}},{"create":{"status":409,"error":{"type":"version_conflict_engine_exception"}}}]}' });
    expect(r.status, r.stderr).toBe(0);
  });

  test("loads the destination from Vault", () => {
    const r = run({ PROMCHECK_RESULTS_URL: "", PROMCHECK_RESULTS_API_KEY: "", PROMCHECK_RESULTS_SECRET: "secret/test" });
    expect(r.status, r.stderr).toBe(0);
    expect(readFileSync(join(dir, "upload.url"), "utf8")).toContain("https://vault-results.example/");
    expect(r.stdout + r.stderr).not.toContain("vault-key");
  });

  test("does not upload an incomplete run", () => {
    expect(run({ TEST_RC: "2" }).status).not.toBe(0);
    expect(existsSync(join(dir, "upload.json"))).toBe(false);
  });

  test.each([
    { TEST_RC: "2" },
    { TEST_LOG: "starting..." },
    { TEST_LOG: VERDICT + "\n{broken" },
    { TEST_UPLOAD_RC: "22" },
    { TEST_RESPONSE: '{"error":"rejected"}' },
    { TEST_RESPONSE: '{"errors":true,"items":[{"create":{"status":400,"error":{"type":"mapper_parsing_exception"}}}]}' },
    { PROMCHECK_TEST_INSTANCE_TIMEOUT: "soon" },
    { PROMCHECK_RESULTS_NAMESPACE: "" },
    { PROMCHECK_RESULTS_NAMESPACE: "../default" },
  ])("fails on incomplete runs, invalid configuration, or upload errors: %j", (env) => {
    expect(run(env).status).not.toBe(0);
  });
});
