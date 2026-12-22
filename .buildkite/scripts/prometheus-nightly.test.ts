import { spawnSync } from "child_process";
import { mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, resolve } from "path";
import { afterEach, beforeEach, describe, expect, test } from "vitest";
import { parse } from "yaml";

const PROMCHECK_ENV = parse(readFileSync(resolve(import.meta.dirname, "../pipelines/pull-request-validate-prometheus-compliance.yml"), "utf8")).env;
const SCRIPT = resolve(import.meta.dirname, "validate-prometheus-compliance.sh");
const SUMMARY = { type: "summary", error: 1 };
const EVENTS = [
  { type: "build_info", version: "v1" },
  { type: "query", error: "timeout" },
  SUMMARY,
  { type: "group_summary", label: "$", value: null, success_pct: 25 },
  { type: "group_summary", label: "$.labels.dashboard[*]", value: "api", success_pct: 33.33, new_field: true },
  { type: "group_distribution", threshold_pct: 80, group_count: 2 },
];

describe("validate-prometheus-compliance.sh --nightly", () => {
  let dir: string;
  beforeEach(() => {
    dir = mkdtempSync(join(tmpdir(), "prometheus-nightly-"));
    mkdirSync(join(dir, "bin"));
    mkdirSync(join(dir, "uploads"));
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
    --data-binary) file=\${2#@}; cp "$file" "$TEST_DIR/uploads/"; shift ;;
    https://*) url=$1 ;;
  esac
  shift
done
case "$url" in
  */releases/tags/*) printf '{"assets":[{"name":"promcheck-linux-amd64","url":"https://assets/binary"},{"name":"promcheck-linux-arm64","url":"https://assets/binary"},{"name":"grafanalabs-top100.tar.gz","url":"https://assets/corpus"},{"name":"compliance-tester.tar.gz","url":"https://assets/corpus"}]}' ;;
  https://assets/binary) cp "$TEST_DIR/promcheck" "$out" ;;
  https://assets/corpus) touch "$out" ;;
  https://api.buildkite.com/v2/organizations/elastic/pipelines/elasticsearch-pull-request-validate-prometheus-compliance/builds/123) printf '%s' "$TEST_BUILD" ;;
  */_bulk?*) printf '%s' "$url" > "$TEST_DIR/upload.url"; printf '%s' "$TEST_RESPONSE" > "$out"; exit "$TEST_UPLOAD_RC" ;;
  *) exit 99 ;;
esac
`, { mode: 0o755 });
  });
  afterEach(() => rmSync(dir, { recursive: true, force: true }));

  function run(overrides: Record<string, string> = {}, options = ["--group-by", "$.labels.dashboard[*]"]) {
    return spawnSync("bash", [SCRIPT, "--nightly", ...options], {
      encoding: "utf8",
      env: {
        ...process.env,
        PATH: `${join(dir, "bin")}:${process.env.PATH}`,
        ...PROMCHECK_ENV,
        PROMCHECK_WORKLOAD: "compliance-tester",
        GH_TOKEN: "fake-github-token",
        GRADLEW: "./gradlew --build-cache --scan",
        PROMCHECK_RESULTS_NAMESPACE: "experimental",
        PROMCHECK_RESULTS_URL: "https://results.example/",
        PROMCHECK_RESULTS_API_KEY: "fake-results-key",
        PROMCHECK_OUTPUT_DIR: join(dir, "output"),
        BUILDKITE_JOB_ID: "job-123",
        BUILDKITE_ORGANIZATION_SLUG: "elastic",
        BUILDKITE_API_TOKEN: "fake-buildkite-key",
        TEST_BUILD: '{"scheduled_at":"2026-12-01T04:00:00Z","started_at":"2026-12-04T15:24:00Z"}',
        TEST_DIR: dir,
        TEST_LOG: EVENTS.map((row) => JSON.stringify(row)).join("\n"),
        TEST_RC: "1",
        TEST_RESPONSE: '{"errors":false}',
        TEST_UPLOAD_RC: "0",
        BUILDKITE_BUILD_NUMBER: "123",
        BUILDKITE_PIPELINE_SLUG: "elasticsearch-pull-request-validate-prometheus-compliance",
        ...overrides,
      },
    });
  }

  function uploadedBatches() {
    const uploads = join(dir, "uploads");
    return readdirSync(uploads).sort().map(file =>
      readFileSync(join(uploads, file), "utf8").trim().split("\n").map(line => JSON.parse(line))
    );
  }

  test("forwards every event with the scheduled timestamp and executing job ID", () => {
    const r = run();
    expect(r.status, r.stdout + r.stderr).toBe(0);
    expect(uploadedBatches().flat()).toEqual(EVENTS.flatMap((row, i) => [
      { create: { _id: `job-123-${i + 1}` } },
      { "@timestamp": "2026-12-01T04:00:00Z", run_id: "job-123", dataset: "compliance-tester",
        buildkite: { build_number: 123 }, promcheck: { [row.type]: row } },
    ]));
    expect(readFileSync(join(dir, "upload.url"), "utf8")).toBe("https://results.example/synthetics-promql.support-experimental/_bulk?filter_path=errors,items.create.error");
    expect(r.stdout + r.stderr).not.toContain("fake-results-key");
  });

  test("keeps bulk action and document pairs together across batches", () => {
    const row = JSON.stringify({ type: "query", status: "match" });
    const r = run({ TEST_LOG: Array(501).fill(row).join("\n") });
    expect(r.status, r.stderr).toBe(0);
    const batches = uploadedBatches();
    expect(batches.map(batch => batch.length)).toEqual([1000, 2]);
    expect(batches[1][0]).toEqual({ create: { _id: "job-123-501" } });
  });

  test("forwards ungrouped output the same way", () => {
    const r = run({ TEST_LOG: JSON.stringify(SUMMARY) }, []);
    expect(r.status, r.stderr).toBe(0);
    expect(readFileSync(join(dir, "args.log"), "utf8")).not.toContain("--group-by");
    expect(uploadedBatches()[0][1].promcheck.summary).toEqual(SUMMARY);
  });

  test("uses the shared JSON runner, agent sizing, and CI Gradle options", () => {
    const r = run();
    expect(r.status, r.stderr).toBe(0);
    const args = readFileSync(join(dir, "args.log"), "utf8");
    expect(args).toContain("--output json --concurrency 8 --group-by $.labels.dashboard[*] -- --build-cache --scan --configuration-cache");
    expect(args).toContain("-Dtests.es.node.processors=8 -Dtests.heap.size=2048m");
    expect(readFileSync(join(dir, "output", "promcheck.stderr.log"), "utf8")).toBe("nightly diagnostics\n");
    expect(readFileSync(join(dir, "output", "promcheck.log"), "utf8")).not.toContain("diagnostics");
  });

  test("accepts already-created records on bulk retry", () => {
    const r = run({ TEST_RESPONSE: '{"errors":true,"items":[{"create":{"error":{"type":"version_conflict_engine_exception"}}}]}' });
    expect(r.status, r.stderr).toBe(0);
  });

  test.each(["PROMCHECK_RESULTS_SECRET_PATH", "PROMCHECK_RESULTS_SECRET"])("loads the destination from Vault using %s", (key) => {
    const r = run({ PROMCHECK_RESULTS_URL: "", PROMCHECK_RESULTS_API_KEY: "", [key]: "secret/test" });
    expect(r.status, r.stderr).toBe(0);
    expect(readFileSync(join(dir, "upload.url"), "utf8")).toContain("https://vault-results.example/");
    expect(r.stdout + r.stderr).not.toContain("vault-key");
  });

  test("does not upload an incomplete run", () => {
    expect(run({ TEST_RC: "2" }).status).not.toBe(0);
    expect(uploadedBatches()).toEqual([]);
  });

  test.each([
    { TEST_BUILD: "{}" },
    { TEST_LOG: JSON.stringify(SUMMARY) + "\n{broken" },
    { TEST_UPLOAD_RC: "22" },
    { TEST_RESPONSE: '{"error":"rejected"}' },
    { TEST_RESPONSE: '{"errors":true,"items":[{"create":{"error":{"type":"version_conflict_engine_exception"}}},{"create":{"error":{"type":"mapper_parsing_exception"}}}]}' },
    { PROMCHECK_TEST_INSTANCE_TIMEOUT: "soon" },
    { PROMCHECK_RESULTS_NAMESPACE: "" },
    { PROMCHECK_RESULTS_NAMESPACE: "../default" },
  ])("fails on incomplete runs, invalid configuration, or upload errors: %j", (env) => {
    expect(run(env).status).not.toBe(0);
  });
});
