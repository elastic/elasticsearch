import { readFileSync } from "fs";
import { spawnSync } from "child_process";
import { resolve } from "path";
import { describe, expect, test } from "vitest";
import { parse, parseAllDocuments } from "yaml";

const ROOT = resolve(import.meta.dirname, "../..");
const PIPELINE_FILE = ".buildkite/pipelines/pull-request-validate-prometheus-compliance.yml";
const pipeline = parse(readFileSync(resolve(ROOT, PIPELINE_FILE), "utf8"));
const catalog = parseAllDocuments(readFileSync(resolve(ROOT, "catalog-info.yaml"), "utf8")).map((doc) => doc.toJS());
const pullRequests = JSON.parse(readFileSync(resolve(ROOT, ".buildkite/pull-requests.json"), "utf8"));

// These are Buildkite expressions evaluated at upload, before any job runs.
const ON_DEMAND_CONDITION = 'build.source != "schedule"';
const NIGHTLY_CONDITION = 'build.source == "schedule"';

describe("shared promcheck YAML pipeline", () => {
  test.each([
    { args: [], message: "Unknown promcheck mode: <unset>" },
    { args: ["unknown"], message: "Unknown promcheck mode: unknown" },
    { args: ["--on-demand", "unknown"], message: "Unknown on-demand action: unknown" },
  ])("rejects invalid invocation $args before starting work", ({ args, message }) => {
    const result = spawnSync("bash", [resolve(ROOT, ".buildkite/scripts/validate-prometheus-compliance.sh"), ...args], {
      encoding: "utf8",
    });
    expect(result.status).toBe(1);
    expect(result.stderr).toContain(message);
    expect(result.stdout).toBe("");
  });

  test("the existing pipeline retains its identity and gains the nightly schedule", () => {
    const entries = catalog.filter((entry) => entry.spec?.implementation?.spec?.pipeline_file === PIPELINE_FILE);
    expect(entries).toHaveLength(1);
    expect(entries[0].metadata.name).toBe("buildkite-pipeline-elasticsearch-pull-request-prom-compliance");
    const config = entries[0].spec.implementation.spec;
    expect(config.schedules["elastic / prometheus / nightly"]).toMatchObject({ branch: "main", cronline: "@daily" });
    expect(config.env.ELASTIC_PR_COMMENTS_ENABLED).toBe("true");
    expect(config.teams).toEqual({ "elasticsearch-team": {}, everyone: { access_level: "BUILD_AND_READ" } });
    expect(catalog.some((entry) => entry.metadata?.name === "buildkite-pipeline-elastic-prometheus-nightly")).toBe(false);
  });

  // The build bot matches the first line of a comment, ignoring case, and passes each named group to the build as
  // GITHUB_PR_COMMENT_VAR_<NAME>, leaving out a group that did not take part in the match. The corpus follows "with",
  // as the benchmark does in "benchmark this with <name>"; the script checks the name.
  test.each([
    { comment: "buildkite run promcheck", workload: undefined },
    { comment: "buildkite run promcheck please", workload: undefined },
    { comment: "@elasticmachine run promcheck", workload: undefined },
    { comment: "buildkite run promcheck with prometheus-go", workload: "prometheus-go" },
    { comment: "buildkite run promcheck with prometheus-go ", workload: "prometheus-go" },
    { comment: "buildkite run promcheck with grafanalabs-top100 please", workload: "grafanalabs-top100" },
    { comment: "@elasticsearchmachine run promcheck with prometheus-go", workload: "prometheus-go" },
  ])("the comment [$comment] starts a build with the corpus $workload", ({ comment, workload }) => {
    const jobs = pullRequests.jobs.filter((job) => job.pipeline_slug === "elasticsearch-pull-request-validate-prometheus-compliance");
    expect(jobs).toHaveLength(1);
    const match = comment.match(new RegExp(jobs[0].trigger_comment_regex, "i"));
    expect(match).not.toBeNull();
    expect(match.groups.workload).toBe(workload);
  });

  test.each([
    "buildkite run promcheck prometheus-go",
    "buildkite run promcheck with",
    "buildkite run promcheck with a b",
    "buildkite run promchecks",
    "please buildkite run promcheck",
  ])(
    "the comment [%s] starts no build",
    (comment) => {
      const job = pullRequests.jobs.find((job) => job.pipeline_slug === "elasticsearch-pull-request-validate-prometheus-compliance");
      expect(comment.match(new RegExp(job.trigger_comment_regex, "i"))).toBeNull();
    }
  );

  test("build source alone selects nightly or the PR-only steps", () => {
    expect(pipeline.steps.filter((step) => step.if === ON_DEMAND_CONDITION).map((step) => step.key)).toEqual([
      "notify", "validate-prometheus-compliance",
    ]);
    expect(pipeline.steps.filter((step) => step.if === NIGHTLY_CONDITION).map((step) => step.key)).toEqual(["prometheus-nightly"]);
  });

  test("both modes and the notification use the single script", () => {
    const script = ".buildkite/scripts/validate-prometheus-compliance.sh";
    expect(pipeline.steps.map((step) => step.command)).toEqual([
      `${script} --on-demand notify`, `${script} --on-demand`, `${script} --nightly --group-by "$.labels.dashboard[*]"`,
    ]);
  });

  test("anchors share the runner settings while retaining PR-only retries", () => {
    const pr = pipeline.steps.find((step) => step.key === "validate-prometheus-compliance");
    const nightly = pipeline.steps.find((step) => step.key === "prometheus-nightly");
    expect(nightly.agents).toEqual(pr.agents);
    expect(nightly.timeout_in_minutes).toBe(pr.timeout_in_minutes);
    expect(pr.retry.automatic).toHaveLength(2);
    expect(nightly.retry).toBeUndefined();
  });

  test("Overview configuration is scoped to the experimental nightly step", () => {
    expect(pipeline.env.PROMCHECK_RESULTS_SECRET_PATH).toBeUndefined();
    expect(pipeline.env.PROMCHECK_RESULTS_NAMESPACE).toBeUndefined();
    const nightly = pipeline.steps.find((step) => step.key === "prometheus-nightly");
    expect(nightly.matrix).toEqual(["grafanalabs-top100", "compliance-tester"]);
    expect(nightly.env.PROMCHECK_WORKLOAD).toBe("{{matrix}}");
    expect(nightly.env.PROMCHECK_RESULTS_NAMESPACE).toBe("experimental");
    expect(nightly.env.PROMCHECK_RESULTS_SECRET_PATH).toBe("secret/ci/elastic-elasticsearch/promcheck-results");
    expect(nightly.env.PROMCHECK_RESULTS_URL).toBe("https://overview-elastic-cloud-com.es.us-east-1.aws.found.io");
  });
});
