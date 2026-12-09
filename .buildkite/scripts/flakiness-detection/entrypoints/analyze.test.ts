import { describe, expect, test } from "vitest";
import { mkdtemp, mkdir, writeFile } from "fs/promises";
import { tmpdir } from "os";
import { join, dirname } from "path";

import { analyzeReports, type BatchSummary, type FlakinessReport, type TestSummary } from "../analyzer/junit-reports-analyzer.ts";
import { BLOCK_ALL_PRS, BLOCKING_LABELS, type NonBlockingTest, type SkippedTest } from "../domain.ts";

import {
  allTargetTasksSkipped,
  buildFailedPayload,
  isPullRequestBuild,
  type JobReportSummary,
  type JobStatusWithSignals,
  notApplicablePayload,
  parseReportInputs,
  payloadFromSummary,
  provenFlakinessJobs,
  reportErrorPayload,
  shouldBlock,
  summarizeJobReport,
} from "./analyze.ts";

describe("notApplicablePayload", () => {
  test("maps a skipped javaRestTest to a zeroed not_applicable record carrying the resolver's reason", () => {
    const t: SkippedTest = {
      gradleProject: ":x-pack:plugin:logsdb:qa:rolling-upgrade",
      kind: "javaRestTest",
      sourceSet: "javaRestTest",
      fqcn: "org.elasticsearch.xpack.logsdb.SomeIT",
      reason: "no-runnable-task",
    };

    expect(notApplicablePayload(t)).toEqual({
      jobId: "not-applicable:javaRestTest::x-pack:plugin:logsdb:qa:rolling-upgrade:org.elasticsearch.xpack.logsdb.SomeIT",
      stepKey: "flakiness-detection:java-rest",
      kind: "javaRestTest",
      rc: 0,
      durationSec: 0,
      realFailures: 0,
      exemptedFailures: 0,
      suiteTimeouts: 0,
      totalCases: 0,
      outcome: "not_applicable",
      timedOut: false,
      failingClasses: [],
      reason: "no-runnable-task",
    });
  });

  test("falls back to a generic reason when the artifact carries none", () => {
    const t: SkippedTest = { gradleProject: ":qa:x", kind: "test", sourceSet: "test", fqcn: "org.FooTests" };
    expect(notApplicablePayload(t).reason).toBe("not-runnable");
  });

  test("uses the full yaml descriptor as the target for a yaml case", () => {
    const t: SkippedTest = {
      gradleProject: ":qa:mixed",
      kind: "yamlRestTestCase",
      sourceSet: "yamlRestTest",
      fqcn: "org.elasticsearch.SomeYamlIT",
      yamlTest: "test {yaml=10_basic/Foo}",
    };

    const payload = notApplicablePayload(t);
    expect(payload.outcome).toBe("not_applicable");
    expect(payload.jobId).toContain("org.elasticsearch.SomeYamlIT.test {yaml=10_basic/Foo}");
    expect(payload.stepKey).toBe("flakiness-detection:yaml-case");
  });
});

describe("buildFailedPayload", () => {
  test("is a single build_failed record keyed under flakiness-orchestration (not a test batch)", () => {
    const payload = buildFailedPayload();
    // Must NOT be under the `flakiness-detection:` prefix the external batch-job
    // metric predicate matches - otherwise this synthetic record would be counted
    // as a test batch.
    expect(payload.stepKey).toBe("flakiness-orchestration:compile");
    expect(payload.stepKey.startsWith("flakiness-detection:")).toBe(false);
    expect(payload).toEqual({
      jobId: "build-failed:precompile",
      stepKey: "flakiness-orchestration:compile",
      kind: "",
      rc: 1,
      durationSec: 0,
      realFailures: 0,
      exemptedFailures: 0,
      suiteTimeouts: 0,
      totalCases: 0,
      outcome: "build_failed",
      timedOut: false,
      failingClasses: [],
      reason: "precompile",
    });
  });
});

describe("parseReportInputs", () => {
  const SKIP = '[{"gradleProject":":qa","kind":"javaRestTest","sourceSet":"javaRestTest","fqcn":"org.foo.SomeIT"}]';
  const env = (compileFailed: string | undefined, skippedCount: string | undefined) => ({
    FLAKINESS_COMPILE_FAILED: compileFailed,
    FLAKINESS_SKIPPED_COUNT: skippedCount,
  });

  /** The regression: the compile failure used to come from a marker file a failed download turned into "compiled". */
  test("a compile failure comes from the env alone, with no file involved", () => {
    expect(parseReportInputs(env("true", "0"), null)).toEqual({ compileFailed: true, skipped: [], problems: [] });
  });

  test("with nothing skipped the skip list is not consulted", () => {
    expect(parseReportInputs(env("false", "0"), null)).toEqual({ compileFailed: false, skipped: [], problems: [] });
  });

  test("a skip list holding the declared count is read", () => {
    const r = parseReportInputs(env("false", "1"), SKIP);
    expect(r.problems).toEqual([]);
    expect(r.skipped).toHaveLength(1);
  });

  test.each([
    ["absent", null, /did not reach this step, but the generate step declared 1/],
    ["not JSON", "[", /not valid JSON/],
    ["not an array", "{}", /not a JSON array/],
    ["shorter than declared", "[]", /has 0 entries, but the generate step declared 1/],
    ["longer than declared", `[${SKIP.slice(1, -1)},${SKIP.slice(1, -1)}]`, /has 2 entries, but the generate step declared 1/],
  ])("a skip list that is %s is a problem, not an empty list", (_, text, problem) => {
    const r = parseReportInputs(env("false", "1"), text);
    expect(r.problems).toEqual([expect.stringMatching(problem)]);
  });

  test("a missing or malformed declaration is a problem, never a default", () => {
    const r = parseReportInputs(env(undefined, "x"), null);
    expect(r.problems).toEqual([
      expect.stringContaining("FLAKINESS_COMPILE_FAILED is undefined"),
      expect.stringContaining('FLAKINESS_SKIPPED_COUNT is "x"'),
      "flakiness-skipped.json did not reach this step",
    ]);
  });
});

describe("reportErrorPayload", () => {
  test("is an infra_fail record keyed under flakiness-orchestration (not a test batch)", () => {
    const payload = reportErrorPayload();
    expect(payload.stepKey.startsWith("flakiness-detection:")).toBe(false);
    expect(payload).toEqual(
      expect.objectContaining({ jobId: "report-error:inputs", outcome: "infra_fail", infraSubtype: "report_error" })
    );
    expect(payload.realFailures).toBe(0);
    expect(payload.exemptedFailures).toBe(0);
  });
});

describe("provenFlakinessJobs", () => {
  test("counts only the jobs where a test actually failed on a re-run", () => {
    const payloads = [
      { outcome: "clean_pass" },
      { outcome: "flaky_detected" },
      { outcome: "flaky_detected" },
    ];
    expect(provenFlakinessJobs(payloads)).toHaveLength(2);
  });

  test("no other outcome qualifies, including a timeout with no failing test", () => {
    const payloads = [
      { outcome: "timeout" },
      { outcome: "infra_fail" },
      { outcome: "hang" },
      { outcome: "not_applicable" },
      { outcome: "clean_pass" },
    ];
    expect(provenFlakinessJobs(payloads)).toEqual([]);
  });

  test("a build_failed PR is not blocked here - its own main build is already red", () => {
    expect(provenFlakinessJobs([buildFailedPayload()])).toEqual([]);
  });

  test("a proven failure alongside an unrelated timeout still counts", () => {
    expect(provenFlakinessJobs([{ outcome: "timeout" }, { outcome: "flaky_detected" }])).toHaveLength(1);
  });

  test("nothing to report when no job ran", () => {
    expect(provenFlakinessJobs([])).toEqual([]);
  });

  test("an exempted job does not qualify, alone or next to a proven one", () => {
    expect(provenFlakinessJobs([{ outcome: "exempted" }])).toEqual([]);
    expect(provenFlakinessJobs([{ outcome: "exempted" }, { outcome: "flaky_detected" }])).toEqual([{ outcome: "flaky_detected" }]);
  });
});

describe("summarizeJobReport", () => {
  const batch = (totalCases: number): BatchSummary => ({
    reportPath: "TEST-x.xml",
    totalCases,
    failed: 0,
    suiteTimeoutMarkers: 0,
    tempDirExhaustedMarkers: 0,
  });
  const row = (className: string, method: string, failures: number, exemptReason?: string): TestSummary => ({
    className,
    method,
    passes: 1,
    failures,
    failureKinds: [],
    exampleFailures: [],
    iterationDependent: false,
    ...(exemptReason === undefined ? {} : { exemptReason }),
  });
  const report = (perTest: TestSummary[], batches: BatchSummary[] = []): FlakinessReport => ({
    batches,
    perTest,
    tempDirExhaustedClasses: [],
    totals: { iterations: 0, realFailures: 4, exemptedFailures: 2, suiteTimeoutMarkers: 3, tempDirExhaustedMarkers: 0, successfulCases: 0 },
  });

  test("takes the failure counts from the totals and sums the cases of every batch", () => {
    expect(summarizeJobReport(report([], [batch(3), batch(4)]))).toEqual({
      realFailures: 4,
      exemptedFailures: 2,
      suiteTimeouts: 3,
      totalCases: 7,
      failingClasses: [],
    });
  });

  test("lists each class with a real failure once, in first-seen order", () => {
    const perTest = [row("B", "t1", 1), row("A", "t1", 0), row("A", "t2", 2), row("B", "t2", 1)];
    expect(summarizeJobReport(report(perTest)).failingClasses).toEqual(["B", "A"]);
  });

  test("a class with an exempted and a real failure is listed, one with only exempted failures is not", () => {
    const perTest = [row("Mixed", "exempt", 3, "listed"), row("Mixed", "real", 1), row("Listed", "exempt", 2, "listed")];
    expect(summarizeJobReport(report(perTest)).failingClasses).toEqual(["Mixed"]);
  });

  test("caps failingClasses at 50", () => {
    const perTest = Array.from({ length: 60 }, (_, i) => row(`C${i}`, "t", 1));
    const failingClasses = summarizeJobReport(report(perTest)).failingClasses;
    expect(failingClasses).toHaveLength(50);
    expect(failingClasses[49]).toBe("C49");
  });
});

describe("payloadFromSummary", () => {
  const listed: NonBlockingTest[] = [{ className: "org.acme.LeakyIT", method: "testLeaks", reason: "Leaves an index behind." }];
  const status = (rc: number, signals: Partial<JobStatusWithSignals> = {}): JobStatusWithSignals => ({
    jobId: "job-1",
    stepKey: "flakiness-detection:internal-cluster-test",
    kind: "internalClusterTest",
    rc,
    durationSec: 600,
    oomDetected: false,
    taskSkipped: false,
    ...signals,
  });
  const zeroed: JobReportSummary = { realFailures: 0, exemptedFailures: 0, suiteTimeouts: 0, totalCases: 0, failingClasses: [] };

  // The same report the analyze step would build from one job's downloaded XML.
  async function summaryOf(suites: { className: string; cases: string[] }[]): Promise<JobReportSummary> {
    const root = await mkdtemp(join(tmpdir(), "analyze-payload-"));
    for (const s of suites) {
      const full = join(root, `server/build/test-results/internalClusterTest/TEST-${s.className}.xml`);
      await mkdir(dirname(full), { recursive: true });
      await writeFile(
        full,
        `<?xml version="1.0" encoding="UTF-8"?>\n<testsuite name="${s.className}" tests="${s.cases.length}">\n${s.cases.join("\n")}\n</testsuite>`,
        "utf8"
      );
    }
    return summarizeJobReport(await analyzeReports([root], undefined, listed));
  }
  const pass = (className: string, name: string) => `  <testcase classname="${className}" name="${name}"/>`;
  const fail = (className: string, name: string) =>
    `  <testcase classname="${className}" name="${name}">\n    <failure type="java.lang.AssertionError" message="boom"/>\n  </testcase>`;
  const leakyIterations = [
    pass("org.acme.LeakyIT", "testLeaks {seed=[AAAA:1]}"),
    fail("org.acme.LeakyIT", "testLeaks {seed=[AAAA:2]}"),
    fail("org.acme.LeakyIT", "testLeaks {seed=[AAAA:3]}"),
  ];

  test("a job whose only failures are on the list is exempted and carries their count, even with a non-zero rc", async () => {
    const summary = await summaryOf([{ className: "org.acme.LeakyIT", cases: leakyIterations }]);
    expect(payloadFromSummary(status(1), summary)).toEqual({
      jobId: "job-1",
      stepKey: "flakiness-detection:internal-cluster-test",
      kind: "internalClusterTest",
      rc: 1,
      durationSec: 600,
      realFailures: 0,
      exemptedFailures: 2,
      suiteTimeouts: 0,
      totalCases: 3,
      outcome: "exempted",
      timedOut: false,
      failingClasses: [],
    });
  });

  test("an exempted job that hit the timeout keeps timedOut", async () => {
    const summary = await summaryOf([{ className: "org.acme.LeakyIT", cases: leakyIterations }]);
    expect(payloadFromSummary(status(124), summary)).toMatchObject({ outcome: "exempted", timedOut: true, exemptedFailures: 2 });
  });

  test("a real failure next to exempted ones is flaky_detected and names only the class that really failed", async () => {
    const summary = await summaryOf([
      { className: "org.acme.LeakyIT", cases: leakyIterations },
      { className: "org.acme.FlakyIT", cases: [pass("org.acme.FlakyIT", "testRace"), fail("org.acme.FlakyIT", "testRace")] },
    ]);
    expect(payloadFromSummary(status(1), summary)).toMatchObject({
      outcome: "flaky_detected",
      realFailures: 1,
      exemptedFailures: 2,
      totalCases: 5,
      failingClasses: ["org.acme.FlakyIT"],
    });
  });

  test("copies the counts and failing classes of the summary into the payload", () => {
    const summary: JobReportSummary = { realFailures: 3, exemptedFailures: 1, suiteTimeouts: 2, totalCases: 40, failingClasses: ["A", "B"] };
    expect(payloadFromSummary(status(1), summary)).toMatchObject({
      realFailures: 3,
      exemptedFailures: 1,
      suiteTimeouts: 2,
      totalCases: 40,
      failingClasses: ["A", "B"],
      outcome: "flaky_detected",
    });
  });

  test("a batch whose tasks Gradle all skipped is not_applicable with the task-skipped reason", () => {
    const payload = payloadFromSummary(status(0, { taskSkipped: true }), zeroed);
    expect(payload).toMatchObject({ outcome: "not_applicable", reason: "task-skipped" });
    expect(payload).not.toHaveProperty("infraSubtype");
  });

  test("a heap dump on a failed run gives infra_fail with the oom subtype and no reason", () => {
    const payload = payloadFromSummary(status(1, { oomDetected: true }), zeroed);
    expect(payload).toMatchObject({ outcome: "infra_fail", infraSubtype: "oom" });
    expect(payload).not.toHaveProperty("reason");
  });

  test("the classification-only signals are not part of the payload", () => {
    const payload = payloadFromSummary(status(0, { oomDetected: true, taskSkipped: true }), zeroed);
    expect(payload).not.toHaveProperty("oomDetected");
    expect(payload).not.toHaveProperty("taskSkipped");
  });
});

describe("isPullRequestBuild", () => {
  test("a PR number is a PR build", () => {
    expect(isPullRequestBuild("12345")).toBe(true);
  });

  test('"false" is what Buildkite sets on every non-PR build, such as the manual pipeline', () => {
    expect(isPullRequestBuild("false")).toBe(false);
  });

  test("an unset value is not a PR build, so proven flakiness fails it", () => {
    expect(isPullRequestBuild("")).toBe(false);
    expect(isPullRequestBuild("  ")).toBe(false);
  });
});

describe("shouldBlock", () => {
  const OPTED_IN = BLOCKING_LABELS[0];
  const OTHER_LABELS = ">bug,Team:NotIncludedTeam";
  const PR = "12345";
  const NOT_A_PR = "false";
  const PROVEN = [{ outcome: "clean_pass" }, { outcome: "flaky_detected" }];
  const CLEAN = [{ outcome: "clean_pass" }, { outcome: "timeout" }];

  describe("on a PR build with blocking for all PRs off", () => {
    const pr = (labels: string) => ({ pullRequest: PR, labels, blockAllPrs: false });

    test("blocks when flakiness was proven AND the PR opted in, naming the label", () => {
      expect(shouldBlock(PROVEN, pr(`>bug,${OPTED_IN}`))).toEqual({ block: true, reason: `PR labelled ${OPTED_IN}` });
    });

    test("a proven failure on a PR that did not opt in is reported, not blocked", () => {
      expect(shouldBlock(PROVEN, pr(OTHER_LABELS))).toEqual({
        block: false,
        reason: "this PR carries no blocking label",
      });
      expect(shouldBlock(PROVEN, pr("")).block).toBe(false);
    });

    test("an opted-in PR with nothing proven still passes", () => {
      expect(shouldBlock(CLEAN, pr(OPTED_IN)).block).toBe(false);
      expect(shouldBlock([], pr(OPTED_IN)).block).toBe(false);
    });
  });

  describe("on a PR build with blocking for all PRs on", () => {
    const pr = (labels: string) => ({ pullRequest: PR, labels, blockAllPrs: true });

    test("a proven failure blocks without any label", () => {
      expect(shouldBlock(PROVEN, pr(""))).toEqual({ block: true, reason: "blocking is enabled for all PRs" });
      expect(shouldBlock(PROVEN, pr(OTHER_LABELS)).block).toBe(true);
    });

    test("the labels are a no-op, so the reason names the switch rather than the label", () => {
      expect(shouldBlock(PROVEN, pr(OPTED_IN))).toEqual({ block: true, reason: "blocking is enabled for all PRs" });
    });

    test("nothing proven still passes", () => {
      expect(shouldBlock(CLEAN, pr(OPTED_IN)).block).toBe(false);
      expect(shouldBlock([], pr("")).block).toBe(false);
    });
  });

  describe("on a non-PR build, i.e. the manual pipeline", () => {
    test("a proven failure blocks regardless of the labels and the all-PRs switch", () => {
      for (const pullRequest of [NOT_A_PR, ""]) {
        for (const labels of ["", OPTED_IN, OTHER_LABELS]) {
          for (const blockAllPrs of [false, true]) {
            expect(shouldBlock(PROVEN, { pullRequest, labels, blockAllPrs }).block).toBe(true);
          }
        }
      }
    });

    test("the reason shows the raw value, so a PR build missing its PR number is easy to spot", () => {
      expect(shouldBlock(PROVEN, { pullRequest: NOT_A_PR, labels: "" }).reason).toBe(
        'this is not a PR build (BUILDKITE_PULL_REQUEST="false")'
      );
      expect(shouldBlock(PROVEN, { pullRequest: "", labels: "" }).reason).toBe(
        'this is not a PR build (BUILDKITE_PULL_REQUEST="")'
      );
    });

    test("nothing proven still passes", () => {
      expect(shouldBlock(CLEAN, { pullRequest: NOT_A_PR, labels: "" }).block).toBe(false);
      expect(shouldBlock([], { pullRequest: NOT_A_PR, labels: "" }).block).toBe(false);
    });
  });

  test("a build that did not compile is never blocked here, under any rule", () => {
    // Its own main build is already red for the same compile error.
    for (const pullRequest of [PR, NOT_A_PR]) {
      for (const blockAllPrs of [false, true]) {
        expect(shouldBlock([buildFailedPayload()], { pullRequest, labels: OPTED_IN, blockAllPrs }).block).toBe(false);
      }
    }
  });

  test("a job whose only failures are exempted is never blocked here, under any rule", () => {
    for (const pullRequest of [PR, NOT_A_PR, ""]) {
      for (const labels of ["", OPTED_IN, OTHER_LABELS]) {
        for (const blockAllPrs of [false, true]) {
          expect(shouldBlock([{ outcome: "exempted" }, { outcome: "clean_pass" }], { pullRequest, labels, blockAllPrs })).toEqual({
            block: false,
            reason: "no job proved flakiness",
          });
        }
      }
    }
  });

  test("an exempted job does not stop a proven one from blocking", () => {
    expect(shouldBlock([{ outcome: "exempted" }, ...PROVEN], { pullRequest: NOT_A_PR, labels: "" }).block).toBe(true);
  });

  test("the all-PRs switch defaults to BLOCK_ALL_PRS", () => {
    expect(shouldBlock(PROVEN, { pullRequest: PR, labels: "" }).block).toBe(BLOCK_ALL_PRS);
  });
});

describe("allTargetTasksSkipped", () => {
  const skipped = (p: string) => ({ path: p, outcome: "SKIPPED" });
  const success = (p: string) => ({ path: p, outcome: "SUCCESS" });

  test("true only when every requested task was skipped", () => {
    expect(allTargetTasksSkipped([":a:test"], [skipped(":a:test")])).toBe(true);
    expect(allTargetTasksSkipped([":a:test", ":b:test"], [skipped(":a:test"), skipped(":b:test")])).toBe(true);
  });

  test("false when any requested task actually ran - a zero-test result is then not explained by onlyIf", () => {
    expect(allTargetTasksSkipped([":a:test", ":b:test"], [skipped(":a:test"), success(":b:test")])).toBe(false);
  });

  test("ignores unrelated SKIPPED tasks, so the muted-tests case is not mislabelled", () => {
    // A healthy build skips plenty of things (processResources with no resources). The target task ran, so
    // zero tests here means the filter matched nothing - a hang, not not_applicable.
    const entries = [success(":a:test"), skipped(":a:processResources"), skipped(":a:processTestResources")];
    expect(allTargetTasksSkipped([":a:test"], entries)).toBe(false);
  });

  test("no verdict when the report is missing or the plan carried no task paths", () => {
    expect(allTargetTasksSkipped([":a:test"], [])).toBe(false);
    expect(allTargetTasksSkipped([], [skipped(":a:test")])).toBe(false);
  });

  test("matches paths exactly, so a prefix cannot cross-match", () => {
    expect(allTargetTasksSkipped([":a:test"], [skipped(":a:testFixtures")])).toBe(false);
  });
});
