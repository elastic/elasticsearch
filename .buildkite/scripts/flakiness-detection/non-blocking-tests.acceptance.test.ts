import { describe, expect, test } from "vitest";
import { mkdtemp, mkdir, writeFile } from "fs/promises";
import { tmpdir } from "os";
import { join, dirname } from "path";

// Namespace imports, so that a missing export fails the test using it rather than the whole file.
import * as domain from "./domain.ts";
import type { NonBlockingTest } from "./domain.ts";
import * as analyzer from "./analyzer/junit-reports-analyzer.ts";
import * as outcome from "./analyzer/outcome.ts";
import * as render from "./analyzer/render.ts";
import * as analyze from "./entrypoints/analyze.ts";

// Acceptance tests for the NON_BLOCKING_TESTS escape hatch: JUnit XML on disk, through the analyzer, the
// per-job summary, the outcome taxonomy, the blocking verdict and the annotation.

const THRESHOLD = 3480;

const LISTED_CLASS = "org.example.ListedClassTests";
const MIXED = "org.example.MixedTests";
const OTHER = "org.example.OtherTests";

const CLASS_REASON = "Creates an index in every iteration and never deletes it.";
const METHOD_REASON = "Reads a static counter that the previous iteration left behind.";

const LIST: NonBlockingTest[] = [
  { className: LISTED_CLASS, reason: CLASS_REASON },
  { className: MIXED, method: "testExempt", reason: METHOD_REASON },
];

const EXEMPTED_LINE = (n: number) => `- Exempted failures: ${n} (tests on the non-blocking list; they do not fail the build)`;
const NON_BLOCKING_HEADING = "### Non-blocking failures";
const NON_BLOCKING_HEADER = "| Class | Method | Pass | Fail | Reason |";

const PR_ALL_BLOCKING = { pullRequest: "123", labels: "", blockAllPrs: true };
const NON_PR = { pullRequest: "false", labels: "" };

describe("findNonBlockingTest", () => {
  test("an entry without a method covers every method of the class, parameterised ones included", () => {
    const list: NonBlockingTest[] = [{ className: LISTED_CLASS, reason: CLASS_REASON }];
    expect(domain.findNonBlockingTest(LISTED_CLASS, "testAnything", list)).toEqual(list[0]);
    expect(domain.findNonBlockingTest(LISTED_CLASS, "testOther {p0=x}", list)).toEqual(list[0]);
  });

  test("an entry with a method matches that exact method and its parameterised variants", () => {
    const list: NonBlockingTest[] = [{ className: MIXED, method: "testFoo", reason: METHOD_REASON }];
    expect(domain.findNonBlockingTest(MIXED, "testFoo", list)).toEqual(list[0]);
    expect(domain.findNonBlockingTest(MIXED, "testFoo {p0=x}", list)).toEqual(list[0]);
    expect(domain.findNonBlockingTest(MIXED, "testFoo {p0=x, p1=y}", list)).toEqual(list[0]);
  });

  test("an entry with a method does not match a method that only shares its prefix, nor another class", () => {
    const list: NonBlockingTest[] = [{ className: MIXED, method: "testFoo", reason: METHOD_REASON }];
    expect(domain.findNonBlockingTest(MIXED, "testFooBar", list)).toBeUndefined();
    expect(domain.findNonBlockingTest(MIXED, "testBar", list)).toBeUndefined();
    expect(domain.findNonBlockingTest(OTHER, "testFoo", list)).toBeUndefined();
    expect(domain.findNonBlockingTest(`${MIXED}Extra`, "testFoo", list)).toBeUndefined();
  });

  test("class names are matched exactly, not by prefix", () => {
    const list: NonBlockingTest[] = [{ className: LISTED_CLASS, reason: CLASS_REASON }];
    expect(domain.findNonBlockingTest(`${LISTED_CLASS}2`, "testAnything", list)).toBeUndefined();
    expect(domain.findNonBlockingTest("org.example.ListedClass", "testAnything", list)).toBeUndefined();
  });

  test("returns undefined for an empty list", () => {
    expect(domain.findNonBlockingTest(MIXED, "testFoo", [])).toBeUndefined();
  });

  test("defaults to NON_BLOCKING_TESTS", () => {
    const entry = domain.findNonBlockingTest("org.elasticsearch.search.aggregations.metrics.StatsIT", "testScriptCaching");
    expect(entry).toBeDefined();
    expect(entry).toBe(domain.NON_BLOCKING_TESTS.find((e) => e.className === "org.elasticsearch.search.aggregations.metrics.StatsIT"));
  });
});

describe("NON_BLOCKING_TESTS", () => {
  test("holds exactly the four initial entries, each with a reason", () => {
    expect(domain.NON_BLOCKING_TESTS).toHaveLength(4);
    expect(domain.NON_BLOCKING_TESTS.map((e) => `${e.className}#${e.method}`).sort()).toEqual(
      [
        "org.elasticsearch.search.aggregations.metrics.TopHitsIT#testSortOnFieldMappedInOneIndexWithIncompatibleUnmappedType",
        "org.elasticsearch.xpack.rank.rrf.RRFRankCoordinatorCanMatchIT#testCanMatchCoordinator",
        "org.elasticsearch.search.aggregations.metrics.StatsIT#testScriptCaching",
        "org.elasticsearch.compute.operator.FailureCollectorTests#testTransportExceptions",
      ].sort()
    );
    for (const e of domain.NON_BLOCKING_TESTS) {
      expect(typeof e.reason).toBe("string");
      expect(e.reason.trim()).not.toBe("");
    }
  });
});

describe("analyzeReports with a non-blocking list", () => {
  test("matches listed tests by seed-stripped name, with and without a seed suffix, and parameterised variants", async () => {
    const root = await mkTmpReports([
      suiteFile(MIXED, [
        pass(MIXED, "testExempt {seed=[AAAA:1111]}"),
        fail(MIXED, "testExempt {seed=[AAAA:2222]}", "exempt boom"),
        fail(MIXED, "testExempt", "exempt kaboom", "java.lang.RuntimeException", "error"),
        fail(MIXED, "testExempt {p0=x}", "exempt param boom"),
        fail(MIXED, "testExemptBar {seed=[AAAA:3333]}", "prefix boom"),
      ]),
      suiteFile(OTHER, [fail(OTHER, "testExempt", "other class boom")]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    expect(report.totals.exemptedFailures).toBe(3);
    expect(report.totals.realFailures).toBe(2);
    expect(row(report, MIXED, "testExempt").exemptReason).toBe(METHOD_REASON);
    expect(row(report, MIXED, "testExempt {p0=x}").exemptReason).toBe(METHOD_REASON);
    expect(row(report, MIXED, "testExemptBar").exemptReason).toBeUndefined();
    expect(row(report, OTHER, "testExempt").exemptReason).toBeUndefined();
  });

  test("a class-only entry exempts failures of every kind in every method of the class", async () => {
    const root = await mkTmpReports([
      suiteFile(LISTED_CLASS, [
        fail(LISTED_CLASS, "testA {seed=[BBBB:1]}", "assertion boom"),
        fail(LISTED_CLASS, "testB {seed=[BBBB:2]}", "error boom", "java.lang.IllegalStateException", "error"),
        fail(LISTED_CLASS, "testC {seed=[BBBB:3]}", "other boom", ""),
        fail(LISTED_CLASS, "testD {p0=y}", "param boom"),
      ]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    expect(report.totals.exemptedFailures).toBe(4);
    expect(report.totals.realFailures).toBe(0);
    for (const method of ["testA", "testB", "testC", "testD {p0=y}"]) {
      expect(row(report, LISTED_CLASS, method).exemptReason).toBe(CLASS_REASON);
    }
    expect(row(report, LISTED_CLASS, "testB").failureKinds).toEqual(["error"]);
    expect(row(report, LISTED_CLASS, "testC").failureKinds).toEqual(["other"]);
  });

  test("excludes exempted failures from realFailures and keeps iterations equal to the sum of all case kinds", async () => {
    const tempDirMessage =
      "Failed to get a temporary name too many times, check your temp directory and consider manually cleaning it: /tmp/x";
    const root = await mkTmpReports([
      suiteFile(MIXED, [
        pass(MIXED, "testExempt {seed=[AAAA:1]}"),
        fail(MIXED, "testExempt {seed=[AAAA:2]}", "exempt boom"),
        fail(MIXED, "testExempt {seed=[AAAA:3]}", "exempt boom"),
        pass(MIXED, "testReal {seed=[AAAA:4]}"),
        fail(MIXED, "testReal {seed=[AAAA:5]}", "real boom"),
      ]),
      suiteFile(OTHER, [
        fail(OTHER, "testSlow", "Test abandoned because suite timeout was reached.", "java.lang.Exception"),
        fail(OTHER, "testTemp", tempDirMessage, "java.lang.RuntimeException"),
      ]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    const { totals } = report;
    expect(totals.exemptedFailures).toBe(2);
    expect(totals.realFailures).toBe(1);
    expect(totals.successfulCases).toBe(2);
    expect(totals.suiteTimeoutMarkers).toBe(1);
    expect(totals.tempDirExhaustedMarkers).toBe(1);
    expect(totals.iterations).toBe(7);
    expect(totals.iterations).toBe(
      totals.successfulCases + totals.realFailures + totals.exemptedFailures + totals.suiteTimeoutMarkers + totals.tempDirExhaustedMarkers
    );
  });

  test("a listed test's row keeps its passes, failures, kinds and examples, and carries the reason", async () => {
    const root = await mkTmpReports([
      suiteFile(MIXED, [
        pass(MIXED, "testExempt {seed=[AAAA:1]}"),
        fail(MIXED, "testExempt {seed=[AAAA:2]}", "exempt boom"),
        fail(MIXED, "testExempt {seed=[AAAA:3]}", "exempt kaboom", "java.lang.RuntimeException", "error"),
      ]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    expect(row(report, MIXED, "testExempt")).toEqual(
      expect.objectContaining({
        passes: 1,
        failures: 2,
        failureKinds: ["assertion", "error"],
        exampleFailures: [
          { name: "testExempt {seed=[AAAA:2]}", message: "exempt boom" },
          { name: "testExempt {seed=[AAAA:3]}", message: "exempt kaboom" },
        ],
        exemptReason: METHOD_REASON,
      })
    );
  });

  test("a listed test that only passes still carries the reason, with no failures", async () => {
    const root = await mkTmpReports([
      suiteFile(MIXED, [pass(MIXED, "testExempt {seed=[AAAA:1]}"), pass(MIXED, "testExempt {seed=[AAAA:2]}")]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    expect(report.totals.exemptedFailures).toBe(0);
    expect(row(report, MIXED, "testExempt")).toEqual(
      expect.objectContaining({ passes: 2, failures: 0, exemptReason: METHOD_REASON })
    );
  });

  test("suite-timeout and temp-dir-exhausted markers of a listed test keep their existing handling", async () => {
    const tempDirMessage =
      "Failed to get a temporary name too many times, check your temp directory and consider manually cleaning it: /tmp/x";
    const root = await mkTmpReports([
      suiteFile(LISTED_CLASS, [
        pass(LISTED_CLASS, "testA {seed=[CCCC:1]}"),
        fail(LISTED_CLASS, "testA {seed=[CCCC:2]}", "Test abandoned because suite timeout was reached.", "java.lang.Exception"),
        fail(LISTED_CLASS, "testB {seed=[CCCC:3]}", tempDirMessage, "java.lang.RuntimeException"),
      ]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    expect(report.totals.exemptedFailures).toBe(0);
    expect(report.totals.realFailures).toBe(0);
    expect(report.totals.suiteTimeoutMarkers).toBe(1);
    expect(report.totals.tempDirExhaustedMarkers).toBe(1);
    expect(report.totals.iterations).toBe(3);
    expect(report.tempDirExhaustedClasses).toEqual([LISTED_CLASS]);
    expect(row(report, LISTED_CLASS, "testA").failures).toBe(0);
  });

  test("without an explicit list, NON_BLOCKING_TESTS is used", async () => {
    const statsIT = "org.elasticsearch.search.aggregations.metrics.StatsIT";
    const root = await mkTmpReports([
      suiteFile(statsIT, [
        pass(statsIT, "testScriptCaching {seed=[DDDD:1]}"),
        fail(statsIT, "testScriptCaching {seed=[DDDD:2]}", "expected:<0> but was:<1>"),
      ]),
    ]);
    const report = await analyzer.analyzeReports([root]);

    expect(report.totals.exemptedFailures).toBe(1);
    expect(report.totals.realFailures).toBe(0);
    expect(row(report, statsIT, "testScriptCaching").exemptReason).toBe(
      domain.findNonBlockingTest(statsIT, "testScriptCaching")?.reason
    );
  });
});

describe("summarizeJobReport", () => {
  test("reports exempted failures separately and leaves classes whose only failures are exempted out of failingClasses", async () => {
    const root = await mkTmpReports([
      suiteFile(MIXED, [
        fail(MIXED, "testExempt {seed=[AAAA:1]}", "exempt boom"),
        fail(MIXED, "testExempt {seed=[AAAA:2]}", "exempt boom"),
        pass(MIXED, "testReal {seed=[AAAA:3]}"),
        fail(MIXED, "testReal {seed=[AAAA:4]}", "real boom"),
      ]),
      suiteFile(LISTED_CLASS, [fail(LISTED_CLASS, "testA {seed=[BBBB:1]}", "exempt boom")]),
      suiteFile(OTHER, [
        pass(OTHER, "testOk"),
        fail(OTHER, "testSlow", "Test abandoned because suite timeout was reached.", "java.lang.Exception"),
      ]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    expect(analyze.summarizeJobReport(report)).toEqual({
      realFailures: 1,
      exemptedFailures: 3,
      suiteTimeouts: 1,
      totalCases: 7,
      failingClasses: [MIXED],
    });
  });

  test("a job with only exempted failures has no failing classes", async () => {
    const root = await mkTmpReports([
      suiteFile(LISTED_CLASS, [fail(LISTED_CLASS, "testA {seed=[BBBB:1]}", "exempt boom"), pass(LISTED_CLASS, "testB")]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    expect(analyze.summarizeJobReport(report)).toEqual({
      realFailures: 0,
      exemptedFailures: 1,
      suiteTimeouts: 0,
      totalCases: 2,
      failingClasses: [],
    });
  });
});

describe("job outcome and blocking", () => {
  test("a job whose only failures are exempted is `exempted` and never blocks", async () => {
    const { summary, derived } = await classify([await onlyExemptedJob()], 0);

    expect(summary.realFailures).toBe(0);
    expect(summary.exemptedFailures).toBe(3);
    expect(derived).toEqual({ outcome: "exempted", timedOut: false });
    expect(analyze.shouldBlock([{ outcome: derived.outcome }], PR_ALL_BLOCKING).block).toBe(false);
    expect(analyze.shouldBlock([{ outcome: derived.outcome }], NON_PR).block).toBe(false);
    expect(analyze.provenFlakinessJobs([{ outcome: derived.outcome }])).toEqual([]);
  });

  test("Gradle failing the run because of the exempted failures (rc 1) is still `exempted`, not infra_fail", async () => {
    const { derived } = await classify([await onlyExemptedJob()], 1);

    expect(derived).toEqual({ outcome: "exempted", timedOut: false });
    expect(analyze.shouldBlock([{ outcome: derived.outcome }], PR_ALL_BLOCKING).block).toBe(false);
    expect(analyze.shouldBlock([{ outcome: derived.outcome }], NON_PR).block).toBe(false);
  });

  test("a timed-out job with only exempted failures is `exempted` and still reports the timeout", async () => {
    const { derived } = await classify([await onlyExemptedJob()], 124, 3400);

    expect(derived).toEqual({ outcome: "exempted", timedOut: true });
    expect(analyze.shouldBlock([{ outcome: derived.outcome }], PR_ALL_BLOCKING).block).toBe(false);
    expect(analyze.shouldBlock([{ outcome: derived.outcome }], NON_PR).block).toBe(false);
  });

  test("an exempted failure does not hide a real one: the job is flaky_detected and blocks", async () => {
    const root = await mkTmpReports([
      suiteFile(MIXED, [
        fail(MIXED, "testExempt {seed=[AAAA:1]}", "exempt boom"),
        fail(MIXED, "testExempt {seed=[AAAA:2]}", "exempt boom"),
        pass(MIXED, "testReal {seed=[AAAA:3]}"),
        fail(MIXED, "testReal {seed=[AAAA:4]}", "real boom"),
      ]),
    ]);
    const { summary, derived } = await classify([root], 1);

    expect(summary.realFailures).toBe(1);
    expect(summary.exemptedFailures).toBe(2);
    expect(derived.outcome).toBe("flaky_detected");
    expect(analyze.shouldBlock([{ outcome: derived.outcome }], PR_ALL_BLOCKING).block).toBe(true);
    expect(analyze.shouldBlock([{ outcome: derived.outcome }], NON_PR).block).toBe(true);
  });

  test("`exempted` outranks timeout, infra and hang classification, and the timeout flag is computed as before", () => {
    const base = { durationSec: 30, realFailures: 0, exemptedFailures: 2, totalCases: 5, timeoutThresholdSec: THRESHOLD };
    expect(outcome.deriveOutcome({ ...base, rc: 0 })).toEqual({ outcome: "exempted", timedOut: false });
    expect(outcome.deriveOutcome({ ...base, rc: 137 })).toEqual({ outcome: "exempted", timedOut: false });
    expect(outcome.deriveOutcome({ ...base, rc: 137, durationSec: 4000 })).toEqual({ outcome: "exempted", timedOut: true });
    expect(outcome.deriveOutcome({ ...base, rc: 124, oomDetected: true })).toEqual({ outcome: "exempted", timedOut: true });
    expect(outcome.deriveOutcome({ ...base, rc: 1, oomDetected: true })).toEqual({ outcome: "exempted", timedOut: false });
  });

  test("real failures still outrank exempted ones in deriveOutcome", () => {
    expect(
      outcome.deriveOutcome({ rc: 124, durationSec: 3400, realFailures: 1, exemptedFailures: 5, totalCases: 10, timeoutThresholdSec: THRESHOLD })
    ).toEqual({ outcome: "flaky_detected", timedOut: true });
  });
});

describe("annotation", () => {
  test("a report whose only failures are exempted lists them as non-blocking and is a warning", async () => {
    const report = await analyzer.analyzeReports([await onlyExemptedJob()], undefined, LIST);
    const md = render.renderMarkdown(report);
    const lines = md.split("\n");

    expect(lines).toContain("- Real failures: 0");
    expect(lines).toContain(EXEMPTED_LINE(3));
    expect(lines).toContain("_No real failures recorded._");
    expect(md).not.toContain("### Failures by test");
    expect(md).not.toContain(render.CONTACT_NOTE);

    const rows = tableRows(section(md, NON_BLOCKING_HEADING));
    expect(section(md, NON_BLOCKING_HEADING)).toContain(NON_BLOCKING_HEADER);
    expect(rows).toContainEqual([MIXED, "testExempt", "1", "2", METHOD_REASON]);
    expect(rows).toContainEqual([LISTED_CLASS, "testA", "0", "1", CLASS_REASON]);
    expect(rows).toHaveLength(2);

    expect(render.severity(report)).toBe("warning");
  });

  test("a report with real and exempted failures keeps them apart and is an error", async () => {
    const root = await mkTmpReports([
      suiteFile(MIXED, [
        fail(MIXED, "testExempt {seed=[AAAA:1]}", "exempt boom"),
        fail(MIXED, "testExempt {seed=[AAAA:2]}", "exempt boom"),
        fail(MIXED, "testExempt {seed=[AAAA:3]}", "exempt boom"),
        pass(MIXED, "testReal {seed=[AAAA:4]}"),
        fail(MIXED, "testReal {seed=[AAAA:5]}", "real boom"),
      ]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);
    const md = render.renderMarkdown(report);
    const lines = md.split("\n");

    expect(lines).toContain("- Real failures: 1");
    expect(lines).toContain(EXEMPTED_LINE(3));
    expect(md).toContain(render.CONTACT_NOTE);
    expect(md).not.toContain("_No real failures recorded._");

    const realRows = tableRows(section(md, "### Failures by test"));
    expect(realRows.map((r) => r.slice(0, 2))).toEqual([[MIXED, "testReal"]]);

    const exemptRows = tableRows(section(md, NON_BLOCKING_HEADING));
    expect(exemptRows).toEqual([[MIXED, "testExempt", "0", "3", METHOD_REASON]]);

    // The exempted test has more failures, so only an explicit ordering puts the real example first.
    expect(md.indexOf("real boom")).toBeGreaterThanOrEqual(0);
    expect(md.indexOf("exempt boom")).toBeGreaterThan(md.indexOf("real boom"));

    expect(render.severity(report)).toBe("error");
  });

  test("non-blocking rows are bounded and list the most failures first", async () => {
    const cases: string[] = [];
    for (let i = 0; i < 150; i++) {
      for (let j = 0; j <= i % 5; j++) {
        cases.push(fail(LISTED_CLASS, `testFail${i} {seed=[EEEE:${i}${j}]}`, `exempt boom ${i}`));
      }
    }
    const root = await mkTmpReports([suiteFile(LISTED_CLASS, cases)]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);
    const rows = tableRows(section(render.renderMarkdown(report), NON_BLOCKING_HEADING));

    expect(rows.length).toBeGreaterThan(0);
    expect(rows.length).toBeLessThanOrEqual(100);
    const fails = rows.map((r) => Number(r[3]));
    expect(fails[0]).toBe(5);
    expect(fails).toEqual([...fails].sort((a, b) => b - a));
  });

  test("example messages show real failures before exempted ones, within the existing cap", async () => {
    const realCases = Array.from({ length: 30 }, (_, i) => fail(OTHER, `testReal${i}`, `real boom ${i}`));
    const root = await mkTmpReports([
      suiteFile(MIXED, [
        fail(MIXED, "testExempt {seed=[AAAA:1]}", "exempt boom"),
        fail(MIXED, "testExempt {seed=[AAAA:2]}", "exempt boom"),
      ]),
      suiteFile(OTHER, realCases),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);
    const md = render.renderMarkdown(report);

    const examples = section(md, "### Example failure messages").filter((l) => l.startsWith("- `"));
    expect(examples.length).toBeLessThanOrEqual(25);
    expect(examples.length).toBeGreaterThan(0);
    expect(md).not.toContain("exempt boom");
  });

  test("a report without exempted failures has no exempted line and no non-blocking section", async () => {
    const root = await mkTmpReports([
      suiteFile(OTHER, [pass(OTHER, "testReal {seed=[AAAA:1]}"), fail(OTHER, "testReal {seed=[AAAA:2]}", "real boom")]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);
    const md = render.renderMarkdown(report);

    expect(md).not.toContain("Exempted failures");
    expect(md).not.toContain(NON_BLOCKING_HEADING);
    expect(md).toContain(render.CONTACT_NOTE);
    expect(render.severity(report)).toBe("error");

    const clean = await analyzer.analyzeReports(
      [await mkTmpReports([suiteFile(OTHER, [pass(OTHER, "testOk")])])],
      undefined,
      LIST
    );
    const cleanMd = render.renderMarkdown(clean);
    expect(cleanMd).not.toContain("Exempted failures");
    expect(cleanMd).not.toContain(NON_BLOCKING_HEADING);
    expect(render.severity(clean)).toBe("success");
  });

  test("a listed test that only passed does not appear in the non-blocking section", async () => {
    const root = await mkTmpReports([
      suiteFile(MIXED, [pass(MIXED, "testExempt {seed=[AAAA:1]}"), pass(MIXED, "testExempt {seed=[AAAA:2]}")]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);
    const md = render.renderMarkdown(report);

    expect(md).not.toContain("Exempted failures");
    expect(md).not.toContain(NON_BLOCKING_HEADING);
    expect(render.severity(report)).toBe("success");
  });
});

// A job in which two listed tests fail and nothing else does: MixedTests.testExempt passes once and fails
// twice, ListedClassTests.testA fails once.
async function onlyExemptedJob(): Promise<string> {
  return mkTmpReports([
    suiteFile(MIXED, [
      pass(MIXED, "testExempt {seed=[AAAA:1]}"),
      fail(MIXED, "testExempt {seed=[AAAA:2]}", "exempt boom"),
      fail(MIXED, "testExempt {seed=[AAAA:3]}", "exempt boom"),
      pass(MIXED, "testUnlisted {seed=[AAAA:4]}"),
    ]),
    suiteFile(LISTED_CLASS, [fail(LISTED_CLASS, "testA {seed=[BBBB:1]}", "exempt boom")]),
  ]);
}

async function classify(roots: string[], rc: number, durationSec = 60) {
  const report = await analyzer.analyzeReports(roots, undefined, LIST);
  const summary = analyze.summarizeJobReport(report);
  const derived = outcome.deriveOutcome({
    rc,
    durationSec,
    realFailures: summary.realFailures,
    exemptedFailures: summary.exemptedFailures,
    totalCases: summary.totalCases,
    timeoutThresholdSec: THRESHOLD,
  });
  return { report, summary, derived };
}

function row(report: analyzer.FlakinessReport, className: string, method: string): analyzer.TestSummary {
  const found = report.perTest.find((t) => t.className === className && t.method === method);
  expect(found, `row ${className} ${method}`).toBeDefined();
  return found!;
}

// The lines under a `###` heading, up to the next heading.
function section(md: string, heading: string): string[] {
  const lines = md.split("\n");
  const start = lines.indexOf(heading);
  if (start === -1) return [];
  const rest = lines.slice(start + 1);
  const end = rest.findIndex((l) => l.startsWith("#"));
  return end === -1 ? rest : rest.slice(0, end);
}

// Data rows of the markdown table in `lines`, as trimmed cells; the header and separator rows are skipped.
function tableRows(lines: string[]): string[][] {
  return lines
    .filter((l) => l.startsWith("|"))
    .slice(2)
    .map((l) => l.split("|").slice(1, -1).map((c) => c.trim()));
}

function pass(className: string, name: string): string {
  return `  <testcase classname="${className}" name="${name}"/>`;
}

function fail(className: string, name: string, message: string, type = "java.lang.AssertionError", tag = "failure"): string {
  const typeAttr = type === "" ? "" : ` type="${type}"`;
  return `  <testcase classname="${className}" name="${name}">
    <${tag}${typeAttr} message="${message}"/>
  </testcase>`;
}

function suiteFile(className: string, cases: string[]): { path: string; body: string } {
  return {
    path: `server/build/test-results/test/TEST-${className}.xml`,
    body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="${className}" tests="${cases.length}">
${cases.join("\n")}
</testsuite>`,
  };
}

async function mkTmpReports(files: { path: string; body: string }[]): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "non-blocking-"));
  for (const f of files) {
    const full = join(root, f.path);
    await mkdir(dirname(full), { recursive: true });
    await writeFile(full, f.body, "utf8");
  }
  return root;
}
