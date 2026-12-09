import { describe, expect, test } from "vitest";
import { mkdtemp, mkdir, writeFile } from "fs/promises";
import { tmpdir } from "os";
import { join, dirname } from "path";

// Namespace imports, so that a missing export fails the test using it rather than the whole file.
import type { NonBlockingTest } from "./domain.ts";
import * as analyzer from "./analyzer/junit-reports-analyzer.ts";
import * as render from "./analyzer/render.ts";
import * as analyze from "./entrypoints/analyze.ts";

// Acceptance tests for the iteration-dependent note: JUnit XML on disk, through the analyzer's per-row
// `iterationDependent` flag, to the note under the "Failures by test" and "Non-blocking failures" tables.

const LEAK = "org.example.StateLeakTests";
const LEAK_IT = "org.example.StateLeakIT";
const FLAKY = "org.example.FlakyTests";
const LISTED = "org.example.ListedLeakTests";
const YAML_IT = "org.elasticsearch.test.rest.ClientYamlTestSuiteIT";
const REST_IT = "org.example.IndexCreationRestIT";

const LISTED_REASON = "Creates an index in every iteration and never deletes it.";
const LIST: NonBlockingTest[] = [{ className: LISTED, reason: LISTED_REASON }];

const NOTE_INTRO = "> These tests passed their first iteration and failed every repeat after it:";
const NOTE_OUTRO =
  "> That usually means a test leaves something behind, such as an index or a static field, and is broken rather than flaky. Running it with `-Dtests.iters=2` should reproduce the failure.";

const REAL_HEADING = "### Failures by test";
const REAL_HEADER = "| Class | Method | Pass | Fail | Kinds |";
const NON_BLOCKING_HEADING = "### Non-blocking failures";
const NON_BLOCKING_HEADER = "| Class | Method | Pass | Fail | Reason |";
const SEPARATOR = "| --- | --- | ---: | ---: | --- |";
const EXAMPLES_HEADING = "### Example failure messages";

const SUITE_TIMEOUT = "Test abandoned because suite timeout was reached.";
const TEMP_DIR_EXHAUSTED =
  "Failed to get a temporary name too many times, check your temp directory and consider manually cleaning it: /tmp/x";

describe("analyzeReports: iteration-dependent rows", () => {
  test("flags a test that passes its first iteration and fails every repeat in one report file", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testLeaks {seed=[A1B2C3D4:1]}"),
        fail(LEAK, "testLeaks {seed=[A1B2C3D4:2]}"),
        fail(LEAK, "testLeaks {seed=[A1B2C3D4:3]}"),
      ]),
    ]);

    expect(row(report, LEAK, "testLeaks").iterationDependent).toBe(true);
  });

  test("flags a test split across several runs that passes the first iteration of every run and fails the rest", async () => {
    const report = await analyzeFiles([
      splitRun(1, LEAK_IT, [
        pass(LEAK_IT, "testLeaks"),
        fail(LEAK_IT, "testLeaks", "boom", { seed: "A1B2C3D4:11" }),
        fail(LEAK_IT, "testLeaks", "boom", { seed: "A1B2C3D4:12" }),
      ]),
      splitRun(2, LEAK_IT, [
        pass(LEAK_IT, "testLeaks"),
        fail(LEAK_IT, "testLeaks", "boom", { seed: "A1B2C3D4:21" }),
        fail(LEAK_IT, "testLeaks", "boom", { seed: "A1B2C3D4:22" }),
      ]),
      splitRun(3, LEAK_IT, [pass(LEAK_IT, "testLeaks"), fail(LEAK_IT, "testLeaks", "boom", { seed: "A1B2C3D4:31" })]),
    ]);

    expect(row(report, LEAK_IT, "testLeaks").iterationDependent).toBe(true);
  });

  test("two split runs with one failure each add up to the two failures the rule needs", async () => {
    const report = await analyzeFiles([
      splitRun(1, LEAK_IT, [pass(LEAK_IT, "testLeaks"), fail(LEAK_IT, "testLeaks")]),
      splitRun(2, LEAK_IT, [pass(LEAK_IT, "testLeaks"), fail(LEAK_IT, "testLeaks")]),
    ]);

    expect(row(report, LEAK_IT, "testLeaks").iterationDependent).toBe(true);
  });

  test("a split-run file with a single passing case, or with no counted case for the row, keeps the pattern", async () => {
    const report = await analyzeFiles([
      splitRun(1, LEAK_IT, [pass(LEAK_IT, "testLeaks"), fail(LEAK_IT, "testLeaks"), fail(LEAK_IT, "testLeaks")]),
      splitRun(2, LEAK_IT, [pass(LEAK_IT, "testLeaks")]),
      splitRun(3, LEAK_IT, [skip(LEAK_IT, "testLeaks"), pass(LEAK_IT, "testOther")]),
      splitRun(4, LEAK_IT, [marker(LEAK_IT, "testLeaks", SUITE_TIMEOUT), pass(LEAK_IT, "testOther")]),
    ]);

    expect(row(report, LEAK_IT, "testLeaks").iterationDependent).toBe(true);
    expect(row(report, LEAK_IT, "testOther").iterationDependent).toBe(false);
  });

  test("the rule covers every root one call reads", async () => {
    const both = await analyzer.analyzeReports(
      [
        await mkTmpReports([javaReport(LEAK, [pass(LEAK, "testLeaks"), fail(LEAK, "testLeaks")])]),
        await mkTmpReports([javaReport(LEAK, [pass(LEAK, "testLeaks"), fail(LEAK, "testLeaks")])]),
      ],
      undefined,
      LIST
    );
    expect(row(both, LEAK, "testLeaks").iterationDependent).toBe(true);

    const broken = await analyzer.analyzeReports(
      [
        await mkTmpReports([javaReport(LEAK, [pass(LEAK, "testLeaks"), fail(LEAK, "testLeaks"), fail(LEAK, "testLeaks")])]),
        await mkTmpReports([javaReport(LEAK, [fail(LEAK, "testLeaks"), fail(LEAK, "testLeaks")])]),
      ],
      undefined,
      LIST
    );
    expect(row(broken, LEAK, "testLeaks").iterationDependent).toBe(false);
  });

  test("interleaved cases of several rows in one file are tracked per row", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testA {seed=[A1B2C3D4:1]}"),
        pass(LEAK, "testB {seed=[A1B2C3D4:2]}"),
        fail(LEAK, "testA {seed=[A1B2C3D4:3]}"),
        fail(LEAK, "testB {seed=[A1B2C3D4:4]}"),
        fail(LEAK, "testA {seed=[A1B2C3D4:5]}"),
        pass(LEAK, "testB {seed=[A1B2C3D4:6]}"),
      ]),
    ]);

    expect(row(report, LEAK, "testA").iterationDependent).toBe(true);
    expect(row(report, LEAK, "testB").iterationDependent).toBe(false);
  });
});

describe("analyzeReports: rows that are not iteration-dependent", () => {
  test("not flagged when the first counted case of a file fails", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [fail(LEAK, "testLeaks"), fail(LEAK, "testLeaks"), fail(LEAK, "testLeaks")]),
    ]);

    expect(row(report, LEAK, "testLeaks").iterationDependent).toBe(false);
  });

  test("not flagged with only one failure in total, in one file or across split runs", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [pass(LEAK, "testOnce"), fail(LEAK, "testOnce")]),
      splitRun(1, LEAK_IT, [pass(LEAK_IT, "testOnce"), fail(LEAK_IT, "testOnce")]),
      splitRun(2, LEAK_IT, [pass(LEAK_IT, "testOnce")]),
    ]);

    expect(row(report, LEAK, "testOnce").iterationDependent).toBe(false);
    expect(row(report, LEAK_IT, "testOnce").iterationDependent).toBe(false);
  });

  test("not flagged when a pass follows a failure", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testAlternates"),
        fail(LEAK, "testAlternates"),
        pass(LEAK, "testAlternates"),
        fail(LEAK, "testAlternates"),
        pass(LEAK, "testRecovers"),
        fail(LEAK, "testRecovers"),
        fail(LEAK, "testRecovers"),
        pass(LEAK, "testRecovers"),
      ]),
    ]);

    expect(row(report, LEAK, "testAlternates").iterationDependent).toBe(false);
    expect(row(report, LEAK, "testRecovers").iterationDependent).toBe(false);
  });

  test("not flagged when one split-run file breaks the pattern even though another keeps it", async () => {
    const report = await analyzeFiles([
      splitRun(1, LEAK_IT, [
        pass(LEAK_IT, "testFailsFirst"),
        fail(LEAK_IT, "testFailsFirst"),
        fail(LEAK_IT, "testFailsFirst"),
        pass(LEAK_IT, "testPassesLast"),
        fail(LEAK_IT, "testPassesLast"),
        fail(LEAK_IT, "testPassesLast"),
      ]),
      splitRun(2, LEAK_IT, [
        fail(LEAK_IT, "testFailsFirst"),
        fail(LEAK_IT, "testFailsFirst"),
        pass(LEAK_IT, "testPassesLast"),
        fail(LEAK_IT, "testPassesLast"),
        pass(LEAK_IT, "testPassesLast"),
      ]),
    ]);

    expect(row(report, LEAK_IT, "testFailsFirst").iterationDependent).toBe(false);
    expect(row(report, LEAK_IT, "testPassesLast").iterationDependent).toBe(false);
  });

  test("REST and YAML layouts, one case per method per file, are never flagged", async () => {
    const createIndex = "test {yaml=indices.create/10_basic/Create index}";
    const match = "test {yaml=search/20_query/Match query}";
    const report = await analyzeFiles([
      yamlRun(1, [pass(YAML_IT, createIndex), fail(YAML_IT, match)]),
      yamlRun(2, [fail(YAML_IT, createIndex), fail(YAML_IT, match)]),
      yamlRun(3, [fail(YAML_IT, createIndex), fail(YAML_IT, match)]),
      javaRestRun(1, [pass(REST_IT, "testCreateIndex")]),
      javaRestRun(2, [fail(REST_IT, "testCreateIndex")]),
      javaRestRun(3, [fail(REST_IT, "testCreateIndex")]),
    ]);

    expect(row(report, YAML_IT, createIndex)).toEqual(expect.objectContaining({ passes: 1, failures: 2 }));
    expect(row(report, YAML_IT, createIndex).iterationDependent).toBe(false);
    expect(row(report, YAML_IT, match).iterationDependent).toBe(false);
    expect(row(report, REST_IT, "testCreateIndex")).toEqual(expect.objectContaining({ passes: 1, failures: 2 }));
    expect(row(report, REST_IT, "testCreateIndex").iterationDependent).toBe(false);
  });

  test("rows with no failures are false, and every row carries a boolean", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testPasses"),
        pass(LEAK, "testPasses"),
        pass(LEAK, "testPasses"),
        skip(LEAK, "testSkipped"),
        skip(LEAK, "testSkipped"),
        pass(LEAK, "testTimesOut"),
        marker(LEAK, "testTimesOut", SUITE_TIMEOUT),
        pass(LEAK, "testLeaks"),
        fail(LEAK, "testLeaks"),
        fail(LEAK, "testLeaks"),
      ]),
    ]);

    expect(row(report, LEAK, "testPasses").iterationDependent).toBe(false);
    expect(row(report, LEAK, "testSkipped").iterationDependent).toBe(false);
    expect(row(report, LEAK, "testTimesOut").iterationDependent).toBe(false);
    expect(report.perTest).toHaveLength(4);
    for (const t of report.perTest) {
      expect(typeof t.iterationDependent, `${t.className}.${t.method}`).toBe("boolean");
    }
  });
});

describe("analyzeReports: counted cases", () => {
  test("skipped cases are ignored, and do not count as failures", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        skip(LEAK, "testLeaks"),
        pass(LEAK, "testLeaks"),
        skip(LEAK, "testLeaks"),
        fail(LEAK, "testLeaks"),
        skip(LEAK, "testLeaks"),
        fail(LEAK, "testLeaks"),
        pass(LEAK, "testOnce"),
        fail(LEAK, "testOnce"),
        skip(LEAK, "testOnce"),
        skip(LEAK, "testOnce"),
      ]),
    ]);

    expect(row(report, LEAK, "testLeaks").iterationDependent).toBe(true);
    expect(row(report, LEAK, "testOnce").iterationDependent).toBe(false);
  });

  test("suite-timeout and temp-dir-exhausted markers are ignored, and do not count as failures", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        marker(LEAK, "testLeaks {seed=[A1B2C3D4:1]}", SUITE_TIMEOUT),
        pass(LEAK, "testLeaks {seed=[A1B2C3D4:2]}"),
        fail(LEAK, "testLeaks {seed=[A1B2C3D4:3]}"),
        marker(LEAK, "testLeaks {seed=[A1B2C3D4:4]}", TEMP_DIR_EXHAUSTED, "java.lang.RuntimeException"),
        fail(LEAK, "testLeaks {seed=[A1B2C3D4:5]}"),
        pass(LEAK, "testOnce {seed=[A1B2C3D4:6]}"),
        fail(LEAK, "testOnce {seed=[A1B2C3D4:7]}"),
        marker(LEAK, "testOnce {seed=[A1B2C3D4:8]}", SUITE_TIMEOUT),
        marker(LEAK, "testOnce {seed=[A1B2C3D4:9]}", TEMP_DIR_EXHAUSTED, "java.lang.RuntimeException"),
      ]),
    ]);

    expect(row(report, LEAK, "testLeaks").iterationDependent).toBe(true);
    expect(row(report, LEAK, "testOnce").iterationDependent).toBe(false);
  });

  test("real and exempted failures both count, whatever their kind", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testKinds"),
        fail(LEAK, "testKinds", "assertion boom"),
        fail(LEAK, "testKinds", "error boom", { type: "java.lang.RuntimeException", tag: "error" }),
        fail(LEAK, "testKinds", "other boom", { type: "" }),
      ]),
      javaReport(LISTED, [pass(LISTED, "testLeak"), fail(LISTED, "testLeak"), fail(LISTED, "testLeak")]),
    ]);

    expect(row(report, LEAK, "testKinds")).toEqual(
      expect.objectContaining({ failureKinds: ["assertion", "error", "other"], iterationDependent: true })
    );
    expect(row(report, LISTED, "testLeak")).toEqual(
      expect.objectContaining({ exemptReason: LISTED_REASON, iterationDependent: true })
    );
  });

  test("RandomizedRunner names with a seed and JUnit Platform names without one both work", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testSeeded {seed=[A1B2C3D4:1]}"),
        fail(LEAK, "testSeeded {seed=[A1B2C3D4:2]}"),
        fail(LEAK, "testSeeded {seed=[A1B2C3D4:3]}"),
      ]),
      javaReport(
        LEAK_IT,
        [
          pass(LEAK_IT, "testPlain"),
          fail(LEAK_IT, "testPlain", "boom", { seed: "A1B2C3D4:4" }),
          fail(LEAK_IT, "testPlain", "boom", { seed: "A1B2C3D4:5" }),
        ],
        "internalClusterTest"
      ),
    ]);

    expect(row(report, LEAK, "testSeeded").iterationDependent).toBe(true);
    expect(row(report, LEAK_IT, "testPlain").iterationDependent).toBe(true);
  });

  test("parameterised variants are separate rows", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testParam {p0=a}"),
        fail(LEAK, "testParam {p0=b}"),
        fail(LEAK, "testParam {p0=a}"),
        pass(LEAK, "testParam {p0=b}"),
        fail(LEAK, "testParam {p0=a}"),
        fail(LEAK, "testParam {p0=b}"),
      ]),
    ]);

    expect(row(report, LEAK, "testParam {p0=a}").iterationDependent).toBe(true);
    expect(row(report, LEAK, "testParam {p0=b}").iterationDependent).toBe(false);
  });
});

describe("nothing else changes", () => {
  test("an iteration-dependent real failure keeps its totals, batches, row counts, payload and severity", async () => {
    const root = await mkTmpReports([
      splitRun(1, LEAK_IT, [
        pass(LEAK_IT, "testLeaks"),
        fail(LEAK_IT, "testLeaks", "index [leak] already exists", { seed: "A1B2C3D4:11" }),
        fail(LEAK_IT, "testLeaks", "index [leak] already exists", { seed: "A1B2C3D4:12" }),
        pass(LEAK_IT, "testOk"),
        pass(LEAK_IT, "testOk"),
        pass(LEAK_IT, "testOk"),
      ]),
      splitRun(2, LEAK_IT, [
        pass(LEAK_IT, "testLeaks"),
        fail(LEAK_IT, "testLeaks", "index [leak] already exists", { seed: "A1B2C3D4:21" }),
        pass(LEAK_IT, "testOk"),
        pass(LEAK_IT, "testOk"),
      ]),
    ]);
    const report = await analyzer.analyzeReports([root], undefined, LIST);

    expect(report.totals).toEqual({
      iterations: 10,
      realFailures: 3,
      exemptedFailures: 0,
      suiteTimeoutMarkers: 0,
      tempDirExhaustedMarkers: 0,
      successfulCases: 7,
    });
    expect(relativeBatches(report, root)).toEqual([
      {
        reportPath: "flakiness-iters/iter-1/server/build/test-results/internalClusterTest/TEST-org.example.StateLeakIT.xml",
        totalCases: 6,
        failed: 2,
        suiteTimeoutMarkers: 0,
        tempDirExhaustedMarkers: 0,
      },
      {
        reportPath: "flakiness-iters/iter-2/server/build/test-results/internalClusterTest/TEST-org.example.StateLeakIT.xml",
        totalCases: 4,
        failed: 1,
        suiteTimeoutMarkers: 0,
        tempDirExhaustedMarkers: 0,
      },
    ]);
    const leaks = row(report, LEAK_IT, "testLeaks");
    expect(leaks).toEqual(
      expect.objectContaining({ passes: 2, failures: 3, failureKinds: ["assertion", "assertion", "assertion"] })
    );
    expect(leaks.exemptReason).toBeUndefined();
    expect([...leaks.exampleFailures].sort((a, b) => a.name.localeCompare(b.name))).toEqual([
      { name: "testLeaks {seed=[A1B2C3D4:11]}", message: "index [leak] already exists" },
      { name: "testLeaks {seed=[A1B2C3D4:12]}", message: "index [leak] already exists" },
      { name: "testLeaks {seed=[A1B2C3D4:21]}", message: "index [leak] already exists" },
    ]);

    const summary = analyze.summarizeJobReport(report);
    expect(summary).toEqual({ realFailures: 3, exemptedFailures: 0, suiteTimeouts: 0, totalCases: 10, failingClasses: [LEAK_IT] });
    expect(analyze.payloadFromSummary(status(1), summary)).toEqual({
      jobId: "job-1",
      stepKey: "flakiness-internalClusterTest-1",
      kind: "internalClusterTest",
      rc: 1,
      durationSec: 120,
      realFailures: 3,
      exemptedFailures: 0,
      suiteTimeouts: 0,
      totalCases: 10,
      outcome: "flaky_detected",
      timedOut: false,
      failingClasses: [LEAK_IT],
    });
    expect(render.severity(report)).toBe("error");

    const md = render.renderMarkdown(report);
    expect(tableRows(section(md, REAL_HEADING))).toEqual([[LEAK_IT, "testLeaks", "2", "3", "assertion x3"]]);
    expect(md).not.toContain(NON_BLOCKING_HEADING);
  });

  test("an iteration-dependent exempted failure keeps the exempted outcome, the warning severity and its table", async () => {
    const report = await analyzeFiles([
      javaReport(LISTED, [pass(LISTED, "testLeak"), fail(LISTED, "testLeak"), fail(LISTED, "testLeak")]),
    ]);

    expect(report.totals).toEqual({
      iterations: 3,
      realFailures: 0,
      exemptedFailures: 2,
      suiteTimeoutMarkers: 0,
      tempDirExhaustedMarkers: 0,
      successfulCases: 1,
    });
    const summary = analyze.summarizeJobReport(report);
    expect(summary).toEqual({ realFailures: 0, exemptedFailures: 2, suiteTimeouts: 0, totalCases: 3, failingClasses: [] });
    expect(analyze.payloadFromSummary(status(1), summary)).toEqual({
      jobId: "job-1",
      stepKey: "flakiness-internalClusterTest-1",
      kind: "internalClusterTest",
      rc: 1,
      durationSec: 120,
      realFailures: 0,
      exemptedFailures: 2,
      suiteTimeouts: 0,
      totalCases: 3,
      outcome: "exempted",
      timedOut: false,
      failingClasses: [],
    });
    expect(render.severity(report)).toBe("warning");

    const md = render.renderMarkdown(report);
    expect(md).not.toContain(REAL_HEADING);
    expect(md.split("\n")).toContain("_No real failures recorded._");
    expect(md).not.toContain(render.CONTACT_NOTE);
    expect(tableRows(section(md, NON_BLOCKING_HEADING))).toEqual([[LISTED, "testLeak", "1", "2", LISTED_REASON]]);
  });
});

describe("annotation note", () => {
  test("follows the Failures by test table and names only its iteration-dependent rows, in table order", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testSmall"),
        fail(LEAK, "testSmall"),
        fail(LEAK, "testSmall"),
        fail(LEAK, "testFlaky"),
        pass(LEAK, "testFlaky"),
        fail(LEAK, "testFlaky"),
        fail(LEAK, "testFlaky"),
        pass(LEAK, "testBig"),
        fail(LEAK, "testBig"),
        fail(LEAK, "testBig"),
        fail(LEAK, "testBig"),
        fail(LEAK, "testBig"),
      ]),
    ]);
    const md = render.renderMarkdown(report);

    expect(linesBetween(md, REAL_HEADING, EXAMPLES_HEADING)).toEqual([
      "### Failures by test",
      "| Class | Method | Pass | Fail | Kinds |",
      "| --- | --- | ---: | ---: | --- |",
      "| org.example.StateLeakTests | testBig | 1 | 4 | assertion x4 |",
      "| org.example.StateLeakTests | testFlaky | 1 | 3 | assertion x3 |",
      "| org.example.StateLeakTests | testSmall | 1 | 2 | assertion x2 |",
      "",
      "> These tests passed their first iteration and failed every repeat after it:",
      "> - `org.example.StateLeakTests.testBig`",
      "> - `org.example.StateLeakTests.testSmall`",
      ">",
      "> That usually means a test leaves something behind, such as an index or a static field, and is broken rather than flaky. Running it with `-Dtests.iters=2` should reproduce the failure.",
      "",
      "### Example failure messages",
    ]);
    expect(withoutNote(md, [`${LEAK}.testBig`, `${LEAK}.testSmall`])).toBe(render.renderMarkdown(withFlag(report, false)));
    expect(render.severity(report)).toBe("error");
  });

  test("follows the Non-blocking failures table and names only its iteration-dependent rows, in table order", async () => {
    const report = await analyzeFiles([
      javaReport(FLAKY, [fail(FLAKY, "testFlaky"), pass(FLAKY, "testFlaky")]),
      javaReport(LISTED, [
        pass(LISTED, "testAlso"),
        fail(LISTED, "testAlso"),
        fail(LISTED, "testAlso"),
        fail(LISTED, "testOther"),
        fail(LISTED, "testOther"),
        fail(LISTED, "testOther"),
        fail(LISTED, "testOther"),
        pass(LISTED, "testLeak"),
        fail(LISTED, "testLeak"),
        fail(LISTED, "testLeak"),
        fail(LISTED, "testLeak"),
      ]),
    ]);
    const md = render.renderMarkdown(report);

    expect(linesBetween(md, REAL_HEADING, EXAMPLES_HEADING)).toEqual([
      "### Failures by test",
      REAL_HEADER,
      SEPARATOR,
      "| org.example.FlakyTests | testFlaky | 1 | 1 | assertion |",
      "",
      "### Non-blocking failures",
      NON_BLOCKING_HEADER,
      SEPARATOR,
      "| org.example.ListedLeakTests | testOther | 0 | 4 | Creates an index in every iteration and never deletes it. |",
      "| org.example.ListedLeakTests | testLeak | 1 | 3 | Creates an index in every iteration and never deletes it. |",
      "| org.example.ListedLeakTests | testAlso | 1 | 2 | Creates an index in every iteration and never deletes it. |",
      "",
      NOTE_INTRO,
      "> - `org.example.ListedLeakTests.testLeak`",
      "> - `org.example.ListedLeakTests.testAlso`",
      ">",
      NOTE_OUTRO,
      "",
      "### Example failure messages",
    ]);
    expect(withoutNote(md, [`${LISTED}.testLeak`, `${LISTED}.testAlso`])).toBe(render.renderMarkdown(withFlag(report, false)));
    expect(render.severity(report)).toBe("error");
  });

  test("each table gets its own note, naming parameterised rows with their parameters", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [
        pass(LEAK, "testLeaks {seed=[A1B2C3D4:1]}"),
        fail(LEAK, "testLeaks {seed=[A1B2C3D4:2]}"),
        fail(LEAK, "testLeaks {seed=[A1B2C3D4:3]}"),
      ]),
      javaReport(LISTED, [
        pass(LISTED, "testParam {p0=a}"),
        fail(LISTED, "testParam {p0=a}"),
        fail(LISTED, "testParam {p0=a}"),
        fail(LISTED, "testParam {p0=a}"),
      ]),
    ]);
    const md = render.renderMarkdown(report);

    expect(linesBetween(md, REAL_HEADING, EXAMPLES_HEADING)).toEqual([
      "### Failures by test",
      REAL_HEADER,
      SEPARATOR,
      "| org.example.StateLeakTests | testLeaks | 1 | 2 | assertion x2 |",
      "",
      NOTE_INTRO,
      "> - `org.example.StateLeakTests.testLeaks`",
      ">",
      NOTE_OUTRO,
      "",
      "### Non-blocking failures",
      NON_BLOCKING_HEADER,
      SEPARATOR,
      "| org.example.ListedLeakTests | testParam {p0=a} | 1 | 3 | Creates an index in every iteration and never deletes it. |",
      "",
      NOTE_INTRO,
      "> - `org.example.ListedLeakTests.testParam {p0=a}`",
      ">",
      NOTE_OUTRO,
      "",
      "### Example failure messages",
    ]);
    expect(withoutNote(withoutNote(md, [`${LEAK}.testLeaks`]), [`${LISTED}.testParam {p0=a}`])).toBe(
      render.renderMarkdown(withFlag(report, false))
    );
  });

  test("follows the _Showing N of M_ line of a truncated Failures by test table and names only shown rows", async () => {
    const cases = [pass(LEAK, "testShown"), fail(LEAK, "testShown"), fail(LEAK, "testShown"), fail(LEAK, "testShown")];
    for (let i = 0; i < 100; i++) {
      cases.push(fail(LEAK, `testBroken${i}`), fail(LEAK, `testBroken${i}`));
    }
    cases.push(pass(LEAK, "testHidden"), fail(LEAK, "testHidden"), fail(LEAK, "testHidden"));
    const report = await analyzeFiles([javaReport(LEAK, cases)]);
    const md = render.renderMarkdown(report);
    const lines = md.split("\n");

    const showing = lines.indexOf(
      "_Showing 100 of 102 failing tests; full data in the flakiness-outcomes.json artifact and job logs._"
    );
    expect(showing).toBeGreaterThan(lines.indexOf(REAL_HEADING));
    expect(lines.slice(showing + 1, showing + 8)).toEqual([
      "",
      NOTE_INTRO,
      "> - `org.example.StateLeakTests.testShown`",
      ">",
      NOTE_OUTRO,
      "",
      "### Example failure messages",
    ]);
    expect(row(report, LEAK, "testHidden").iterationDependent).toBe(true);
    expect(md).not.toContain("`org.example.StateLeakTests.testHidden`");
    expect(md.split(NOTE_INTRO)).toHaveLength(2);
  });

  test("follows the _Showing N of M_ line of a truncated Non-blocking failures table and names only shown rows", async () => {
    const cases = [pass(LISTED, "testShown"), fail(LISTED, "testShown"), fail(LISTED, "testShown"), fail(LISTED, "testShown")];
    for (let i = 0; i < 100; i++) {
      cases.push(fail(LISTED, `testBroken${i}`), fail(LISTED, `testBroken${i}`));
    }
    cases.push(pass(LISTED, "testHidden"), fail(LISTED, "testHidden"), fail(LISTED, "testHidden"));
    const report = await analyzeFiles([javaReport(LISTED, cases)]);
    const md = render.renderMarkdown(report);
    const lines = md.split("\n");

    const showing = lines.indexOf("_Showing 100 of 102 failing tests on the non-blocking list; see job logs._");
    expect(showing).toBeGreaterThan(lines.indexOf(NON_BLOCKING_HEADING));
    expect(lines.slice(showing + 1, showing + 8)).toEqual([
      "",
      NOTE_INTRO,
      "> - `org.example.ListedLeakTests.testShown`",
      ">",
      NOTE_OUTRO,
      "",
      "### Example failure messages",
    ]);
    expect(row(report, LISTED, "testHidden").iterationDependent).toBe(true);
    expect(md).not.toContain("`org.example.ListedLeakTests.testHidden`");
    expect(md.split(NOTE_INTRO)).toHaveLength(2);
  });

  test("renderMarkdown names exactly the rows flagged on the report it is given", () => {
    const report: analyzer.FlakinessReport = {
      batches: [],
      tempDirExhaustedClasses: [],
      perTest: [
        { ...summary(LEAK, "testFlagged", 1, 3), iterationDependent: true },
        { ...summary(LEAK, "testNotFlagged", 1, 2), iterationDependent: false },
      ] as analyzer.TestSummary[],
      totals: totals(7, 5, 0),
    };
    const md = render.renderMarkdown(report);

    expect(linesBetween(md, REAL_HEADING, EXAMPLES_HEADING)).toEqual([
      "### Failures by test",
      REAL_HEADER,
      SEPARATOR,
      "| org.example.StateLeakTests | testFlagged | 1 | 3 | assertion x3 |",
      "| org.example.StateLeakTests | testNotFlagged | 1 | 2 | assertion x2 |",
      "",
      NOTE_INTRO,
      "> - `org.example.StateLeakTests.testFlagged`",
      ">",
      NOTE_OUTRO,
      "",
      "### Example failure messages",
    ]);
  });

  test("no note when no row is iteration-dependent; the rendering is the phase 1 one", async () => {
    const report = await analyzeFiles([
      javaReport(LEAK, [fail(LEAK, "testFailsFirst"), fail(LEAK, "testFailsFirst"), pass(LEAK, "testOnce"), fail(LEAK, "testOnce")]),
      javaReport(LISTED, [fail(LISTED, "testLeak"), fail(LISTED, "testLeak"), pass(LISTED, "testLeak")]),
    ]);
    const md = render.renderMarkdown(report);

    expect(md).toContain(REAL_HEADING);
    expect(md).toContain(NON_BLOCKING_HEADING);
    expect(md).not.toContain(NOTE_INTRO);
    expect(md).not.toContain("-Dtests.iters=2");
    expect(md).toBe(render.renderMarkdown(withFlag(report, false)));
    expect(md).toBe(render.renderMarkdown(withFlag(report, undefined)));
    expect(render.severity(report)).toBe("error");
  });

  test("a TestSummary without iterationDependent is treated as false", () => {
    const rows = [summary(LEAK, "testLooksLikeALeak", 1, 2), { ...summary(LISTED, "testLeak", 1, 2), exemptReason: LISTED_REASON }];
    const report = {
      batches: [],
      tempDirExhaustedClasses: [],
      perTest: rows,
      totals: totals(6, 2, 2),
    } as unknown as analyzer.FlakinessReport;
    const md = render.renderMarkdown(report);

    expect(md).toContain(REAL_HEADING);
    expect(md).toContain(NON_BLOCKING_HEADING);
    expect(md).not.toContain(NOTE_INTRO);
    expect(md).toBe(render.renderMarkdown(withFlag(report, false)));
    expect(render.severity(report)).toBe("error");
  });
});

// A row as built by hand, without `iterationDependent`, as older tests do.
function summary(className: string, method: string, passes: number, failures: number): Omit<analyzer.TestSummary, "iterationDependent"> {
  return {
    className,
    method,
    passes,
    failures,
    failureKinds: Array.from({ length: failures }, () => "assertion" as const),
    exampleFailures: [{ name: method, message: "boom" }],
  };
}

function totals(iterations: number, realFailures: number, exemptedFailures: number): analyzer.FlakinessReport["totals"] {
  return {
    iterations,
    realFailures,
    exemptedFailures,
    suiteTimeoutMarkers: 0,
    tempDirExhaustedMarkers: 0,
    successfulCases: iterations - realFailures - exemptedFailures,
  };
}

function status(rc: number): analyze.JobStatusWithSignals {
  return {
    jobId: "job-1",
    stepKey: "flakiness-internalClusterTest-1",
    kind: "internalClusterTest",
    rc,
    durationSec: 120,
    oomDetected: false,
    taskSkipped: false,
  };
}

// A copy of `report` whose rows all have `iterationDependent` set to `value`, or removed when `value` is undefined.
function withFlag(report: analyzer.FlakinessReport, value: boolean | undefined): analyzer.FlakinessReport {
  return {
    ...report,
    perTest: report.perTest.map((t) => {
      const copy: Record<string, unknown> = { ...t };
      if (value === undefined) {
        delete copy.iterationDependent;
      } else {
        copy.iterationDependent = value;
      }
      return copy as unknown as analyzer.TestSummary;
    }),
  };
}

// `md` with the note naming `names` and the blank line before it removed; fails the test if that note is absent.
function withoutNote(md: string, names: string[]): string {
  const block = ["", "", NOTE_INTRO, ...names.map((n) => `> - \`${n}\``), ">", NOTE_OUTRO].join("\n");
  expect(md).toContain(block);
  return md.replace(block, "");
}

function relativeBatches(report: analyzer.FlakinessReport, root: string): analyzer.BatchSummary[] {
  return report.batches
    .map((b) => ({ ...b, reportPath: b.reportPath.slice(root.length + 1) }))
    .sort((a, b) => a.reportPath.localeCompare(b.reportPath));
}

function row(report: analyzer.FlakinessReport, className: string, method: string): analyzer.TestSummary {
  const found = report.perTest.find((t) => t.className === className && t.method === method);
  expect(found, `row ${className} ${method}`).toBeDefined();
  return found!;
}

// The lines from the `from` heading up to and including the `to` heading.
function linesBetween(md: string, from: string, to: string): string[] {
  const lines = md.split("\n");
  const start = lines.indexOf(from);
  const end = lines.indexOf(to);
  expect(start, from).toBeGreaterThanOrEqual(0);
  expect(end, to).toBeGreaterThan(start);
  return lines.slice(start, end + 1);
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

function skip(className: string, name: string): string {
  return `  <testcase classname="${className}" name="${name}">
    <skipped/>
  </testcase>`;
}

// A failing case. `seed` puts the randomized runner's seed frame in the stack trace, as a JUnit Platform run does.
function fail(
  className: string,
  name: string,
  message = "boom",
  { type = "java.lang.AssertionError", tag = "failure", seed }: { type?: string; tag?: string; seed?: string } = {}
): string {
  const typeAttr = type === "" ? "" : ` type="${type}"`;
  const body = seed === undefined ? "" : `${type}: ${message}\n\tat __randomizedtesting.SeedInfo.seed([${seed}]:0)\n`;
  return `  <testcase classname="${className}" name="${name}">
    <${tag}${typeAttr} message="${message}">${body}</${tag}>
  </testcase>`;
}

// A suite-timeout or temp-dir-exhausted marker case.
function marker(className: string, name: string, message: string, type = "java.lang.Exception"): string {
  return fail(className, name, message, { type });
}

type ReportFile = { path: string; body: string };

function javaReport(className: string, cases: string[], task = "test"): ReportFile {
  return reportFile(`server/build/test-results/${task}/TEST-${className}.xml`, className, cases);
}

// One Gradle run of a split `-Dtests.iters` repetition, relocated under `flakiness-iters/iter-<i>/`.
function splitRun(i: number, className: string, cases: string[]): ReportFile {
  return reportFile(`flakiness-iters/iter-${i}/server/build/test-results/internalClusterTest/TEST-${className}.xml`, className, cases);
}

// One re-run of a YAML REST suite: every YAML test appears once.
function yamlRun(i: number, cases: string[]): ReportFile {
  return reportFile(`flakiness-iters/iter-${i}/rest-api-spec/build/test-results/yamlRestTest/TEST-${YAML_IT}.xml`, YAML_IT, cases);
}

// One re-run of a Java REST suite: every method appears once.
function javaRestRun(i: number, cases: string[]): ReportFile {
  return reportFile(`flakiness-iters/iter-${i}/x-pack/qa/build/test-results/javaRestTest/TEST-${REST_IT}.xml`, REST_IT, cases);
}

function reportFile(path: string, className: string, cases: string[]): ReportFile {
  return {
    path,
    body: `<?xml version="1.0" encoding="UTF-8"?>
<testsuite name="${className}" tests="${cases.length}">
${cases.join("\n")}
</testsuite>`,
  };
}

async function analyzeFiles(files: ReportFile[]): Promise<analyzer.FlakinessReport> {
  return analyzer.analyzeReports([await mkTmpReports(files)], undefined, LIST);
}

async function mkTmpReports(files: ReportFile[]): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "iteration-dependent-"));
  for (const f of files) {
    const full = join(root, f.path);
    await mkdir(dirname(full), { recursive: true });
    await writeFile(full, f.body, "utf8");
  }
  return root;
}
