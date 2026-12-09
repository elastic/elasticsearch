import { describe, expect, test } from "vitest";
import type { TestSummary } from "./junit-reports-analyzer.ts";
import { CONTACT_NOTE, renderMarkdown, severity } from "./render.ts";

describe("renderMarkdown / severity", () => {
  test("a report with real failures tells the author who to contact, at the top, even when truncated", () => {
    const failing = (className: string): TestSummary => ({
      className,
      method: "y",
      passes: 0,
      failures: 1,
      failureKinds: ["assertion"],
      exampleFailures: [{ name: "y", message: "boom" }],
      iterationDependent: false,
    });
    const totals = { iterations: 1, realFailures: 1, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 };

    const md = renderMarkdown({ batches: [], tempDirExhaustedClasses: [], perTest: [failing("X")], totals });
    expect(md).toContain(CONTACT_NOTE);
    expect(md.indexOf(CONTACT_NOTE)).toBeLessThan(md.indexOf("- Iterations attempted"));

    const clean = { iterations: 1, realFailures: 0, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 1 };
    expect(renderMarkdown({ batches: [], tempDirExhaustedClasses: [], perTest: [], totals: clean })).not.toContain(CONTACT_NOTE);

    // Class names are not shortened, so 100 rows of 10k-character names push the body past the limit.
    const huge = Array.from({ length: 100 }, (_, i) => failing(`${i}`.padEnd(10_000, "C")));
    const truncated = renderMarkdown({ batches: [], tempDirExhaustedClasses: [], perTest: huge, totals: { ...totals, realFailures: 100 } });
    expect(truncated).toContain("Annotation truncated");
    expect(truncated).toContain(CONTACT_NOTE);
  });

  test("renders the failures table when there are real failures", () => {
    const md = renderMarkdown({
      batches: [],
      tempDirExhaustedClasses: [],
      perTest: [{
        className: "X",
        method: "y",
        passes: 0,
        failures: 1,
        failureKinds: ["assertion"],
        exampleFailures: [{ name: "y {seed=[A:B]}", message: "boom" }],
        iterationDependent: false,
      }],
      totals: { iterations: 1, realFailures: 1, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 },
    });
    expect(md).toContain("Failures by test");
    expect(md).toContain("boom");
    // The seed-bearing name is preserved in the example line for reproduction.
    expect(md).toContain("`X.y {seed=[A:B]}`: boom");
  });

  test("summarizes the Kinds column as counts, omitting x1 for singletons", () => {
    const md = renderMarkdown({
      batches: [],
      tempDirExhaustedClasses: [],
      perTest: [{
        className: "X",
        method: "y",
        passes: 0,
        failures: 6,
        failureKinds: ["error", "error", "error", "assertion", "assertion", "other"],
        exampleFailures: [{ name: "y", message: "boom" }],
        iterationDependent: false,
      }],
      totals: { iterations: 6, realFailures: 6, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 },
    });
    expect(md).toContain("| error x3, assertion x2, other |");
  });

  test("bounds a mass-failure report and lists the most-flaky tests first", () => {
    // Simulate many distinct failing methods (the case seed-grouping cannot
    // collapse) with long messages, to prove the annotation stays postable.
    const perTest: TestSummary[] = Array.from({ length: 500 }, (_, i) => ({
      className: "org.example.MassTests",
      method: `testFail${i}`,
      passes: 0,
      failures: (i % 7) + 1,
      failureKinds: ["error"],
      exampleFailures: [{ name: `testFail${i}`, message: "E".repeat(5000) }],
      iterationDependent: false,
    }));
    const md = renderMarkdown({
      batches: [],
      tempDirExhaustedClasses: [],
      perTest,
      totals: { iterations: 500, realFailures: 500, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 },
    });

    // Comfortably under Buildkite's ~1 MiB annotation limit.
    expect(md.length).toBeLessThan(900_000);
    // Row count is capped and the truncation note is present.
    expect(md).toContain("of 500 failing tests");
    // Highest-failures rows survive: some method with failures=7 must appear,
    // and the table must not blow past the row cap (100 rows + header lines).
    const rowCount = md.split("\n").filter((l) => l.startsWith("| org.example.MassTests |")).length;
    expect(rowCount).toBeLessThanOrEqual(100);
    // Individual example messages are truncated, not emitted at full 5000 chars.
    expect(md).not.toContain("E".repeat(5000));
  });

  test("severity reflects the worst signal", () => {
    expect(severity({ batches: [], tempDirExhaustedClasses: [], perTest: [], totals: { iterations: 1, realFailures: 1, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 } })).toBe("error");
    expect(severity({ batches: [], tempDirExhaustedClasses: [], perTest: [], totals: { iterations: 1, realFailures: 0, exemptedFailures: 0, suiteTimeoutMarkers: 1, tempDirExhaustedMarkers: 0, successfulCases: 0 } })).toBe("warning");
    expect(severity({ batches: [], tempDirExhaustedClasses: [], perTest: [], totals: { iterations: 1, realFailures: 0, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 1 } })).toBe("success");
  });

  test("temp-dir exhaustion is reported as an informational warning naming the classes, never as flakiness", () => {
    const report = {
      batches: [],
      tempDirExhaustedClasses: ["org.example.BarTests"],
      perTest: [],
      totals: { iterations: 3, realFailures: 0, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 2, successfulCases: 1 },
    };
    expect(severity(report)).toBe("warning");
    const md = renderMarkdown(report);
    expect(md).toContain(
      "- Iterations not completed: 2 in `org.example.BarTests` (Lucene temp dir limit hit, not counted as failures)"
    );
    expect(md).not.toContain(CONTACT_NOTE);
    // The line only appears when there is something to report.
    const clean = { ...report, tempDirExhaustedClasses: [], totals: { ...report.totals, tempDirExhaustedMarkers: 0 } };
    expect(renderMarkdown(clean)).not.toContain("Iterations not completed");
    // The class list is capped so a mass failure cannot blow up the annotation.
    const many = { ...report, tempDirExhaustedClasses: Array.from({ length: 12 }, (_, i) => `C${i}`) };
    const manyMd = renderMarkdown(many);
    expect(manyMd).toContain("`C9`, 2 more");
    expect(manyMd).not.toContain("`C10`");
  });

  test("a compile-gate failure is a warning (orange), not a false-green", () => {
    const clean = { batches: [], tempDirExhaustedClasses: [], perTest: [], totals: { iterations: 0, realFailures: 0, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 } };
    // Without the gate signal the empty report would read as success.
    expect(severity(clean)).toBe("success");
    expect(severity(clean, true)).toBe("warning");
  });

  test("an incomplete report says so and is a warning, not a clean pass", () => {
    const report = {
      batches: [],
      tempDirExhaustedClasses: [],
      perTest: [],
      totals: { iterations: 0, realFailures: 0, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 },
    };
    const problems = ["flakiness-skipped.json did not reach this step"];
    expect(severity(report, false, problems)).toBe("warning");
    expect(renderMarkdown(report, false, problems)).toContain("This report is incomplete");
    expect(renderMarkdown(report, false, problems)).toContain("- flakiness-skipped.json did not reach this step");
  });

  test("a compile failure with an incomplete report shows both notices and stays a warning", () => {
    const report = {
      batches: [],
      tempDirExhaustedClasses: [],
      perTest: [],
      totals: { iterations: 0, realFailures: 0, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 },
    };
    const problems = ["FLAKINESS_SKIPPED_COUNT is undefined"];
    expect(severity(report, true, problems)).toBe("warning");
    const md = renderMarkdown(report, true, problems);
    expect(md).toContain("failed to compile");
    expect(md).toContain("This report is incomplete");
  });

  test("renders the compile-gate notice and does not read as a clean pass when buildFailed", () => {
    const clean = { batches: [], tempDirExhaustedClasses: [], perTest: [], totals: { iterations: 0, realFailures: 0, exemptedFailures: 0, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 } };
    const md = renderMarkdown(clean, true);
    expect(md).toContain("failed to compile");
    expect(md).toContain("re-runs were skipped");
    // The banner is absent unless the gate actually failed.
    expect(renderMarkdown(clean)).not.toContain("failed to compile");
  });
});

describe("renderMarkdown / severity with non-blocking failures", () => {
  const row = (method: string, failures: number, exemptReason?: string): TestSummary => ({
    className: "X",
    method,
    passes: 1,
    failures,
    failureKinds: Array(failures).fill("assertion"),
    exampleFailures: failures > 0 ? [{ name: `${method} {seed=[A:B]}`, message: `${method} boom` }] : [],
    iterationDependent: false,
    ...(exemptReason === undefined ? {} : { exemptReason }),
  });
  const report = (perTest: TestSummary[], realFailures: number, exemptedFailures: number, suiteTimeoutMarkers = 0) => ({
    batches: [],
    tempDirExhaustedClasses: [],
    perTest,
    totals: { iterations: 0, realFailures, exemptedFailures, suiteTimeoutMarkers, tempDirExhaustedMarkers: 0, successfulCases: 0 },
  });

  test("a report with only real failures renders the full expected layout", () => {
    expect(renderMarkdown({ ...report([row("y", 1)], 1, 0), totals: { ...report([], 1, 0).totals, iterations: 2, successfulCases: 1 } })).toBe(
      [
        "## Flakiness summary",
        "",
        CONTACT_NOTE,
        "",
        "- Iterations attempted: 2",
        "- Successful cases: 1",
        "- Real failures: 1",
        "- Suite-timeout markers (informational): 0",
        "",
        "### Failures by test",
        "| Class | Method | Pass | Fail | Kinds |",
        "| --- | --- | ---: | ---: | --- |",
        "| X | y | 1 | 1 | assertion |",
        "",
        "### Example failure messages",
        "- `X.y {seed=[A:B]}`: y boom",
      ].join("\n")
    );
  });

  test("the exempted count sits right under the real failures line", () => {
    const lines = renderMarkdown(report([row("exempt", 2, "Leaves an index behind.")], 0, 2)).split("\n");
    expect(lines[lines.indexOf("- Real failures: 0") + 1]).toBe(
      "- Exempted failures: 2 (tests on the non-blocking list; they do not fail the build)"
    );
  });

  test("an exempted-only report shows the reasons and the example messages of the listed tests", () => {
    const md = renderMarkdown(report([row("exempt", 2, "Leaves an index behind.")], 0, 2));
    expect(md).toContain(
      [
        "_No real failures recorded._",
        "",
        "### Non-blocking failures",
        "| Class | Method | Pass | Fail | Reason |",
        "| --- | --- | ---: | ---: | --- |",
        "| X | exempt | 1 | 2 | Leaves an index behind. |",
        "",
        "### Example failure messages",
        "- `X.exempt {seed=[A:B]}`: exempt boom",
      ].join("\n")
    );
  });

  test("the non-blocking table says how many listed tests it left out", () => {
    const perTest = Array.from({ length: 120 }, (_, i) => row(`exempt${i}`, 1, "Leaves an index behind."));
    const md = renderMarkdown(report(perTest, 0, 120));
    expect(md.split("\n").filter((l) => l.startsWith("| X | exempt"))).toHaveLength(100);
    expect(md).toContain("_Showing 100 of 120 failing tests on the non-blocking list; see job logs._");
  });

  test("a row on the list is never shown as a real failure, whatever its failure count", () => {
    const md = renderMarkdown(report([row("real", 1), row("exempt", 9, "Leaves an index behind.")], 1, 9));
    const realTable = md.slice(md.indexOf("### Failures by test"), md.indexOf("### Non-blocking failures"));
    expect(realTable).toContain("| X | real |");
    expect(realTable).not.toContain("exempt");
  });

  test("severity: exempted failures alone are a warning, never an error or a success", () => {
    const exempt = [row("exempt", 1, "Leaves an index behind.")];
    expect(severity(report(exempt, 0, 1))).toBe("warning");
    expect(severity(report(exempt, 0, 1, 1))).toBe("warning");
    expect(severity(report([...exempt, row("real", 1)], 1, 1))).toBe("error");
  });

  test("a reason with a pipe or a line break stays in its own cell of a single row", () => {
    const md = renderMarkdown(report([row("exempt", 1, "Leaks state | see the issue\nand the\r\nfollow-up.")], 0, 1));
    expect(md).toContain("| X | exempt | 1 | 1 | Leaks state \\| see the issue and the follow-up. |\n");
  });

  test("the contact note and the real failures table are absent when the only failures are exempted", () => {
    const md = renderMarkdown(report([row("exempt", 2, "Leaves an index behind.")], 0, 2));
    expect(md).not.toContain(CONTACT_NOTE);
    expect(md).not.toContain("### Failures by test");
    expect(renderMarkdown(report([row("real", 1), row("exempt", 2, "Leaves an index behind.")], 1, 2))).toContain(CONTACT_NOTE);
  });

  test("a listed test that only passed is not in the non-blocking table, and the report is a success", () => {
    const passedOnly = report([row("exempt", 0, "Leaves an index behind.")], 0, 0);
    const md = renderMarkdown(passedOnly);
    expect(md).not.toContain("### Non-blocking failures");
    expect(md).not.toContain("Exempted failures");
    expect(md).toContain("_No real failures recorded._");
    expect(severity(passedOnly)).toBe("success");
  });

  test("the non-blocking table lists the most failures first", () => {
    const reason = "Leaves an index behind.";
    const md = renderMarkdown(report([row("a", 1, reason), row("c", 3, reason), row("b", 2, reason)], 0, 6));
    expect(md).toContain(
      ["| X | c | 1 | 3 | Leaves an index behind. |", "| X | b | 1 | 2 | Leaves an index behind. |", "| X | a | 1 | 1 | Leaves an index behind. |"].join("\n")
    );
  });

  test("example messages list real failures before exempted ones, even when the listed test fails more", () => {
    const md = renderMarkdown(report([row("exempt", 9, "Leaves an index behind."), row("real", 1)], 1, 9));
    expect(md).toContain(["### Example failure messages", "- `X.real {seed=[A:B]}`: real boom", "- `X.exempt {seed=[A:B]}`: exempt boom"].join("\n"));
  });

  test("real examples fill the message cap before any exempted one is shown", () => {
    const real = Array.from({ length: 30 }, (_, i) => row(`real${i}`, 1));
    const md = renderMarkdown(report([row("exempt", 9, "Leaves an index behind."), ...real], 30, 9));
    expect(md).toContain("- `X.real24 {seed=[A:B]}`: real24 boom");
    expect(md).not.toContain("- `X.real25 {seed=[A:B]}`");
    expect(md).not.toContain("exempt boom");
    expect(md).toContain("_6 further example message(s) omitted; see job logs._");
  });
});

describe("renderMarkdown with iteration-dependent rows", () => {
  const NOTE = (...names: string[]) => [
    "> These tests passed their first iteration and failed every repeat after it:",
    ...names.map((n) => `> - \`${n}\``),
    ">",
    "> That usually means a test leaves something behind, such as an index or a static field, and is broken rather than flaky. Running it with `-Dtests.iters=2` should reproduce the failure.",
  ];
  const row = (method: string, failures: number, iterationDependent: boolean, exemptReason?: string): TestSummary => ({
    className: "X",
    method,
    passes: 1,
    failures,
    failureKinds: Array(failures).fill("assertion"),
    exampleFailures: [],
    iterationDependent,
    ...(exemptReason === undefined ? {} : { exemptReason }),
  });
  const render = (perTest: TestSummary[]) =>
    renderMarkdown({
      batches: [],
      tempDirExhaustedClasses: [],
      perTest,
      totals: { iterations: 0, realFailures: 1, exemptedFailures: 1, suiteTimeoutMarkers: 0, tempDirExhaustedMarkers: 0, successfulCases: 0 },
    });
  // The lines from `from` up to and including `to`.
  const between = (md: string, from: string, to: string) => {
    const lines = md.split("\n");
    expect(lines).toContain(from);
    expect(lines).toContain(to);
    return lines.slice(lines.indexOf(from), lines.indexOf(to) + 1);
  };

  test("a note after each table names that table's flagged rows in table order", () => {
    const md = render([
      row("alpha", 2, true),
      row("mike", 3, false),
      row("zulu", 4, true),
      row("bravo", 2, true, "Leaks."),
      row("oscar", 4, false, "Leaks."),
      row("yankee {p0=a}", 3, true, "Leaks."),
    ]);
    expect(between(md, "### Failures by test", "### Example failure messages")).toEqual([
      "### Failures by test",
      "| Class | Method | Pass | Fail | Kinds |",
      "| --- | --- | ---: | ---: | --- |",
      "| X | zulu | 1 | 4 | assertion x4 |",
      "| X | mike | 1 | 3 | assertion x3 |",
      "| X | alpha | 1 | 2 | assertion x2 |",
      "",
      ...NOTE("X.zulu", "X.alpha"),
      "",
      "### Non-blocking failures",
      "| Class | Method | Pass | Fail | Reason |",
      "| --- | --- | ---: | ---: | --- |",
      "| X | oscar | 1 | 4 | Leaks. |",
      "| X | yankee {p0=a} | 1 | 3 | Leaks. |",
      "| X | bravo | 1 | 2 | Leaks. |",
      "",
      ...NOTE("X.yankee {p0=a}", "X.bravo"),
      "",
      "### Example failure messages",
    ]);
  });

  test("a truncated Failures by test table gets the note after its _Showing_ line, naming only the rows shown", () => {
    const md = render([row("hidden", 1, true), ...Array.from({ length: 100 }, (_, i) => row(`shown${i}`, 2, i === 7))]);
    expect(
      between(md, "_Showing 100 of 101 failing tests; full data in the flakiness-outcomes.json artifact and job logs._", "### Example failure messages")
    ).toEqual([
      "_Showing 100 of 101 failing tests; full data in the flakiness-outcomes.json artifact and job logs._",
      "",
      ...NOTE("X.shown7"),
      "",
      "### Example failure messages",
    ]);
    expect(md).not.toContain("`X.hidden`");
  });

  test("no note when no row is flagged", () => {
    const md = render([row("real", 2, false), row("listed", 2, false, "Leaks.")]);
    expect(md).toContain("### Non-blocking failures");
    expect(md).not.toContain("passed their first iteration");
  });
});
