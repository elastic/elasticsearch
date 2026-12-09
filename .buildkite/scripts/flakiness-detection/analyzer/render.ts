import type { FailureKind, FlakinessReport, TestSummary } from "./junit-reports-analyzer.ts";

// Buildkite rejects annotation bodies larger than ~1 MiB.
const MAX_FAILING_ROWS = 100;
const MAX_EXAMPLE_MESSAGES = 25;
const MAX_MESSAGE_CHARS = 400;
const MAX_TEMP_DIR_EXHAUSTED_CLASSES = 10;
const MAX_ANNOTATION_BYTES = 900_000;
const TRUNCATION_MARKER = "\n\n_Annotation truncated to stay under the Buildkite size limit._";

// Shown on any report with a flakiness found.
// Placed right under the heading so truncation of a large report can never cut it off.
export const CONTACT_NOTE =
  "> If you think this result is wrong - contact #es-core-infra.";

function truncateMessage(msg: string): string {
  return msg.length <= MAX_MESSAGE_CHARS ? msg : `${msg.slice(0, MAX_MESSAGE_CHARS)}…`;
}

// Collapse the per-occurrence failure-kind list into counts, preserving
// first-seen order, e.g. ["error","error","assertion"] -> "error x2, assertion".
// The " xN" suffix is omitted for singletons.
function summarizeKinds(kinds: FailureKind[]): string {
  const counts = new Map<FailureKind, number>();
  for (const k of kinds) {
    counts.set(k, (counts.get(k) ?? 0) + 1);
  }
  return [...counts.entries()].map(([k, n]) => (n > 1 ? `${k} x${n}` : k)).join(", ");
}

// Free text in a table cell: a `|` would start a new column and a line break would end the row.
function tableCell(text: string): string {
  return text.replace(/[\r\n]+/g, " ").replace(/\|/g, "\\|");
}

// Names the rows of a table that look broken by state an earlier iteration left behind, or nothing.
function iterationDependentNote(rows: TestSummary[]): string[] {
  const flagged = rows.filter((t) => t.iterationDependent === true);
  if (flagged.length === 0) return [];
  return [
    "",
    "> These tests passed their first iteration and failed every repeat after it:",
    ...flagged.map((t) => `> - \`${t.className}.${t.method}\``),
    ">",
    "> That usually means a test leaves something behind, such as an index or a static field, and is broken rather than flaky. Running it with `-Dtests.iters=2` should reproduce the failure.",
  ];
}

export function renderMarkdown(report: FlakinessReport, buildFailed = false, inputProblems: string[] = []): string {
  const { totals } = report;
  const lines: string[] = [];
  lines.push("## Flakiness summary");
  lines.push("");
  if (totals.realFailures > 0) {
    lines.push(CONTACT_NOTE);
    lines.push("");
  }
  // The compile phase failed, so every batch was skipped and the
  // totals below are all zero. Explain that up front so the run does not read
  // as a clean pass.
  if (buildFailed) {
    lines.push("> ⚠️ One or more of the affected test source sets failed to compile, so *all*");
    lines.push("> flakiness re-runs were skipped - they all depend on one compile of those source sets.");
    lines.push("> See the `resolve · compile · scan` step's log for the compile error; this makes no");
    lines.push("> claim about the rest of the build.");
    lines.push("");
  }
  if (inputProblems.length > 0) {
    lines.push("> ⚠️ This report is incomplete: some of its inputs did not reach the report step.");
    lines.push("> The failure is in the reporting pipeline, not in the PR.");
    for (const p of inputProblems) {
      lines.push(`> - ${p}`);
    }
    lines.push("");
  }
  lines.push(`- Iterations attempted: ${totals.iterations}`);
  lines.push(`- Successful cases: ${totals.successfulCases}`);
  lines.push(`- Real failures: ${totals.realFailures}`);
  if (totals.exemptedFailures > 0) {
    lines.push(`- Exempted failures: ${totals.exemptedFailures} (tests on the non-blocking list; they do not fail the build)`);
  }
  lines.push(`- Suite-timeout markers (informational): ${totals.suiteTimeoutMarkers}`);
  if (totals.tempDirExhaustedMarkers > 0) {
    const classes = report.tempDirExhaustedClasses;
    const shown = classes.slice(0, MAX_TEMP_DIR_EXHAUSTED_CLASSES).map((c) => `\`${c}\``);
    if (classes.length > shown.length) {
      shown.push(`${classes.length - shown.length} more`);
    }
    lines.push(
      `- Iterations not completed: ${totals.tempDirExhaustedMarkers} in ${shown.join(", ")} (Lucene temp dir limit hit, not counted as failures)`
    );
  }
  lines.push("");

  // Most-flaky first, so truncation drops the least-failing tests.
  const failing = report.perTest.filter((t) => t.failures > 0).sort((a, b) => b.failures - a.failures);
  const real = failing.filter((t) => t.exemptReason === undefined);
  const exempted = failing.filter((t) => t.exemptReason !== undefined);
  const realRows = real.slice(0, MAX_FAILING_ROWS);
  const exemptedRows = exempted.slice(0, MAX_FAILING_ROWS);

  if (realRows.length > 0) {
    lines.push("### Failures by test");
    lines.push("| Class | Method | Pass | Fail | Kinds |");
    lines.push("| --- | --- | ---: | ---: | --- |");
    for (const t of realRows) {
      lines.push(`| ${t.className} | ${t.method} | ${t.passes} | ${t.failures} | ${summarizeKinds(t.failureKinds)} |`);
    }
    if (real.length > realRows.length) {
      lines.push("");
      lines.push(
        `_Showing ${realRows.length} of ${real.length} failing tests; full data in the flakiness-outcomes.json artifact and job logs._`
      );
    }
    lines.push(...iterationDependentNote(realRows));
  } else {
    lines.push("_No real failures recorded._");
  }

  if (exemptedRows.length > 0) {
    lines.push("");
    lines.push("### Non-blocking failures");
    lines.push("| Class | Method | Pass | Fail | Reason |");
    lines.push("| --- | --- | ---: | ---: | --- |");
    for (const t of exemptedRows) {
      lines.push(`| ${t.className} | ${t.method} | ${t.passes} | ${t.failures} | ${tableCell(t.exemptReason ?? "")} |`);
    }
    if (exempted.length > exemptedRows.length) {
      lines.push("");
      lines.push(`_Showing ${exemptedRows.length} of ${exempted.length} failing tests on the non-blocking list; see job logs._`);
    }
    lines.push(...iterationDependentNote(exemptedRows));
  }

  // Real failures first, so the message cap drops exempted examples before real ones.
  const exampleRows = [...realRows, ...exemptedRows];
  if (exampleRows.length > 0) {
    lines.push("");
    lines.push("### Example failure messages");
    let shownMessages = 0;
    let omittedMessages = 0;
    for (const t of exampleRows) {
      for (const ex of t.exampleFailures) {
        if (shownMessages >= MAX_EXAMPLE_MESSAGES) {
          omittedMessages += 1;
          continue;
        }
        lines.push(`- \`${t.className}.${ex.name}\`: ${truncateMessage(ex.message)}`);
        shownMessages += 1;
      }
    }
    if (omittedMessages > 0) {
      lines.push("");
      lines.push(`_${omittedMessages} further example message(s) omitted; see job logs._`);
    }
  }

  const body = lines.join("\n");
  if (body.length <= MAX_ANNOTATION_BYTES) return body;
  return body.slice(0, MAX_ANNOTATION_BYTES - TRUNCATION_MARKER.length) + TRUNCATION_MARKER;
}

export function severity(
  report: FlakinessReport,
  buildFailed = false,
  inputProblems: string[] = []
): "error" | "warning" | "success" {
  // A compile-gate failure is not the PR's flakiness problem (the batches never
  // ran), so it is a warning (orange), not an error - and never a false-green.
  if (buildFailed) return "warning";
  if (report.totals.realFailures > 0) return "error";
  // Not a success: a listed test did fail, and the list is meant to stay short.
  if (report.totals.exemptedFailures > 0) return "warning";
  if (report.totals.suiteTimeoutMarkers > 0) return "warning";
  if (report.totals.tempDirExhaustedMarkers > 0) return "warning";
  // An incomplete report must not read as a clean pass.
  if (inputProblems.length > 0) return "warning";
  return "success";
}
