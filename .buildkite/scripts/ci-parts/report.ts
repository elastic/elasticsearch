import { readFileSync } from "fs";
import { fileURLToPath } from "url";

// Renders the description of the weekly refresh's pull request from the summaries export.ts --summary writes, so the
// reviewer sees per suite what the part count and the estimates were and what they become.
//
//   node .buildkite/scripts/ci-parts/report.ts --days 7 check.json bwc.json bc-upgrade.json

export interface SuiteSummary {
  suite: string;
  /** Part count of the checked-in assignment, if there was one. */
  previousParts?: number;
  parts: number;
  /** The checked-in assignment's estimates, from the data it was generated from. */
  previousEstimatedMinutes?: number[];
  estimatedMinutes: number[];
  /** The new data's slowest part for every part count tried, keyed by count. */
  slowestMinutes: Record<string, number>;
  /** The suite's longest task. */
  floorMinutes: number;
  reason: string;
}

const change = <T>(before: T | undefined, after: T, bold = false): string =>
  before === undefined ? (bold ? `**${after}**` : `${after}`) : before === after ? `${after}` : `${before} → ${bold ? `**${after}**` : after}`;

const slowest = (minutes: number[]): number => Math.max(...minutes);

export const renderBody = (summaries: SuiteSummary[], days: number): string => {
  const rows = summaries.map((s) => {
    const before = s.previousEstimatedMinutes;
    return (
      `| \`${s.suite}\` | ${change(s.previousParts, s.parts, true)} | ` +
      `${change(before && slowest(before), slowest(s.estimatedMinutes))} | ` +
      `${before ? before.join(", ") : "–"} | ${s.estimatedMinutes.join(", ")} |`
    );
  });
  const reasons = summaries.map(
    (s) =>
      `- \`${s.suite}\`: ${s.reason}; slowest part by part count: ` +
      Object.entries(s.slowestMinutes)
        .map(([n, m]) => `${n}: ${m}`)
        .join(", ")
  );
  return [
    `Weekly refresh of the CI part assignments in \`.ci/test-parts\` from the last ${days} days of pull request part ` +
      "jobs, by `.buildkite/scripts/ci-parts/refresh.sh`. Estimates are minutes of each part's modeled task time; " +
      "before is the checked-in file's estimate from the data it was generated from.",
    "",
    "| Suite | Parts | Slowest part (min) | Before, per part | After, per part |",
    "|---|---|---|---|---|",
    ...rows,
    "",
    "Part counts:",
    ...reasons,
    "",
    "A changed part count also changes the pipelines that run the suite's part tasks. Merge when the estimates look " +
      "right; the next refresh replaces this branch and description.",
    "",
  ].join("\n");
};

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const [flag, days, ...files] = process.argv.slice(2);
  if (flag !== "--days" || !days || files.length === 0) {
    throw new Error("usage: report.ts --days N <summary.json>...");
  }
  const summaries = files.map((f): SuiteSummary => JSON.parse(readFileSync(f, "utf8")));
  process.stdout.write(renderBody(summaries, Number(days)));
}
