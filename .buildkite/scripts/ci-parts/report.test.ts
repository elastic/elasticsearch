import { describe, expect, test } from "vitest";

import { renderBody, type SuiteSummary } from "./report.ts";

const check: SuiteSummary = {
  suite: "check",
  previousParts: 8,
  parts: 6,
  previousEstimatedMinutes: [21.5, 14, 23.7],
  estimatedMinutes: [23, 22.1],
  slowestMinutes: { "6": 23, "7": 23, "8": 23 },
  floorMinutes: 23,
  reason: "6 parts: the fewest ...",
};
const bwc: SuiteSummary = {
  suite: "bwc",
  previousParts: 6,
  parts: 6,
  previousEstimatedMinutes: [16, 21.6],
  estimatedMinutes: [22.7, 20],
  slowestMinutes: { "6": 22.7 },
  floorMinutes: 22.7,
  reason: "keeps 6 parts: ...",
};

describe("report", () => {
  test("the body has a row per suite with the old and new part counts and estimates", () => {
    const body = renderBody([check, bwc], 7);
    expect(body).toContain("| `check` | 8 → **6** | 23.7 → 23 | 21.5, 14, 23.7 | 23, 22.1 |");
    expect(body).toContain("| `bwc` | 6 | 21.6 → 22.7 | 16, 21.6 | 22.7, 20 |");
    expect(body).toContain("- `check`: 6 parts: the fewest ...");
    expect(body).toContain("slowest part by part count: 6: 23, 7: 23, 8: 23");
    expect(body).toMatch(/last 7 days/);
  });

  test("a suite without a checked-in file shows only the new values", () => {
    const body = renderBody([{ ...check, previousParts: undefined, previousEstimatedMinutes: undefined }], 7);
    expect(body).toContain("| `check` | **6** | 23 | – | 23, 22.1 |");
  });
});
