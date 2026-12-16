import { readFileSync } from "fs";
import { join, resolve } from "path";

// The number of CI parts of each split suite lives only in `parts` of .ci/test-parts/<suite>.json. Pipelines derive
// their part lists from it: the pull request pipeline generator at upload time, the fixed pipeline files when
// Gradle's updateCIBwcVersions generates them, and the upgrade scripts with jq at run time. See .ci/test-parts/README.md.

export const SUITES = ["check", "bwc", "bc-upgrade"] as const;
export type Suite = (typeof SUITES)[number];

/** The part task of each suite, without its number (bwc's also takes a `v<version>#` prefix). */
export const PART_TASKS: Record<Suite, string> = {
  check: "checkPart",
  bwc: "bwcTestPart",
  "bc-upgrade": "bcUpgradeTestPart",
};

export const DEFAULT_TEST_PARTS_DIR = resolve(import.meta.dirname, "..", "..", "..", ".ci", "test-parts");

export const readPartCount = (suite: Suite, testPartsDir: string = DEFAULT_TEST_PARTS_DIR): number => {
  const file = join(testPartsDir, `${suite}.json`);
  const assignment: unknown = JSON.parse(readFileSync(file, "utf-8"));
  if (typeof assignment !== "object" || assignment === null || !("parts" in assignment)) {
    throw new Error(`${file} has no 'parts'`);
  }
  const parts = assignment.parts;
  if (typeof parts !== "number" || !Number.isInteger(parts) || parts < 1) {
    throw new Error(`${file}: 'parts' must be a positive integer, not ${JSON.stringify(parts)}`);
  }
  return parts;
};

/** 1..parts of a suite. */
export const partNumbers = (suite: Suite, testPartsDir?: string): number[] =>
  Array.from({ length: readPartCount(suite, testPartsDir) }, (_, i) => i + 1);
