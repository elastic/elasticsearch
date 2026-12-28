import { readFileSync } from "fs";
import { join, resolve } from "path";

// The number of CI parts of each split suite lives only in `parts` of .ci/test-parts/<suite>.json. Pipelines derive
// their part lists from it when they are uploaded: the pull request pipelines through pull-request/pipeline.ts, the
// other templated pipelines through pipelines/render.ts, and the upgrade scripts with jq. See .ci/test-parts/README.md.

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

// Placeholders a pipeline names its part lists with:
// - `$CHECK_PARTS`, `$BWC_PARTS`, `$BC_UPGRADE_PARTS`: the part numbers as a JSON array of strings, for PART matrices
// - a `- $CHECK_PART_TASKS` (or `- $BC_UPGRADE_PART_TASKS`) list item: one `- checkPartN` item per part, so that a
//   list can mix the parts with other entries
const PART_NUMBER_PLACEHOLDERS: Record<string, Suite> = {
  $CHECK_PARTS: "check",
  $BWC_PARTS: "bwc",
  $BC_UPGRADE_PARTS: "bc-upgrade",
};
const PART_TASK_LIST_ITEMS: Record<string, Suite> = {
  CHECK_PART_TASKS: "check",
  BC_UPGRADE_PART_TASKS: "bc-upgrade",
};

/** A YAML flow sequence of strings, e.g. `["1", "2"]`. */
export const flowList = (items: string[]): string => `[${items.map((item) => JSON.stringify(item)).join(", ")}]`;

/** Replaces the part placeholders in pipeline YAML text with the parts `parts` in testPartsDir gives. */
export const expandPartPlaceholders = (yaml: string, testPartsDir?: string): string => {
  let expanded = yaml.replace(/^([ \t]*)- \$([A-Z_]+_PART_TASKS)[ \t]*$/gm, (line, indent: string, name: string) => {
    const suite = PART_TASK_LIST_ITEMS[name];
    if (!suite) {
      throw new Error(`Unknown part task list placeholder in: ${line}`);
    }
    return partNumbers(suite, testPartsDir)
      .map((part) => `${indent}- ${PART_TASKS[suite]}${part}`)
      .join("\n");
  });
  for (const [placeholder, suite] of Object.entries(PART_NUMBER_PLACEHOLDERS)) {
    if (expanded.includes(placeholder)) {
      const parts = partNumbers(suite, testPartsDir).map(String);
      expanded = expanded.replace(new RegExp(`\\${placeholder}\\b`, "g"), flowList(parts));
    }
  }
  return expanded;
};
