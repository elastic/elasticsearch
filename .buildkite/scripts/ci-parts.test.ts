import { readFileSync, readdirSync, statSync } from "fs";
import { join } from "path";
import { describe, expect, test } from "vitest";

// Each part task only runs the share of its suite that .ci/test-parts/<suite>.json gives that part, so a pipeline
// that runs some parts but not all of them silently skips tests. These checks keep every pipeline in step with the
// assignments' part counts.

const PROJECT_ROOT = join(import.meta.dirname, "..", "..");
const PIPELINES = join(PROJECT_ROOT, ".buildkite", "pipelines");
const readPartCount = (suite: string): number => {
  const assignment: unknown = JSON.parse(readFileSync(join(PROJECT_ROOT, ".ci", "test-parts", `${suite}.json`), "utf-8"));
  if (typeof assignment !== "object" || assignment === null || !("parts" in assignment) || typeof assignment.parts !== "number") {
    throw new Error(`${suite}.json has no numeric 'parts'`);
  }
  return assignment.parts;
};
const allParts = (suite: string): number[] => Array.from({ length: readPartCount(suite) }, (_, i) => i + 1);
const ALL_PARTS = allParts("check");

const pipelineFiles = (dir: string): string[] =>
  readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) {
      return pipelineFiles(path);
    }
    return name.endsWith(".yml") ? [path] : [];
  });

const partsReferenced = (yaml: string): number[] =>
  [...new Set([...yaml.matchAll(/\bcheckPart(\d+)\b/g)].map((m) => Number(m[1])))].sort((a, b) => a - b);

describe("CI parts", () => {
  test("pipelines that run several parts run all of them", () => {
    const files = pipelineFiles(PIPELINES).filter((f) => !/pull-request\/part-\d+[^/]*\.yml$/.test(f));
    const users = files.filter((f) => partsReferenced(readFileSync(f, "utf-8")).length > 0);
    expect(users.length).toBeGreaterThan(0);
    for (const file of users) {
      expect(partsReferenced(readFileSync(file, "utf-8")), file).toEqual(ALL_PARTS);
    }
  });

  test("every pull request part variant has one pipeline per part", () => {
    const dir = join(PIPELINES, "pull-request");
    const byVariant = new Map<string, number[]>();
    for (const name of readdirSync(dir)) {
      const match = name.match(/^part-(\d+)(.*)\.yml$/);
      if (match) {
        const variant = match[2];
        byVariant.set(variant, [...(byVariant.get(variant) || []), Number(match[1])]);
        expect(partsReferenced(readFileSync(join(dir, name), "utf-8")), name).toEqual([Number(match[1])]);
      }
    }
    expect([...byVariant.keys()].sort()).toEqual(["", "-arm", "-fips", "-fips-140-3", "-windows"]);
    for (const [variant, parts] of byVariant) {
      expect(parts.sort((a, b) => a - b), `part-N${variant}.yml`).toEqual(ALL_PARTS);
    }
  });

  // the BWC and upgrade jobs name their parts one by one or in PART matrices; every job must run all of them
  const partSets = (text: string, task: string): number[][] => {
    const sorted = (parts: number[]): number[] => [...new Set(parts)].sort((a, b) => a - b);
    const named = [...text.matchAll(new RegExp(`\\b${task}(\\d+)\\b`, "g"))].map((m) => Number(m[1]));
    const matrices = [...text.matchAll(/PART: \[([^\]]*)\]/g)].map((m) => sorted([...m[1].matchAll(/\d+/g)].map((n) => Number(n[0]))));
    return [...(named.length > 0 ? [sorted(named)] : []), ...matrices];
  };

  // a hand edit or a bad merge-conflict resolution could put a project in a part no pipeline runs, or empty a part
  test.each(["check", "bwc", "bc-upgrade"])("%s.json assigns projects only to parts 1..parts, and fills every part", (suite) => {
    const assignment = JSON.parse(readFileSync(join(PROJECT_ROOT, ".ci", "test-parts", `${suite}.json`), "utf-8"));
    const parts = allParts(suite);
    const entries = Object.entries(assignment.projects as Record<string, unknown>);
    expect(entries.length).toBeGreaterThan(0);
    for (const [project, part] of entries) {
      expect(parts, `${project} -> ${part}`).toContain(part);
    }
    expect([...new Set(entries.map(([, part]) => part))].sort((a, b) => (a as number) - (b as number))).toEqual(parts);
  });

  test.each([
    ["bwc", "bwcTestPart", ".buildkite/pipelines/pull-request/bwc-snapshots.yml"],
    ["bwc", "bwcTestPart", ".buildkite/pipelines/pull-request/later-branch-bwc.yml"],
    ["bwc", "bwcTestPart", ".buildkite/pipelines/intake.template.yml"],
    ["bwc", "bwcTestPart", ".buildkite/pipelines/intake.yml"],
    ["bc-upgrade", "bcUpgradeTestPart", ".buildkite/scripts/run-pr-upgrade-tests.sh"],
    ["bc-upgrade", "bcUpgradeTestPart", ".buildkite/scripts/run-bc-upgrade-tests.sh"],
  ])("%s parts: %s in %s runs all of them", (suite, task, file) => {
    const sets = partSets(readFileSync(join(PROJECT_ROOT, file), "utf-8"), task);
    expect(sets.length, file).toBeGreaterThan(0);
    for (const parts of sets) {
      expect(parts, file).toEqual(allParts(suite));
    }
  });
});
