import { cpSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, relative } from "path";
import { parse } from "yaml";
import { afterEach, beforeEach, describe, expect, test } from "vitest";

import { DEFAULT_TEST_PARTS_DIR, PART_TASKS, SUITES, partNumbers } from "./ci-parts/parts.ts";
import type { Suite } from "./ci-parts/parts.ts";
import { syncPipelines } from "./ci-parts/sync-pipelines.ts";
import { generatePipelines, setTestPartsDir } from "./pull-request/pipeline.ts";
import { setBranchesJson } from "./pull-request/later-branches.ts";

// Each part task only runs the share of its suite that .ci/test-parts/<suite>.json gives that part, so a pipeline
// that runs some parts but not all of them silently skips tests. These checks expand every pipeline into its jobs,
// matrices included, and require every step (and every family of pull request part pipelines) that runs part tasks of
// a suite to run all of them.

const PROJECT_ROOT = join(import.meta.dirname, "..", "..");
const PIPELINES = join(PROJECT_ROOT, ".buildkite", "pipelines");

type Step = Record<string, unknown>;
const isStep = (value: unknown): value is Step => typeof value === "object" && value !== null && !Array.isArray(value);

const leafSteps = (steps: unknown): Step[] =>
  Array.isArray(steps)
    ? steps.filter(isStep).flatMap((step) => (Array.isArray(step.steps) ? leafSteps(step.steps) : [step]))
    : [];

// A dimension that is not a list is a placeholder the pipeline's generator fills in, such as $BWC_LIST.
const matrixCombinations = (step: Step): Record<string, string>[] => {
  const matrix = step.matrix;
  if (matrix === undefined) {
    return [{}];
  }
  const setup: unknown = Array.isArray(matrix) ? { "": matrix } : isStep(matrix) ? matrix.setup : undefined;
  if (!isStep(setup)) {
    return [{}];
  }
  return Object.entries(setup).reduce<Record<string, string>[]>(
    (combinations, [dimension, values]) =>
      combinations.flatMap((combination) =>
        (Array.isArray(values) ? values : [values]).map((value) => ({ ...combination, [dimension]: String(value) })),
      ),
    [{}],
  );
};

/** Each job of a step as JSON text, with its matrix values filled in. */
const jobs = (step: Step): string[] =>
  matrixCombinations(step).map((combination) =>
    Object.entries(combination).reduce(
      (text, [dimension, value]) => text.replaceAll(dimension ? `{{matrix.${dimension}}}` : "{{matrix}}", value),
      JSON.stringify({ ...step, matrix: undefined }),
    ),
  );

/** The parts of a suite that the jobs run; later-branch-bwc passes its bwc part to a script as BWC_PART. */
const partsRun = (jobTexts: string[], suite: Suite): number[] => {
  const patterns = [new RegExp(`\\b${PART_TASKS[suite]}(\\d+)\\b`, "g")];
  if (suite === "bwc") {
    patterns.push(/"BWC_PART":"(\d+)"/g);
  }
  const parts = jobTexts.flatMap((text) => patterns.flatMap((p) => [...text.matchAll(p)].map((m) => Number(m[1]))));
  return [...new Set(parts)].sort((a, b) => a - b);
};

const yamlFiles = (dir: string): string[] =>
  readdirSync(dir).flatMap((name) => {
    const path = join(dir, name);
    if (statSync(path).isDirectory()) {
      return yamlFiles(path);
    }
    return name.endsWith(".yml") ? [path] : [];
  });

/** Every pipeline file Buildkite reads as it is, and the templates Gradle generates some of them from. */
const fixedPipelineFiles = (pipelinesDir: string): string[] =>
  yamlFiles(pipelinesDir).filter((file) => !relative(pipelinesDir, file).startsWith("pull-request"));

// Labels that let every pull request pipeline with an allow-labels list run.
const ALL_PR_LABELS = "test-arm,test-fips,test-windows,test-release,test-ipv6,test-gpu,Team:Security";

const pullRequestPipelines = (pipelinesDir: string) => {
  process.env["GITHUB_PR_TARGET_BRANCH"] = "9.5";
  process.env["GITHUB_PR_LABELS"] = ALL_PR_LABELS;
  process.env["GITHUB_PR_TRIGGER_COMMENT"] = "";
  return generatePipelines(join(pipelinesDir, "pull-request"), ["build.gradle"]);
};

/** Every step of the fixed pipelines that runs part tasks of a suite, with the parts it runs. */
const fixedPipelineUsers = (pipelinesDir: string): { where: string; suite: Suite; parts: number[] }[] =>
  fixedPipelineFiles(pipelinesDir).flatMap((file) =>
    leafSteps(parse(readFileSync(file, "utf-8"))?.steps).flatMap((step) =>
      SUITES.map((suite) => ({
        where: `${relative(pipelinesDir, file)}: ${String(step.label ?? step.command)}`,
        suite,
        parts: partsRun(jobs(step), suite),
      })).filter((user) => user.parts.length > 0),
    ),
  );

/** Every pull request pipeline that runs part tasks of a suite, with part-1<variant>..part-N<variant> taken together. */
const pullRequestUsers = (pipelinesDir: string): { where: string; suite: Suite; parts: number[] }[] => {
  const families = new Map<string, string[]>();
  for (const pipeline of pullRequestPipelines(pipelinesDir)) {
    const family = pipeline.name.replace(/^part-\d+/, "part-N");
    families.set(family, [...(families.get(family) ?? []), ...leafSteps(pipeline.pipeline.steps).flatMap(jobs)]);
  }
  return [...families].flatMap(([family, jobTexts]) =>
    SUITES.map((suite) => ({ where: `pull-request/${family}`, suite, parts: partsRun(jobTexts, suite) })).filter(
      (user) => user.parts.length > 0,
    ),
  );
};

const UPGRADE_SCRIPTS = [".buildkite/scripts/run-pr-upgrade-tests.sh", ".buildkite/scripts/run-bc-upgrade-tests.sh"];

/** Checks that every pipeline runs every part of every suite, as `parts` in testPartsDir gives them. */
const expectAllPartsRun = (pipelinesDir: string, testPartsDir: string): void => {
  const fixed = fixedPipelineUsers(pipelinesDir);
  const pullRequest = pullRequestUsers(pipelinesDir);
  for (const user of [...fixed, ...pullRequest]) {
    expect(user.parts, `${user.where} (${user.suite})`).toEqual(partNumbers(user.suite, testPartsDir));
  }

  // guard against the checks above passing because they found nothing
  const where = (users: { where: string; suite: Suite }[], suite: Suite) =>
    users.filter((user) => user.suite === suite).map((user) => user.where);
  expect(where(fixed, "check")).toEqual(
    expect.arrayContaining([expect.stringMatching(/^intake\.template\.yml: part/), expect.stringMatching(/^intake\.yml: part/)]),
  );
  expect(where(fixed, "bwc")).toEqual(
    expect.arrayContaining([expect.stringMatching(/^intake\.template\.yml: /), expect.stringMatching(/^intake\.yml: /)]),
  );
  expect(where(pullRequest, "check")).toEqual(
    expect.arrayContaining(
      ["", "-arm", "-fips", "-fips-140-3", "-windows"].map((variant) => `pull-request/part-N${variant}`),
    ),
  );
  expect(where(pullRequest, "bwc")).toEqual(
    expect.arrayContaining(["pull-request/bwc-snapshots", "pull-request/later-branch-bwc"]),
  );
};

describe("CI parts", () => {
  beforeEach(() => {
    setBranchesJson({
      branches: [
        { branch: "main", version: "9.6.0" },
        { branch: "9.5", version: "9.5.5" },
      ],
    });
  });

  afterEach(() => {
    setTestPartsDir(undefined);
    setBranchesJson(undefined);
  });

  test("every pipeline runs every part of every suite", () => {
    expectAllPartsRun(PIPELINES, DEFAULT_TEST_PARTS_DIR);
  });

  test("the fixed pipelines' part lists match the part counts", () => {
    expect(syncPipelines(PIPELINES, DEFAULT_TEST_PARTS_DIR, false).map((file) => relative(PROJECT_ROOT, file))).toEqual([]);
  });

  test("each pull request part pipeline runs its own part", () => {
    for (const pipeline of pullRequestPipelines(PIPELINES)) {
      const part = pipeline.name.match(/^part-(\d+)/)?.[1];
      if (part) {
        expect(partsRun(leafSteps(pipeline.pipeline.steps).flatMap(jobs), "check"), pipeline.name).toEqual([Number(part)]);
      }
    }
  });

  test("the pull request pipelines list no parts of their own", () => {
    for (const file of yamlFiles(join(PIPELINES, "pull-request"))) {
      const text = readFileSync(file, "utf-8");
      expect(text, file).not.toMatch(/\b(checkPart|bwcTestPart|bcUpgradeTestPart)\d/);
      expect(text, file).not.toMatch(/\bPART: \[/);
    }
  });

  test.each(UPGRADE_SCRIPTS)("%s takes its bc-upgrade parts from bc-upgrade.json", (file) => {
    const text = readFileSync(join(PROJECT_ROOT, file), "utf-8");
    expect(text).toMatch(/^BC_UPGRADE_PARTS=\$\(jq .*\.ci\/test-parts\/bc-upgrade\.json\)$/m);
    expect([...text.matchAll(/^\s*PART: (.*)$/gm)].map((m) => m[1])).toEqual(["${BC_UPGRADE_PARTS}"]);
    expect(text).toMatch(/bcUpgradeTestPart\{\{matrix\.PART\}\}/);
    expect(text).not.toMatch(/bcUpgradeTestPart\d/);
  });

  // a hand edit or a bad merge-conflict resolution could put a project in a part no pipeline runs, or empty a part
  test.each(SUITES)("%s.json assigns projects only to parts 1..parts, and fills every part", (suite) => {
    const assignment = JSON.parse(readFileSync(join(DEFAULT_TEST_PARTS_DIR, `${suite}.json`), "utf-8"));
    const parts = partNumbers(suite);
    const entries = Object.entries(assignment.projects as Record<string, unknown>);
    expect(entries.length).toBeGreaterThan(0);
    for (const [project, part] of entries) {
      expect(parts, `${project} -> ${part}`).toContain(part);
    }
    expect([...new Set(entries.map(([, part]) => part))].sort((a, b) => (a as number) - (b as number))).toEqual(parts);
  });

  describe("after a part-count change", () => {
    let dir = "";

    beforeEach(() => {
      dir = mkdtempSync(join(tmpdir(), "ci-parts-"));
      cpSync(PIPELINES, join(dir, "pipelines"), { recursive: true });
      cpSync(DEFAULT_TEST_PARTS_DIR, join(dir, "test-parts"), { recursive: true });
    });

    afterEach(() => {
      rmSync(dir, { recursive: true, force: true });
    });

    const setParts = (suite: Suite, parts: number) => {
      const file = join(dir, "test-parts", `${suite}.json`);
      writeFileSync(file, JSON.stringify({ ...JSON.parse(readFileSync(file, "utf-8")), parts }));
    };

    test.each([
      { check: 5, bwc: 3 },
      { check: 11, bwc: 9 },
    ])("syncing the pipelines runs every part again: %o", (counts) => {
      setParts("check", counts.check);
      setParts("bwc", counts.bwc);
      const testParts = join(dir, "test-parts");
      setTestPartsDir(testParts);

      const changed = syncPipelines(join(dir, "pipelines"), testParts).map((file) => relative(join(dir, "pipelines"), file));
      expect(changed).toEqual(expect.arrayContaining(["intake.template.yml", "intake.yml", "periodic.yml"]));
      expect(syncPipelines(join(dir, "pipelines"), testParts)).toEqual([]);

      expectAllPartsRun(join(dir, "pipelines"), testParts);
    });
  });
});
