import { cpSync, existsSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, relative } from "path";
import { parse } from "yaml";
import { afterEach, beforeEach, describe, expect, test } from "vitest";

import { DEFAULT_TEST_PARTS_DIR, PART_TASKS, SUITES, partNumbers } from "./ci-parts/parts.ts";
import type { Suite } from "./ci-parts/parts.ts";
import { generatePipelines, setTestPartsDir } from "./pull-request/pipeline.ts";
import { setBranchesJson } from "./pull-request/later-branches.ts";
import { renderPipeline } from "./pipelines/render.ts";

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
const matrixDimensions = (step: Step): [string, unknown[]][] => {
  const matrix = step.matrix;
  const setup: unknown = Array.isArray(matrix) ? { "": matrix } : isStep(matrix) ? matrix.setup : undefined;
  if (!isStep(setup)) {
    return [];
  }
  return Object.entries(setup).map(([dimension, values]) => [dimension, Array.isArray(values) ? values : [values]]);
};

const matrixCombinations = (step: Step): Record<string, string>[] =>
  matrixDimensions(step).reduce<Record<string, string>[]>(
    (combinations, [dimension, values]) =>
      combinations.flatMap((combination) => values.map((value) => ({ ...combination, [dimension]: String(value) }))),
    [{}],
  );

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

/** Every pipeline outside the pull request pipelines; not the step files that render.ts repeats into a pipeline. */
const fixedPipelineFiles = (pipelinesDir: string): string[] =>
  yamlFiles(pipelinesDir).filter(
    (file) => !relative(pipelinesDir, file).startsWith("pull-request") && !file.endsWith(".bwc-step.yml"),
  );

/** A fixed pipeline as Buildkite gets it: rendered by its .yml.sh when it has one, else as it is. */
const fixedPipeline = (file: string, testPartsDir: string): unknown =>
  parse(existsSync(`${file}.sh`) ? renderPipeline(file, { testPartsDir }) : readFileSync(file, "utf-8"));

// Labels that let every pull request pipeline with an allow-labels list run.
const ALL_PR_LABELS = "test-arm,test-fips,test-windows,test-release,test-ipv6,test-gpu,Team:Security";

const pullRequestPipelines = (pipelinesDir: string) => {
  process.env["GITHUB_PR_TARGET_BRANCH"] = "9.5";
  process.env["GITHUB_PR_LABELS"] = ALL_PR_LABELS;
  process.env["GITHUB_PR_TRIGGER_COMMENT"] = "";
  return generatePipelines(join(pipelinesDir, "pull-request"), ["build.gradle"]);
};

/** Every step of the fixed pipelines that runs part tasks of a suite, with the parts it runs. */
const fixedPipelineUsers = (
  pipelinesDir: string,
  testPartsDir: string,
): { where: string; suite: Suite; parts: number[] }[] =>
  fixedPipelineFiles(pipelinesDir).flatMap((file) =>
    leafSteps((fixedPipeline(file, testPartsDir) as { steps?: unknown } | null)?.steps).flatMap((step) =>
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

// Buildkite rejects a matrix step with more than 50 jobs, or with more than 20 values in one dimension, and some
// matrices grow with the part counts.
const MAX_MATRIX_JOBS = 50;
const MAX_MATRIX_DIMENSION_VALUES = 20;

/** The jobs a matrix step makes: every combination of its dimensions, plus the adjustments that add one. */
const matrixJobCount = (step: Step): number => {
  const matrix = step.matrix;
  const adjustments = isStep(matrix) && Array.isArray(matrix.adjustments) ? matrix.adjustments : [];
  return matrixCombinations(step).length + adjustments.filter((a) => isStep(a) && a.skip === undefined).length;
};

/** Why Buildkite would reject a matrix step: too many jobs, or too many values in a dimension. */
const matrixLimitsExceeded = (step: Step): string[] => {
  const jobCount = matrixJobCount(step);
  return [
    ...(jobCount > MAX_MATRIX_JOBS ? [`${jobCount} jobs`] : []),
    ...matrixDimensions(step)
      .filter(([, values]) => values.length > MAX_MATRIX_DIMENSION_VALUES)
      .map(([dimension, values]) => `${values.length} ${dimension || "matrix"} values`),
  ];
};

/** Every matrix step, in every pipeline as Buildkite gets it, that is over one of Buildkite's matrix limits. */
const oversizedMatrices = (pipelinesDir: string, testPartsDir: string): string[] => {
  setTestPartsDir(testPartsDir);
  const pipelines = [
    ...fixedPipelineFiles(pipelinesDir).map((file) => ({
      name: relative(pipelinesDir, file),
      steps: (fixedPipeline(file, testPartsDir) as { steps?: unknown } | null)?.steps,
    })),
    ...pullRequestPipelines(pipelinesDir).map((p) => ({ name: `pull-request/${p.name}`, steps: p.pipeline.steps })),
  ];
  return pipelines.flatMap(({ name, steps }) =>
    leafSteps(steps)
      .filter((step) => step.matrix !== undefined)
      .flatMap((step) => {
        const exceeded = matrixLimitsExceeded(step);
        return exceeded.length > 0 ? [`${name}: ${String(step.label ?? step.key)} (${exceeded.join(", ")})`] : [];
      }),
  );
};

const UPGRADE_SCRIPTS = [".buildkite/scripts/run-pr-upgrade-tests.sh", ".buildkite/scripts/run-bc-upgrade-tests.sh"];

/** Checks that every pipeline runs every part of every suite, as `parts` in testPartsDir gives them. */
const expectAllPartsRun = (pipelinesDir: string, testPartsDir: string): void => {
  setTestPartsDir(testPartsDir);
  const fixed = fixedPipelineUsers(pipelinesDir, testPartsDir);
  const pullRequest = pullRequestUsers(pipelinesDir);
  for (const user of [...fixed, ...pullRequest]) {
    expect(user.parts, `${user.where} (${user.suite})`).toEqual(partNumbers(user.suite, testPartsDir));
  }

  // guard against the checks above passing because they found nothing
  const where = (users: { where: string; suite: Suite }[], suite: Suite) =>
    users.filter((user) => user.suite === suite).map((user) => user.where);
  expect(where(fixed, "check")).toEqual(
    expect.arrayContaining([expect.stringMatching(/^intake\.yml: part/), expect.stringMatching(/^periodic\.weekly\.yml: /)]),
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

  test("no matrix makes more jobs than Buildkite allows", () => {
    expect(oversizedMatrices(PIPELINES, DEFAULT_TEST_PARTS_DIR)).toEqual([]);
  });

  test("each pull request part pipeline runs its own part", () => {
    for (const pipeline of pullRequestPipelines(PIPELINES)) {
      const part = pipeline.name.match(/^part-(\d+)/)?.[1];
      if (part) {
        expect(partsRun(leafSteps(pipeline.pipeline.steps).flatMap(jobs), "check"), pipeline.name).toEqual([Number(part)]);
      }
    }
  });

  // The pipelines name their parts only through placeholders, filled in from .ci/test-parts when they are uploaded,
  // so a part-count change edits no pipeline file.
  test("no pipeline lists parts of its own", () => {
    const files = yamlFiles(PIPELINES);
    expect(files.map((file) => relative(PIPELINES, file))).toEqual(
      expect.arrayContaining(["intake.yml", "periodic.yml", "periodic.weekly.yml", "pull-request/part-N.yml"]),
    );
    for (const file of files) {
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

  // Every pipeline takes its part lists from .ci/test-parts when it is uploaded, so it follows a part-count change.
  describe("after a part-count change", () => {
    let dir = "";

    beforeEach(() => {
      dir = mkdtempSync(join(tmpdir(), "ci-parts-"));
      cpSync(DEFAULT_TEST_PARTS_DIR, dir, { recursive: true });
    });

    afterEach(() => {
      rmSync(dir, { recursive: true, force: true });
    });

    const setParts = (suite: Suite, parts: number) => {
      const file = join(dir, `${suite}.json`);
      writeFileSync(file, JSON.stringify({ ...JSON.parse(readFileSync(file, "utf-8")), parts }));
    };

    test.each([
      { check: 5, bwc: 3, "bc-upgrade": 2 },
      { check: 11, bwc: 9, "bc-upgrade": 6 },
    ])("every pipeline runs every part: %o", (counts) => {
      for (const suite of SUITES) {
        setParts(suite, counts[suite]);
      }
      expectAllPartsRun(PIPELINES, dir);
      expect(oversizedMatrices(PIPELINES, dir)).toEqual([]);
    });

    // the pull request bwc-snapshots runs every snapshot BWC version against every bwc part in one matrix
    // (intake's bwc-snapshots isn't split into parts on this branch)
    test("a part count that makes a matrix too large fails", () => {
      // 2 snapshot BWC versions on this branch, so 52 jobs, which also goes past 20 values in the PART dimension
      setParts("bwc", 26);
      expect(oversizedMatrices(PIPELINES, dir)).toEqual(
        expect.arrayContaining([
          expect.stringMatching(/^pull-request\/bwc-snapshots: .*bwc-snapshots \(\d+ jobs, \d+ PART values\)$/),
        ]),
      );
    });

    // intake's check parts are one matrix dimension, which Buildkite caps at 20 values
    test("a part count that makes a matrix dimension too long fails", () => {
      setParts("check", 21);
      expect(oversizedMatrices(PIPELINES, dir)).toEqual(
        expect.arrayContaining([expect.stringMatching(/^intake\.yml: .*\(.*21 PART values\)$/)]),
      );
    });
  });
});
