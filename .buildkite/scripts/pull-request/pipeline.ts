import { parse } from "yaml";
import { readFileSync, readdirSync } from "fs";
import { basename, resolve } from "path";
import { execSync } from "child_process";

import type { BuildkitePipeline, BuildkiteRetry, BuildkiteStep, EsPipeline, EsPipelineConfig } from "./types.ts";
import { getBwcVersions, getSnapshotBwcVersions } from "./bwc-versions.ts";
import { getLaterBranches } from "./later-branches.ts";
import { DEFAULT_TEST_PARTS_DIR, partNumbers } from "../ci-parts/parts.ts";
import type { Suite } from "../ci-parts/parts.ts";

// Auto-retry configuration for PR pipelines.
// - exit_status "-1": Agent/infrastructure failures (2 retries)
// - signal_reason agent_stop: Agent stops (2 retries)
// - exit_status "1": Test/build failures (1 retry with smart filtering)
const AUTO_RETRY_CONFIG: BuildkiteRetry = {
  automatic: [
    { exit_status: "-1", limit: 2, signal_reason: "none" },
    { exit_status: process.env.GCP_PREEMPTION_EXIT_CODE ?? "47", limit: 3, signal_reason: "none" }, // This is the spot preemption exit code
    { signal_reason: "agent_stop", limit: 2 },
    { exit_status: "1", limit: 1 },
  ],
  manual: {
    allowed: true,
    permit_on_passed: false,
    reason: "Retry with smart test selection if desired",
  },
};

const PROJECT_ROOT = resolve(`${import.meta.dirname}/../../..`);

let TEST_PARTS_DIR = DEFAULT_TEST_PARTS_DIR;

export const setTestPartsDir = (dir: string | undefined): void => {
  TEST_PARTS_DIR = dir ?? DEFAULT_TEST_PARTS_DIR;
};

// Part lists come from `parts` in .ci/test-parts/<suite>.json, so a part-count change needs no pipeline edit:
// - `$CHECK_PARTS`, `$BWC_PARTS`, `$BC_UPGRADE_PARTS`: the part numbers as a JSON array of strings, for PART matrices
// - a `- $CHECK_PART_TASKS` (or `- $BC_UPGRADE_PART_TASKS`) list item: one `- checkPartN` item per part, so that a
//   list can mix the parts with other entries
const PART_NUMBER_PLACEHOLDERS: Record<string, Suite> = {
  $CHECK_PARTS: "check",
  $BWC_PARTS: "bwc",
  $BC_UPGRADE_PARTS: "bc-upgrade",
};
const PART_TASK_LIST_ITEMS: Record<string, [Suite, string]> = {
  CHECK_PART_TASKS: ["check", "checkPart"],
  BC_UPGRADE_PART_TASKS: ["bc-upgrade", "bcUpgradeTestPart"],
};

export const expandPartPlaceholders = (yaml: string): string => {
  let expanded = yaml.replace(/^([ \t]*)- \$([A-Z_]+_PART_TASKS)[ \t]*$/gm, (line, indent: string, name: string) => {
    const listItem = PART_TASK_LIST_ITEMS[name];
    if (!listItem) {
      throw new Error(`Unknown part task list placeholder in: ${line}`);
    }
    const [suite, task] = listItem;
    return partNumbers(suite, TEST_PARTS_DIR)
      .map((part) => `${indent}- ${task}${part}`)
      .join("\n");
  });
  for (const [placeholder, suite] of Object.entries(PART_NUMBER_PLACEHOLDERS)) {
    if (expanded.includes(placeholder)) {
      const parts = partNumbers(suite, TEST_PARTS_DIR).map(String);
      expanded = expanded.replace(new RegExp(`\\${placeholder}\\b`, "g"), JSON.stringify(parts));
    }
  }
  return expanded;
};

// `part-N<variant>.yml` is the template of the pull request pipelines `part-1<variant>` to `part-<parts><variant>`,
// one per check part, with `$PART` standing for the part number.
const PART_TEMPLATE_FILE = /^part-N(.*)\.yml$/;

const pipelineSources = (directory: string, file: string): { name: string; yaml: string }[] => {
  const yaml = readFileSync(`${directory}/${file}`, "utf-8");
  const template = file.match(PART_TEMPLATE_FILE);
  if (template) {
    return partNumbers("check", TEST_PARTS_DIR).map((part) => ({
      name: `part-${part}${template[1]}`,
      yaml: yaml.replace(/\$PART\b/g, String(part)),
    }));
  }
  // '.../build-benchmark.yml' => 'build-benchmark'
  return [{ name: basename(file).split(".", 2)[0], yaml }];
};

const getArray = (strOrArray: string | string[] | undefined): string[] => {
  if (typeof strOrArray === "undefined") {
    return [];
  }

  return typeof strOrArray === "string" ? [strOrArray] : strOrArray;
};

const labelCheckAllow = (pipeline: EsPipeline, labels: string[]): boolean => {
  if (pipeline.config?.["allow-labels"]?.length) {
    return getArray(pipeline.config["allow-labels"]).some((label) => labels.includes(label));
  }
  return true;
};

const labelCheckSkip = (pipeline: EsPipeline, labels: string[]): boolean => {
  if (pipeline.config?.["skip-labels"]) {
    return !getArray(pipeline.config["skip-labels"]).some((label) => labels.includes(label));
  }
  return true;
};

// Exclude the pipeline if all of the changed files in the PR are in at least one excluded region
const changedFilesExcludedCheck = (pipeline: EsPipeline, changedFiles: string[]): boolean => {
  if (pipeline.config?.["excluded-regions"]) {
    return !changedFiles.every((file) =>
      getArray(pipeline.config?.["excluded-regions"]).some((region) => file.match(region)),
    );
  }
  return true;
};

// Include the pipeline if all of the changed files in the PR are in at least one included region
const changedFilesIncludedCheck = (pipeline: EsPipeline, changedFiles: string[]): boolean => {
  if (pipeline.config?.["included-regions"]) {
    return changedFiles.every((file) =>
      getArray(pipeline.config?.["included-regions"]).some((region) => file.match(region)),
    );
  }
  return true;
};

// Include the pipeline if any of the changed files in the PR is in at least one included region
const changedFilesAnyIncludedCheck = (pipeline: EsPipeline, changedFiles: string[]): boolean => {
  if (pipeline.config?.["any-included-regions"]) {
    return changedFiles.some((file) =>
      getArray(pipeline.config?.["any-included-regions"]).some((region) => file.match(region)),
    );
  }
  return true;
};

const checkTargetBranch = (pipeline: EsPipeline, targetBranch: string | undefined) => {
  if (!targetBranch || !pipeline.config?.["skip-target-branches"]) {
    return true;
  }

  return !getArray(pipeline.config["skip-target-branches"]).some((branch) => branch === targetBranch);
};

const triggerCommentCheck = (pipeline: EsPipeline): boolean => {
  if (process.env["GITHUB_PR_TRIGGER_COMMENT"] && pipeline.config?.["trigger-phrase"]) {
    return !!process.env["GITHUB_PR_TRIGGER_COMMENT"].match(pipeline.config["trigger-phrase"]);
  }
  return false;
};

// There are so many BWC versions that we can't use the matrix feature in Buildkite, as it's limited to 20 elements per dimension
// So we need to duplicate the steps instead
// Recursively check for any steps that have a bwc_template attribute and expand them out into multiple steps, one for each BWC_VERSION
const doBwcTransforms = (step: BuildkitePipeline | BuildkiteStep) => {
  const stepsToExpand = (step.steps || []).filter((s) => s.bwc_template);
  step.steps = (step.steps || []).filter((s) => !s.bwc_template);

  for (const s of step.steps) {
    if (s.steps?.length) {
      doBwcTransforms(s);
    }
  }

  for (const stepToExpand of stepsToExpand) {
    for (const bwcVersion of getBwcVersions()) {
      let newStepJson = JSON.stringify(stepToExpand).replaceAll("$BWC_VERSION_SNAKE", bwcVersion.replaceAll(".", "_"));
      newStepJson = newStepJson.replaceAll("$BWC_VERSION", bwcVersion);
      const newStep = JSON.parse(newStepJson);
      delete newStep.bwc_template;
      step.steps.push(newStep);
    }
  }
};

// Recursively inject retry configuration into all leaf steps (steps with a command, not group containers)
const injectRetryIntoSteps = (steps: BuildkiteStep[]) => {
  for (const step of steps) {
    if (step.steps?.length) {
      injectRetryIntoSteps(step.steps);
    } else if (step.command && !step.retry) {
      step.retry = AUTO_RETRY_CONFIG;
    }
  }
};

// Inject retry blocks into a pipeline when auto-retry config is explicitly enabled
const injectAutoRetry = (pipeline: EsPipeline) => {
  if (pipeline.config?.["auto-retry"] === false) {
    return;
  }

  if (pipeline.steps) {
    injectRetryIntoSteps(pipeline.steps);
  }
};

export const generatePipelines = (
  directory: string = `${PROJECT_ROOT}/.buildkite/pipelines/pull-request`,
  changedFiles: string[] = [],
) => {
  let defaults: EsPipelineConfig = { config: {} };
  defaults = parse(readFileSync(`${directory}/.defaults.yml`, "utf-8"));
  defaults.config = defaults.config || {};

  let pipelines: EsPipeline[] = [];
  const files = readdirSync(directory);
  for (const file of files) {
    if (!file.endsWith(".yml") || file.endsWith(".defaults.yml")) {
      continue;
    }

    for (const source of pipelineSources(directory, file)) {
      let yaml = source.yaml.replaceAll("$SNAPSHOT_BWC_VERSIONS", JSON.stringify(getSnapshotBwcVersions()));

      if (yaml.includes("$LATER_BRANCHES")) {
        const laterBranches = getLaterBranches(process.env["GITHUB_PR_TARGET_BRANCH"]);
        if (laterBranches.length === 0) {
          // Nothing is ahead of this branch, so there is no later branch to run bwc tests from.
          // Also guards against an empty matrix dimension, which buildkite rejects.
          continue;
        }
        yaml = yaml.replaceAll("$LATER_BRANCHES", JSON.stringify(laterBranches));
      }

      yaml = expandPartPlaceholders(yaml);

      const pipeline: EsPipeline = parse(yaml) || {};

      pipeline.config = { ...defaults.config, ...(pipeline.config || {}) };
      if (defaults.env) {
        pipeline.env = { ...defaults.env, ...(pipeline.env || {}) };
      }

      const name = source.name;
      pipeline.name = name;
      pipeline.config["trigger-phrase"] = pipeline.config["trigger-phrase"] || `.*run\\W+elasticsearch-ci/${name}.*`;

      pipelines.push(pipeline);
    }
  }

  const labels = (process.env["GITHUB_PR_LABELS"] || "")
    .split(",")
    .map((x) => x.trim())
    .filter((x) => x);

  if (!changedFiles?.length) {
    console.log("Doing git fetch and getting merge-base");
    const mergeBase = execSync(
      `git fetch origin ${process.env["GITHUB_PR_TARGET_BRANCH"]}; git merge-base origin/${process.env["GITHUB_PR_TARGET_BRANCH"]} HEAD`,
      { cwd: PROJECT_ROOT },
    )
      .toString()
      .trim();

    console.log(`Merge base: ${mergeBase}`);

    const changedFilesOutput = execSync(`git diff --name-only ${mergeBase}`, { cwd: PROJECT_ROOT }).toString().trim();

    changedFiles = changedFilesOutput
      .split("\n")
      .map((x) => x.trim())
      .filter((x) => x);

    console.log("Changed files (first 50):");
    console.log(changedFiles.slice(0, 50).join("\n"));
  }

  let filters: ((pipeline: EsPipeline) => boolean)[] = [
    (pipeline) => checkTargetBranch(pipeline, process.env["GITHUB_PR_TARGET_BRANCH"]),
    (pipeline) => labelCheckAllow(pipeline, labels),
    (pipeline) => labelCheckSkip(pipeline, labels),
    (pipeline) => changedFilesExcludedCheck(pipeline, changedFiles),
    (pipeline) => changedFilesIncludedCheck(pipeline, changedFiles),
    (pipeline) => changedFilesAnyIncludedCheck(pipeline, changedFiles),
  ];

  // When triggering via the "run elasticsearch-ci/step-name" comment, we ONLY want to run pipelines that match the trigger phrase, regardless of labels, etc
  // However, if we're using the overall CI trigger "[buildkite] test this [please]", we should use the regular filters above
  if (
    process.env["GITHUB_PR_TRIGGER_COMMENT"] &&
    !process.env["GITHUB_PR_TRIGGER_COMMENT"].match(
      /^\s*((@elastic(search)?machine|buildkite)\s*)?test\s+this(\s+please)?/i,
    )
  ) {
    filters = [triggerCommentCheck];
  }

  for (const filter of filters) {
    pipelines = pipelines.filter(filter);
  }

  for (const pipeline of pipelines) {
    doBwcTransforms(pipeline);
    injectAutoRetry(pipeline);
  }

  pipelines.sort((a, b) => (a.name ?? "").localeCompare(b.name ?? ""));

  const finalPipelines = pipelines.map((pipeline) => {
    const finalPipeline = { name: pipeline.name, pipeline: { ...pipeline } };
    delete finalPipeline.pipeline.config;
    delete finalPipeline.pipeline.name;

    return finalPipeline;
  });

  return finalPipelines;
};
