import { existsSync, readFileSync } from "fs";
import { resolve } from "path";
import { parse } from "yaml";

import { DEFAULT_TEST_PARTS_DIR, expandPartPlaceholders, flowList } from "../ci-parts/parts.ts";

// Renders a pipeline whose version and part lists change over time, so that no generated pipeline is committed.
// Each such pipeline `x.yml` has an `x.yml.sh` next to it, which is the pipeline_file Buildkite runs; it prints
// `node render.ts x.yml` to stdout at upload time. The lists come from data files:
// - `$BWC_LIST`: .ci/snapshotBwcVersions, as a flow list (for matrices)
// - `$FWC_LIST`: .ci/fwcVersions, as a flow list
// - `$BWC_STEPS`: one copy of `x.bwc-step.yml` per .ci/bwcVersions entry, with `$BWC_VERSION` set to the version
// - the part placeholders of ../ci-parts/parts.ts, from .ci/test-parts
// Gradle's updateCIBwcVersions writes the version files; the weekly rebalance job writes .ci/test-parts.

export const PROJECT_ROOT = resolve(import.meta.dirname, "..", "..", "..");
export const DEFAULT_CI_DIR = resolve(PROJECT_ROOT, ".ci");

export interface RenderOptions {
  /** Where bwcVersions, snapshotBwcVersions and fwcVersions are; .ci by default. */
  ciDir?: string;
  /** Where the part counts are; .ci/test-parts by default. */
  testPartsDir?: string;
}

/** The versions listed in a .ci version file, which holds a single key with a list of version strings. */
export const readVersions = (file: string): string[] => {
  const data: unknown = parse(readFileSync(file, "utf-8"));
  const lists = typeof data === "object" && data !== null ? Object.values(data) : [];
  const versions: unknown = lists.length === 1 ? lists[0] : undefined;
  // an empty list is written as a key with no value
  if (versions === null) {
    return [];
  }
  if (!Array.isArray(versions) || !versions.every((version) => typeof version === "string")) {
    throw new Error(`${file} must hold one key with a list of version strings`);
  }
  return versions;
};

const PLACEHOLDER = /\$(BWC_LIST|FWC_LIST|BWC_STEPS|[A-Z_]+_PARTS|[A-Z_]+_PART_TASKS)\b/;

export const renderPipeline = (pipelineFile: string, options: RenderOptions = {}): string => {
  const ciDir = options.ciDir ?? DEFAULT_CI_DIR;
  const versions = (name: string) => readVersions(resolve(ciDir, name));
  let yaml = readFileSync(pipelineFile, "utf-8");

  if (yaml.includes("$BWC_LIST")) {
    yaml = yaml.replaceAll("$BWC_LIST", flowList(versions("snapshotBwcVersions")));
  }
  if (yaml.includes("$FWC_LIST")) {
    yaml = yaml.replaceAll("$FWC_LIST", flowList(versions("fwcVersions")));
  }
  if (yaml.includes("$BWC_STEPS")) {
    const stepFile = pipelineFile.replace(/\.yml$/, ".bwc-step.yml");
    if (!existsSync(stepFile)) {
      throw new Error(`${pipelineFile} uses $BWC_STEPS, but ${stepFile} does not exist`);
    }
    const step = readFileSync(stepFile, "utf-8");
    const steps = versions("bwcVersions")
      .map((version) => "\n" + step.replaceAll("$BWC_VERSION", version))
      .join("");
    yaml = yaml.replace(/ *\$BWC_STEPS/g, () => steps);
  }
  yaml = expandPartPlaceholders(yaml, options.testPartsDir ?? DEFAULT_TEST_PARTS_DIR);

  const leftover = yaml.match(PLACEHOLDER);
  if (leftover) {
    throw new Error(`${pipelineFile}: unsupported placeholder ${leftover[0]}`);
  }
  return yaml;
};

if (import.meta.main) {
  const pipelineFile = process.argv[2];
  if (process.argv.length !== 3 || !pipelineFile) {
    console.error("Usage: node .buildkite/scripts/pipelines/render.ts <pipeline.yml>");
    process.exit(2);
  }
  process.stdout.write(renderPipeline(resolve(pipelineFile)));
}
