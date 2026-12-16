import { readFileSync, readdirSync, writeFileSync } from "fs";
import { join, relative, resolve } from "path";
import { isMap, isPair, isScalar, isSeq, parseDocument, visit } from "yaml";

import { DEFAULT_TEST_PARTS_DIR, PART_TASKS, SUITES, readPartCount } from "./parts.ts";
import type { Suite } from "./parts.ts";

// Rewrites the part lists of the pipeline files that Buildkite reads as they are (intake, periodic, lucene-snapshot,
// ...), and of the templates Gradle's updateCIBwcVersions generates some of them from, to `parts` in
// .ci/test-parts/<suite>.json. The pull request pipelines need none of this: their generator derives the lists when it
// uploads them.
//
// It rewrites two forms and leaves all other text as it is:
// - the checkPartN items of a block sequence, such as a GRADLE_TASK matrix, which may hold other items too
// - a `PART: ["1", ...]` matrix, for the suite whose part task the step's command runs with `{{matrix.PART}}`
//
//   node .buildkite/scripts/ci-parts/sync-pipelines.ts           rewrite the files
//   node .buildkite/scripts/ci-parts/sync-pipelines.ts --check   only list the files that are out of date

export type PartCounts = Record<Suite, number>;

const PROJECT_ROOT = resolve(import.meta.dirname, "..", "..", "..");
export const DEFAULT_PIPELINES_DIR = join(PROJECT_ROOT, ".buildkite", "pipelines");

const CHECK_PART_ITEM = /^checkPart\d+$/;
const MATRIX_PART_TASK = new RegExp(`\\b(${Object.values(PART_TASKS).join("|")})\\{\\{matrix\\.PART\\}\\}`, "g");

export const readPartCounts = (testPartsDir: string = DEFAULT_TEST_PARTS_DIR): PartCounts => ({
  check: readPartCount("check", testPartsDir),
  bwc: readPartCount("bwc", testPartsDir),
  "bc-upgrade": readPartCount("bc-upgrade", testPartsDir),
});

const numbers = (count: number): number[] => Array.from({ length: count }, (_, i) => i + 1);

const suiteOfTask = (task: string): Suite => {
  const suite = SUITES.find((s) => PART_TASKS[s] === task);
  if (!suite) {
    throw new Error(`No suite runs ${task}`);
  }
  return suite;
};

type Edit = { start: number; end: number; text: string };

const scalarRange = (node: unknown, what: string): [number, number] => {
  if (!isScalar(node) || !node.range) {
    throw new Error(`${what} is not a plain value`);
  }
  return [node.range[0], node.range[1]];
};

/** The suite whose part task the step holding a `PART` matrix runs, from the step's command. */
const suiteOfPartMatrix = (path: readonly unknown[], where: string): Suite => {
  for (let i = path.length - 1; i >= 0; i--) {
    const node = path[i];
    if (isMap(node) && node.has("command")) {
      const command = String(node.get("command"));
      const suites = [...new Set([...command.matchAll(MATRIX_PART_TASK)].map((m) => suiteOfTask(m[1])))];
      if (suites.length !== 1) {
        throw new Error(`${where}: the command of a step with a PART matrix must run one suite's <task>{{matrix.PART}}`);
      }
      return suites[0];
    }
  }
  throw new Error(`${where}: a PART matrix outside a step with a command`);
};

/** `text` with every part list set to `counts`, or `text` itself when it has none or they already match. */
export const syncPipelineText = (text: string, counts: PartCounts, where = "pipeline"): string => {
  const doc = parseDocument(text);
  if (doc.errors.length > 0) {
    throw new Error(`${where}: ${doc.errors[0].message}`);
  }
  const edits: Edit[] = [];

  visit(doc, {
    Seq(_, seq, path) {
      const parent = path[path.length - 1];
      if (seq.flow && isPair(parent) && isScalar(parent.key) && parent.key.value === "PART") {
        const [start, end] = [seq.range?.[0], seq.range?.[1]];
        if (start === undefined || end === undefined) {
          throw new Error(`${where}: PART matrix without a source range`);
        }
        const suite = suiteOfPartMatrix(path, where);
        const parts = numbers(counts[suite]).map((part) => `"${part}"`);
        edits.push({ start, end, text: `[${parts.join(", ")}]` });
        return;
      }

      if (seq.flow) {
        return;
      }
      const indexes = seq.items.flatMap((item, i) =>
        isScalar(item) && typeof item.value === "string" && CHECK_PART_ITEM.test(item.value)
          ? [i]
          : [],
      );
      if (indexes.length === 0) {
        return;
      }
      if (indexes[indexes.length - 1] - indexes[0] !== indexes.length - 1) {
        throw new Error(`${where}: the checkPartN items of a list must be next to each other`);
      }
      const [start] = scalarRange(seq.items[indexes[0]], "a checkPartN item");
      const [, end] = scalarRange(seq.items[indexes[indexes.length - 1]], "a checkPartN item");
      const lineStart = text.lastIndexOf("\n", start) + 1;
      const itemPrefix = text.slice(lineStart, start);
      if (!/^ *- $/.test(itemPrefix)) {
        throw new Error(`${where}: write the checkPartN items one per line, as "- checkPartN"`);
      }
      const items = numbers(counts.check).map((part) => `checkPart${part}`);
      edits.push({ start, end, text: items.join(`\n${itemPrefix}`) });
    },
  });

  let synced = text;
  for (const edit of edits.sort((a, b) => b.start - a.start)) {
    synced = synced.slice(0, edit.start) + edit.text + synced.slice(edit.end);
  }
  return synced;
};

const yamlFiles = (dir: string): string[] =>
  readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    const path = join(dir, entry.name);
    if (entry.isDirectory()) {
      return yamlFiles(path);
    }
    return entry.name.endsWith(".yml") ? [path] : [];
  });

/**
 * Syncs every pipeline file under `pipelinesDir` but those in pull-request/, whose generator derives their part lists;
 * returns the files that were (or, with write false, would be) changed.
 */
export const syncPipelines = (
  pipelinesDir: string = DEFAULT_PIPELINES_DIR,
  testPartsDir: string = DEFAULT_TEST_PARTS_DIR,
  write = true,
): string[] => {
  const counts = readPartCounts(testPartsDir);
  const changed: string[] = [];
  const pullRequestDir = join(pipelinesDir, "pull-request");
  for (const file of yamlFiles(pipelinesDir).sort()) {
    if (file.startsWith(`${pullRequestDir}/`)) {
      continue;
    }
    const text = readFileSync(file, "utf-8");
    const synced = syncPipelineText(text, counts, file);
    if (synced !== text) {
      changed.push(file);
      if (write) {
        writeFileSync(file, synced);
      }
    }
  }
  return changed;
};

if (import.meta.main) {
  const check = process.argv.includes("--check");
  const changed = syncPipelines(DEFAULT_PIPELINES_DIR, DEFAULT_TEST_PARTS_DIR, !check);
  for (const file of changed) {
    console.log(`${check ? "out of date" : "updated"}: ${relative(PROJECT_ROOT, file)}`);
  }
  if (check && changed.length > 0) {
    console.log("Run: node .buildkite/scripts/ci-parts/sync-pipelines.ts");
    process.exit(1);
  }
}
