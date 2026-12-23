import { spawnSync } from "child_process";
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, resolve } from "path";
import { afterEach, describe, expect, test } from "vitest";

const SCRIPT = resolve(import.meta.dirname, "later-branch-bwc.sh");

const runFunction = (call: string, cwd?: string): string => {
  const result = spawnSync("bash", ["-c", `source "${SCRIPT}" && ${call}`], { encoding: "utf8", cwd });
  expect(result.stderr).toBe("");
  expect(result.status).toBe(0);
  return result.stdout;
};

const partsToRun = (part: number, matrixParts: number, laterParts: number): number[] =>
  runFunction(`bwc_parts_to_run ${part} ${matrixParts} ${laterParts}`)
    .split("\n")
    .filter((line) => line !== "")
    .map(Number);

describe("bwc_parts_to_run", () => {
  test("runs the matrix part when both branches have the same count", () => {
    expect(partsToRun(1, 6, 6)).toEqual([1]);
    expect(partsToRun(6, 6, 6)).toEqual([6]);
  });

  test("the last matrix part also runs the later branch's extra parts", () => {
    expect(partsToRun(5, 6, 8)).toEqual([5]);
    expect(partsToRun(6, 6, 8)).toEqual([6, 7, 8]);
  });

  test("parts past the later branch's count run nothing", () => {
    expect(partsToRun(4, 6, 4)).toEqual([4]);
    expect(partsToRun(5, 6, 4)).toEqual([]);
    expect(partsToRun(6, 6, 4)).toEqual([]);
  });

  test("every later-branch part runs exactly once", () => {
    for (const matrixParts of [3, 6, 8]) {
      for (const laterParts of [3, 6, 8]) {
        const run: number[] = [];
        for (let part = 1; part <= matrixParts; part++) {
          run.push(...partsToRun(part, matrixParts, laterParts));
        }
        expect(run).toEqual(Array.from({ length: laterParts }, (_, i) => i + 1));
      }
    }
  });
});

describe("bwc_part_count", () => {
  const dirs: string[] = [];
  afterEach(() => {
    for (const dir of dirs.splice(0)) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  const checkout = (bwcJson?: string): string => {
    const dir = mkdtempSync(join(tmpdir(), "later-branch-bwc-"));
    dirs.push(dir);
    if (bwcJson !== undefined) {
      mkdirSync(join(dir, ".ci/test-parts"), { recursive: true });
      writeFileSync(join(dir, ".ci/test-parts/bwc.json"), bwcJson);
    }
    return dir;
  };

  test("reads the part count from bwc.json", () => {
    const json = JSON.stringify({ comment: "x", parts: 7, workers: 7, projects: { ":a": 1 } }, null, 1);
    expect(runFunction("bwc_part_count", checkout(json))).toBe("7\n");
  });

  test("prints nothing without bwc.json", () => {
    expect(runFunction("bwc_part_count", checkout())).toBe("");
  });
});
