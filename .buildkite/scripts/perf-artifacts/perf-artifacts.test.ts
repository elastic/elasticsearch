import { spawnSync } from "child_process";
import { resolve } from "path";
import { expect, test } from "vitest";

const ROOT = resolve(import.meta.dirname, "../../..");

test("perf-artifacts generate-steps.sh and build.sh behavior", () => {
  const result = spawnSync("bash", [resolve(ROOT, ".buildkite/scripts/perf-artifacts/perf-artifacts.test.sh")], {
    encoding: "utf8",
  });
  expect(result.stderr).toBe("");
  expect(result.stdout).toContain("All perf-artifacts tests passed");
  expect(result.status).toBe(0);
  // Runs a dozen scenarios, each in its own throwaway git repository.
}, 60_000);
