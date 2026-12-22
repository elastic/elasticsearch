import { spawnSync } from "child_process";
import { mkdtempSync, symlinkSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, resolve } from "path";
import { describe, expect, test } from "vitest";

const SCRIPT = resolve(import.meta.dirname, "spot-recommendations.sh");
const DEFAULT_ZONES = "asia-south2-a,asia-south2-b,asia-south2-c,us-east1-c,us-west1-b,us-west1-c";

const which = (cmd: string) => spawnSync("bash", ["-c", `command -v ${cmd}`], { encoding: "utf8" }).stdout.trim();

const shape = (machineType: string, zones: string[], extra: object = {}) => ({
  shape: "ignored",
  singleFamily: { status: "ok", family: machineType.split("-")[0], machineType, diskType: "hyperdisk-balanced", zones, ...extra },
});

const file = (shapes: object) => JSON.stringify({ version: 1, shapes });

// Sources the script the way hooks/pre-command does (set -euo pipefail) and returns the GCP_SPOT_* vars it set.
const run = (contents: string | null, env: Record<string, string> = {}, path = process.env.PATH ?? "") => {
  const dir = mkdtempSync(join(tmpdir(), "spot-rec-"));
  const json = join(dir, "recommendations.json");
  if (contents !== null) {
    writeFileSync(json, contents);
  }
  const result = spawnSync(
    which("bash"),
    ["-c", `set -euo pipefail; source "${SCRIPT}"; env | grep '^GCP_SPOT_[0-9]' | sort`],
    { encoding: "utf8", env: { PATH: path, GCP_SPOT_RECOMMENDATIONS_URL: `file://${json}`, ...env } },
  );
  expect(result.status).toBe(0);
  const vars = Object.fromEntries(result.stdout.trim().split("\n").map((l) => l.split(/=(.*)/s).slice(0, 2)));
  return { vars, stderr: result.stderr };
};

const set = (machineType: string, diskType: string, zones: string) => ({ machineType, diskType, zones });
const size = (vars: Record<string, string>, n: number) =>
  set(vars[`GCP_SPOT_${n}_MACHINE_TYPE`], vars[`GCP_SPOT_${n}_DISK_TYPE`], vars[`GCP_SPOT_${n}_ZONES`]);
const defaults = (n: number) => set(`n4d-standard-${n}`, "hyperdisk-balanced", DEFAULT_ZONES);

describe("spot-recommendations.sh", () => {
  test("uses each shape's singleFamily recommendation", () => {
    const { vars, stderr } = run(
      file({
        "n4-standard-8": shape("c3d-standard-8", ["us-east1-c"]),
        "n4-standard-16": shape("n4d-standard-16", ["asia-south2-a", "asia-south2-b"]),
        "n4-standard-32": shape("n4-standard-32", ["us-west1-b"], { diskType: "pd-ssd" }),
      }),
    );
    expect(size(vars, 8)).toEqual(set("c3d-standard-8", "hyperdisk-balanced", "us-east1-c"));
    expect(size(vars, 16)).toEqual(set("n4d-standard-16", "hyperdisk-balanced", "asia-south2-a,asia-south2-b"));
    expect(size(vars, 32)).toEqual(set("n4-standard-32", "pd-ssd", "us-west1-b"));
    expect(stderr).toBe("");
  });

  test("uses the standard-16 recommendation for size 8 when there is none for standard-8", () => {
    const { vars, stderr } = run(
      file({
        "n4-standard-16": shape("n4d-standard-16", ["asia-south2-a"]),
        "n4-standard-32": shape("n4d-standard-32", ["asia-south2-b"]),
      }),
    );
    expect(size(vars, 8)).toEqual(set("n4d-standard-16", "hyperdisk-balanced", "asia-south2-a"));
    expect(stderr).toContain("no usable n4-standard-8 recommendation, using n4-standard-16's");
    expect(stderr).not.toContain("WARNING");
  });

  test.each([
    ["the file is missing", null, "could not download"],
    ["the file is not JSON", "<html>not found</html>", "could not parse"],
    ["the file has no shapes", JSON.stringify({ version: 1 }), "could not parse"],
  ])("falls back to defaults when %s", (_, contents, warning) => {
    const { vars, stderr } = run(contents);
    for (const n of [8, 16, 32]) {
      expect(size(vars, n)).toEqual(defaults(n));
    }
    expect(stderr).toContain(`WARNING: spot recommendations: ${warning}`);
  });

  test.each([
    ["status is not ok", { status: "insufficient-data" }],
    ["machineType is null", { machineType: null }],
    ["machineType has a space", { machineType: "n4d standard-32" }],
    ["diskType is missing", { diskType: undefined }],
    ["zones is empty", { zones: [] }],
    ["zones is a string", { zones: "asia-south2-a" }],
    ["a zone is malformed", { zones: ["asia-south2-a", "asia south2"] }],
    ["a zone is not a string", { zones: ["asia-south2-a", 7] }],
  ])("falls back to defaults for one shape when its %s", (_, override) => {
    const { vars, stderr } = run(
      file({
        "n4-standard-16": shape("n4d-standard-16", ["asia-south2-a"]),
        "n4-standard-32": shape("n4d-standard-32", ["asia-south2-b"], override),
      }),
    );
    expect(size(vars, 16)).toEqual(set("n4d-standard-16", "hyperdisk-balanced", "asia-south2-a"));
    expect(size(vars, 32)).toEqual(defaults(32));
    expect(stderr).toContain("WARNING: spot recommendations: no usable n4-standard-32 recommendation, using defaults");
  });

  test("uses static defaults for size 8 when standard-16 also falls back", () => {
    const { vars } = run(file({ "n4-standard-32": shape("n4d-standard-32", ["asia-south2-b"]) }));
    expect(size(vars, 8)).toEqual(defaults(8));
    expect(size(vars, 16)).toEqual(defaults(16));
  });

  test("keeps values already set in the environment", () => {
    const { vars } = run(file({ "n4-standard-16": shape("n4d-standard-16", ["asia-south2-a"]) }), {
      GCP_SPOT_16_ZONES: "us-east1-c",
    });
    expect(size(vars, 16)).toEqual(set("n4d-standard-16", "hyperdisk-balanced", "us-east1-c"));
  });

  test("falls back to defaults when jq is not installed", () => {
    const bin = mkdtempSync(join(tmpdir(), "spot-rec-bin-"));
    for (const cmd of ["curl", "env", "grep", "sort"]) {
      symlinkSync(which(cmd), join(bin, cmd));
    }
    const { vars, stderr } = run(file({ "n4-standard-16": shape("c3d-standard-16", ["us-east1-c"]) }), {}, bin);
    expect(size(vars, 16)).toEqual(defaults(16));
    expect(stderr).toContain("WARNING: spot recommendations: jq not found, using defaults");
  });
});
