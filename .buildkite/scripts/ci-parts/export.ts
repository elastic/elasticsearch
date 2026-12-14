import { writeFileSync } from "fs";
import { resolve } from "path";
import { parseArgs } from "util";

import { buildAssignment, formatAssignment, type TaskSelection } from "./plan.ts";
import { fetchClient, taskRows, type JobSelection } from "./stats.ts";

// Regenerates a suite's .ci/test-parts/<suite>.json from the last --days of its pull request part jobs. Needs
// CI_STATS_URL and CI_STATS_API_KEY (a read-only key for the CI stats cluster's gradle-tasks index).
//
//   node .buildkite/scripts/ci-parts/export.ts --suite check|bwc|bc-upgrade [--days 14] [--builds 212195,212897]
//
// --builds reads only those pull request builds (within --days), for example builds of a pull request that changes
// how long some tasks take, before main runs that change.

interface Suite {
  /** Buildkite job names of the suite's part jobs (Elasticsearch regexp syntax, matching the whole name). */
  jobName: string;
  parts: number;
  /** How many tasks a part job runs at once: its Gradle workers, not all of them busy. */
  workers: number;
  selection: TaskSelection;
}

const SUITES: Record<string, Suite> = {
  // checkPartN on n4-standard-32 agents (16 Gradle workers)
  check: { jobName: "part-[0-9]+", parts: 10, workers: 13, selection: { testsOnly: false, foldVersions: false } },
  // v<version>#bwcTestPartN on n4-standard-16 agents (8 Gradle workers), one job per version and part; Buildkite's
  // "<version> / Part N / bwc-snapshots" is recorded as "<version>_part_N_bwc-snapshots"
  bwc: { jobName: "[0-9.]+_part_[0-9]+_bwc-snapshots", parts: 6, workers: 7, selection: { testsOnly: true, foldVersions: true } },
  // bcUpgradeTestPartN in the pr-upgrade jobs, on n4-standard-16 agents
  "bc-upgrade": { jobName: "pr-upgrade-part-[0-9]+", parts: 6, workers: 7, selection: { testsOnly: true, foldVersions: false } },
};

const PROJECT_ROOT = resolve(import.meta.dirname, "..", "..", "..");

const { values } = parseArgs({
  options: {
    suite: { type: "string", default: "check" },
    days: { type: "string", default: "14" },
    builds: { type: "string" },
  },
});

const suite = SUITES[values.suite];
if (!suite) {
  throw new Error(`unknown --suite ${values.suite}; one of ${Object.keys(SUITES).join(", ")}`);
}

const env = (name: string): string => {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} is not set`);
  }
  return value;
};

const builds = values.builds?.split(",").map((b) => b.trim()).filter((b) => b.length > 0);
const jobs: JobSelection = { jobName: suite.jobName, days: Number(values.days), ...(builds ? { builds } : {}) };
const rows = await taskRows(fetchClient(env("CI_STATS_URL"), env("CI_STATS_API_KEY")), jobs);

const today = new Date().toISOString().substring(0, 10);
const source =
  `median executed task durations in elasticsearch-pull-request jobs matching '${suite.jobName}' of PRs against main, ` +
  (builds ? `builds ${builds.join(", ")}` : `${jobs.days} days to ${today}`) +
  ", retried jobs left out";
const assignment = buildAssignment({ rows, selection: suite.selection, parts: suite.parts, workers: suite.workers, source });
const out = resolve(PROJECT_ROOT, ".ci", "test-parts", `${values.suite}.json`);
writeFileSync(out, formatAssignment(assignment));
console.log(`Wrote ${out}: ${Object.keys(assignment.projects).length} projects from ${rows.length} task paths`);
console.log(`Estimated minutes per part: ${assignment.estimatedMinutes.join(", ")}`);
