import { writeFileSync } from "fs";
import { resolve } from "path";
import { parseArgs } from "util";

import {
  buildDurations,
  formatDurations,
  measuresFixedCost,
  testSeconds,
  versionedExecutions,
  versionedItemSums,
  versionedLeaseRows,
  versionedTaskRows,
  versionKey,
} from "./durations.ts";
import { executionRows, fetchClient, jobItemSums, leaseRows, taskRows, type JobSelection } from "./stats.ts";
import { SUITES } from "./suites.ts";

// Writes a suite's .ci/test-parts durations.json from the last --days of its pull request CI jobs, for the CI part
// planner to turn into an assignment. Needs CI_STATS_URL and CI_STATS_API_KEY (a read-only key for the CI stats
// cluster's gradle-tasks and gradle-tests indices).
//
//   node .buildkite/scripts/ci-parts/export.ts --suite check|bc-upgrade|esql-release|bwc [--days 14] [--builds 197107,197162]
//
// --builds reads only those pull request builds (within --days), for when main doesn't run the part layout being
// planned yet, for example from builds of a pull request that changes it.
//
// The suites are listed in suites.ts. Then regenerate the assignment: ./gradlew generateCiPartAssignment
// (generateBcUpgradeTestPartAssignment, generateEsqlReleaseTestPartAssignment, generateBwcTestPartAssignment).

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

const dir = resolve(PROJECT_ROOT, suite.dir);
const builds = values.builds?.split(",").map((b) => b.trim()).filter((b) => b.length > 0);
const jobs: JobSelection = { jobName: suite.jobName, days: Number(values.days), ...(builds ? { builds } : {}) };
const client = fetchClient(env("CI_STATS_URL"), env("CI_STATS_API_KEY"));

const rawTasks = await taskRows(client, jobs);
const tasks = suite.versioned ? versionedTaskRows(rawTasks) : rawTasks;

// the stats hold real task paths; for the BWC suite, a key stands for one path per version
const keyOf = suite.versioned ? versionKey : (path: string): string => path;
const pathsOf = (keys: string[]): string[] => {
  const wanted = new Set(keys);
  return [...new Set(rawTasks.map((t) => t.path))].filter((path) => wanted.has(keyOf(path)));
};
// the planner's lease model balances lease time, so every test task needs it; fixed costs only mean something for
// cluster tests (measuresFixedCost)
const testTasks = [...testSeconds(tasks).keys()];
const clusterTasks = testTasks.filter(measuresFixedCost);
const [rawExecutions, rawClassSums, rawLeases] = await Promise.all([
  executionRows(client, jobs, pathsOf(clusterTasks)),
  jobItemSums(client, jobs, pathsOf(clusterTasks)),
  leaseRows(client, jobs, pathsOf(testTasks)),
]);

const today = new Date().toISOString().substring(0, 10);
const durations = buildDurations({
  source:
    `median executed duration (s) in elasticsearch-pull-request jobs matching '${suite.jobName}' of PRs against main, ` +
    (builds ? `builds ${builds.join(", ")}` : `${jobs.days} days to ${today}`) +
    (suite.versioned ? ", the slowest BWC version's" : "") +
    `, retried jobs left out; exported by .buildkite/scripts/ci-parts/export.ts`,
  projectWork: suite.projectWork,
  taskRows: tasks,
  lease: {
    executions: suite.versioned ? versionedExecutions(rawExecutions) : rawExecutions,
    itemSums: suite.versioned ? versionedItemSums(rawClassSums) : rawClassSums,
    leaseRows: suite.versioned ? versionedLeaseRows(rawLeases) : rawLeases,
  },
});
const out = resolve(dir, "durations.json");
writeFileSync(out, formatDurations(durations));
console.log(
  `Wrote ${out}: ${Object.keys(durations.tests).length} test tasks, ${Object.keys(durations.projects).length} projects, ` +
    `${Object.keys(durations.overheads ?? {}).length} measured fixed costs, lease times for ${Object.keys(durations.leases ?? {}).length} tasks ` +
    `(from ${rawTasks.length} task paths)`
);
