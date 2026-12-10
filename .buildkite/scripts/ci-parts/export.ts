import { writeFileSync } from "fs";
import { resolve } from "path";
import { parseArgs } from "util";

import { buildAssignment, formatAssignment } from "./plan.ts";
import { fetchClient, taskRows, type JobSelection } from "./stats.ts";

// Regenerates .ci/test-parts/assignment.json from the last --days of pull request part jobs. Needs CI_STATS_URL and
// CI_STATS_API_KEY (a read-only key for the CI stats cluster's gradle-tasks index).
//
//   node .buildkite/scripts/ci-parts/export.ts [--parts 10] [--workers 13] [--days 14] [--builds 210246,210385]
//
// --builds reads only those pull request builds (within --days), for example builds of a pull request that changes
// the part layout. --workers is how many tasks a part job runs at once, calibrated from part jobs (16 Gradle workers,
// not all of them busy).

const PROJECT_ROOT = resolve(import.meta.dirname, "..", "..", "..");
const JOB_NAME = "part-[0-9]+";

const { values } = parseArgs({
  options: {
    parts: { type: "string", default: "10" },
    workers: { type: "string", default: "13" },
    days: { type: "string", default: "14" },
    builds: { type: "string" },
  },
});

const env = (name: string): string => {
  const value = process.env[name];
  if (!value) {
    throw new Error(`${name} is not set`);
  }
  return value;
};

const builds = values.builds?.split(",").map((b) => b.trim()).filter((b) => b.length > 0);
const jobs: JobSelection = { jobName: JOB_NAME, days: Number(values.days), ...(builds ? { builds } : {}) };
const rows = await taskRows(fetchClient(env("CI_STATS_URL"), env("CI_STATS_API_KEY")), jobs);

const today = new Date().toISOString().substring(0, 10);
const source =
  `median executed task durations in elasticsearch-pull-request jobs matching '${JOB_NAME}' of PRs against main, ` +
  (builds ? `builds ${builds.join(", ")}` : `${jobs.days} days to ${today}`) +
  ", retried jobs left out";
const assignment = buildAssignment(rows, Number(values.parts), Number(values.workers), source);
const out = resolve(PROJECT_ROOT, ".ci", "test-parts", "assignment.json");
writeFileSync(out, formatAssignment(assignment));
console.log(`Wrote ${out}: ${Object.keys(assignment.projects).length} projects from ${rows.length} task paths`);
console.log(`Estimated minutes per part: ${assignment.estimatedMinutes.join(", ")}`);
