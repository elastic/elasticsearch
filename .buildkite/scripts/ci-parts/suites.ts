import type { ProjectWork } from "./durations.ts";

// The suites export.ts can write durations for, keyed by its --suite argument. Each one is also declared in the ciParts
// block of settings.gradle, which registers its part tasks and generate task; ci-parts.test.ts checks that both list the
// same directories.

export interface Suite {
  /** Directory of the suite's config.json, durations.json and assignment.json, relative to the repository root. */
  dir: string;
  /** Regex of the names of the pull request jobs that run the suite's part tasks. */
  jobName: string;
  projectWork: ProjectWork;
  /** One assignment for every BWC version: task paths are keyed without their version (see durations.ts). */
  versioned?: boolean;
}

export const SUITES: Record<string, Suite> = {
  // checkPartN in the pull request part jobs; arm, fips and windows variants run the same parts on other agents
  check: { dir: ".ci/test-parts", jobName: "part-[0-9]+", projectWork: "all" },
  // bcUpgradeTestPartN only run upgrade tests
  "bc-upgrade": { dir: ".ci/test-parts/bc-upgrade", jobName: "pr-upgrade-part-[0-9]+", projectWork: "none" },
  // the ES|QL release test jobs ("releaseTestCheckEsqlPart1 / release-tests"; job names are stored as lowercase slugs)
  // also run tasks of projects outside the suite, which their parts do not own
  "esql-release": { dir: ".ci/test-parts/esql-release", jobName: "releasetestcheckesql.*_release-tests", projectWork: "withTests" },
  // v<version>#bwcTestPartN in the bwc-snapshots jobs ("9.1.0 / Part 2 / bwc-snapshots", stored as 9.1.0_part_2_bwc-snapshots),
  // one job per part and version; their non-test work is the shared build of the BWC distribution
  bwc: { dir: ".ci/test-parts/bwc", jobName: "[0-9.]+_part_[0-9]+_bwc-snapshots", projectWork: "none", versioned: true },
};
