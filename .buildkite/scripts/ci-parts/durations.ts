// Turns duration rows exported from the CI stats cluster into a .ci/test-parts durations.json, the input of the
// CI part planner (`./gradlew generateCiPartAssignment` and friends). Everything here is pure, so it is tested
// without the cluster. The file holds only measured values.

export const TEST_TASK_TYPES = new Set([
  "org.gradle.api.tasks.testing.Test",
  "org.elasticsearch.gradle.testclusters.StandaloneRestIntegTestTask",
  "org.elasticsearch.gradle.internal.test.RestIntegTestTask",
]);

/**
 * Non-test tasks that are not a project's own work: every part that runs one of the project's test tasks runs these
 * too (they are prerequisites of the tests), so charging them to the project's home part would count them twice.
 */
export const SHARED_PREREQUISITE_TYPES = new Set([
  "org.gradle.api.tasks.compile.JavaCompile",
  "org.gradle.api.tasks.compile.GroovyCompile",
  "org.gradle.api.tasks.bundling.Jar",
  "org.gradle.language.jvm.tasks.ProcessResources",
]);

/** Stands for the BWC version in the BWC suite's assignment keys, as in CiPartsPlugin: `:qa:rolling-upgrade:v{V}#bwcTest`. */
export const VERSION_PLACEHOLDER = "{V}";

const VERSIONED_PATH = /:v(\d+\.\d+\.\d+)#/;

/** The assignment key of a BWC test task path: its version replaced by VERSION_PLACEHOLDER. Other paths stay as they are. */
export const versionKey = (taskPath: string): string => taskPath.replace(VERSIONED_PATH, `:v${VERSION_PLACEHOLDER}#`);

/** Which projects' non-test work a suite's parts run. */
export type ProjectWork = "all" | "withTests" | "none";

/** Median executed duration (ms) of one Gradle task path in the suite's jobs. */
export interface TaskRow {
  path: string;
  type: string;
  p50Ms: number;
}

export interface Durations {
  source: string;
  tests: Record<string, number>;
  projects: Record<string, number>;
}

export const median = (values: number[]): number => {
  if (values.length === 0) {
    throw new Error("median of no values");
  }
  const sorted = [...values].sort((a, b) => a - b);
  const mid = Math.floor(sorted.length / 2);
  return sorted.length % 2 === 1 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
};

export const projectOf = (taskPath: string): string => {
  const i = taskPath.lastIndexOf(":");
  return i <= 0 ? ":" : taskPath.substring(0, i);
};

const sortedRecord = <T>(entries: Iterable<[string, T]>): Record<string, T> =>
  Object.fromEntries([...entries].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));

/** Median duration (s) of each test task. */
export const testSeconds = (rows: TaskRow[]): Map<string, number> => {
  const tests = new Map<string, number>();
  for (const row of rows) {
    if (TEST_TASK_TYPES.has(row.type)) {
      tests.set(row.path, row.p50Ms / 1000);
    }
  }
  return tests;
};

/**
 * Summed median duration (s) of each project's own non-test work. `withTests` keeps only projects that have a test
 * task in the suite, for suites whose jobs also run other projects' tasks that the suite's parts do not own.
 */
export const projectSeconds = (rows: TaskRow[], mode: ProjectWork, tests: Map<string, number>): Map<string, number> => {
  const projects = new Map<string, number>();
  if (mode === "none") {
    return projects;
  }
  const withTests = new Set([...tests.keys()].map(projectOf));
  for (const row of rows) {
    if (TEST_TASK_TYPES.has(row.type) || SHARED_PREREQUISITE_TYPES.has(row.type)) {
      continue;
    }
    const project = projectOf(row.path);
    if (mode === "withTests" && !withTests.has(project)) {
      continue;
    }
    projects.set(project, (projects.get(project) ?? 0) + row.p50Ms / 1000);
  }
  return projects;
};

export interface DurationInputs {
  source: string;
  projectWork: ProjectWork;
  taskRows: TaskRow[];
}

export const buildDurations = (inputs: DurationInputs): Durations => {
  const tests = testSeconds(inputs.taskRows);
  const round = (m: Map<string, number>): Record<string, number> => sortedRecord([...m].map(([k, v]): [string, number] => [k, Math.round(v)]));
  return {
    source: inputs.source,
    tests: round(tests),
    projects: round(projectSeconds(inputs.taskRows, inputs.projectWork, tests)),
  };
};

// One assignment serves every BWC version (CiPartsPlugin's BWC suite), so the BWC suite's rows are folded by key before
// anything else sees them. The slowest version's duration is kept rather than a mix, so the plan fits every version.
// Keeping the slowest version's duration per key is conservative: it can overstate any single version's load, so plans
// are pessimistic for the faster versions.

const foldByKey = <T>(rows: T[], keyOf: (row: T) => string, ms: (row: T) => number, rekey: (row: T) => T): T[] => {
  const folded = new Map<string, T>();
  for (const row of rows) {
    const key = keyOf(row);
    const current = folded.get(key);
    if (current === undefined || ms(row) > ms(current)) {
      folded.set(key, rekey(row));
    }
  }
  return [...folded.values()];
};

/** One task row per key and type, the slowest version's. */
export const versionedTaskRows = (rows: TaskRow[]): TaskRow[] =>
  foldByKey(
    rows,
    (r) => JSON.stringify([versionKey(r.path), r.type]),
    (r) => r.p50Ms,
    (r) => ({ ...r, path: versionKey(r.path) })
  );

/** Same layout as the checked-in files, so refreshes produce small diffs. */
export const formatDurations = (durations: Durations): string => JSON.stringify(durations, null, 1) + "\n";
