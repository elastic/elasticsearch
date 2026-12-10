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

/** Same as CiHeavyTestThrottle#isHeavy: test tasks that start clusters (REST, cluster, spec and BWC tests). */
export const isClusterTest = (taskPath: string): boolean => {
  const name = taskPath.substring(taskPath.lastIndexOf(":") + 1);
  return (
    /^v(\d+\.\d+\.\d+|\{V\})#/.test(name) ||
    name.includes("RestTest") ||
    name.includes("RestCompatTest") ||
    name.includes("ClusterTest") ||
    name.startsWith("csvSpecTests") ||
    name === "integTest" ||
    name === "bcUpgradeTest"
  );
};

/**
 * Whether a task's fixed cost can be measured as its duration minus its test classes' durations: only in tasks that
 * can run their classes one after another in one test JVM, which cluster tests do. internalClusterTest and unit test
 * tasks run classes in several JVMs at once, so the difference means nothing there.
 */
export const measuresFixedCost = (taskPath: string): boolean => isClusterTest(taskPath) && !taskPath.endsWith(":internalClusterTest");

/** A fixed cost needs at least this many executions with class durations, or none is written. */
export const MIN_OVERHEAD_SAMPLES = 3;

/** Which projects' non-test work a suite's parts run. */
export type ProjectWork = "all" | "withTests" | "none";

/** Median executed duration (ms) of one Gradle task path in the suite's jobs. */
export interface TaskRow {
  path: string;
  type: string;
  p50Ms: number;
}

/** The executed duration (ms) of one test task in one job, null when it did not run there. */
export interface ExecutionRow {
  path: string;
  jobId: string;
  executedMs: number | null;
}

/** The summed duration (ms) of a task's test classes in one job. */
export interface JobItemSum {
  task: string;
  jobId: string;
  ms: number;
}

/**
 * The test classes a test task ran over the selected jobs: their summed duration and how many there were, and in how
 * many builds the task ran. Each class runs in a test JVM (fork) that holds a Gradle worker lease, so a build's summed
 * class time is the lease time of one execution of the whole task, however it was forked.
 */
export interface LeaseRow {
  task: string;
  ms: number;
  builds: number;
  classes: number;
}

export interface Durations {
  source: string;
  tests: Record<string, number>;
  projects: Record<string, number>;
  /** Measured fixed cost (s) of one execution of cluster test tasks, for the planner's lease model; only when exported. */
  overheads?: Record<string, number>;
  /** Lease time (s) of one execution of each test task, for the planner's lease model; only when exported. */
  leases?: Record<string, number>;
  /** Number of test classes of each test task, the most forks it can use; only when exported. */
  classes?: Record<string, number>;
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

/**
 * The fixed cost (s) of one execution of each task: the median, over jobs where both are known, of the task's
 * duration minus the summed duration of the test classes it ran (test JVM, cluster start, suite setup outside the
 * classes). Only measured where it means that (measuresFixedCost), in jobs where the classes took less than the task,
 * which they do not when they ran in several forks at once, and with at least MIN_OVERHEAD_SAMPLES executions.
 */
export const overheadSeconds = (executions: ExecutionRow[], itemSums: JobItemSum[]): Map<string, number> => {
  const sums = new Map(itemSums.map((s) => [JSON.stringify([s.task, s.jobId]), s.ms]));
  const samples = new Map<string, number[]>();
  for (const e of executions) {
    const itemMs = sums.get(JSON.stringify([e.path, e.jobId]));
    if (!measuresFixedCost(e.path) || e.executedMs === null || itemMs === undefined || itemMs <= 0 || e.executedMs <= itemMs) {
      continue;
    }
    samples.set(e.path, [...(samples.get(e.path) ?? []), e.executedMs - itemMs]);
  }
  const overheads = new Map<string, number>();
  for (const [task, values] of samples) {
    if (values.length >= MIN_OVERHEAD_SAMPLES) {
      overheads.set(task, median(values) / 1000);
    }
  }
  return overheads;
};

/** Lease time (s) per build of each test task, and its class count. */
export const leaseSeconds = (rows: LeaseRow[]): { leases: Map<string, number>; classes: Map<string, number> } => {
  const leases = new Map<string, number>();
  const classes = new Map<string, number>();
  for (const row of rows) {
    if (row.builds > 0) {
      leases.set(row.task, row.ms / row.builds / 1000);
      classes.set(row.task, row.classes);
    }
  }
  return { leases, classes };
};

export interface DurationInputs {
  source: string;
  projectWork: ProjectWork;
  taskRows: TaskRow[];
  /** The lease model's measurements; leaves `overheads`, `leases` and `classes` out when absent. */
  lease?: {
    /** Executions of the cluster test tasks, and the summed duration of their classes in the same jobs. */
    executions: ExecutionRow[];
    itemSums: JobItemSum[];
    /** Class time of every test task. */
    leaseRows: LeaseRow[];
  };
}

export const buildDurations = (inputs: DurationInputs): Durations => {
  const tests = testSeconds(inputs.taskRows);
  const round = (m: Map<string, number>): Record<string, number> => sortedRecord([...m].map(([k, v]): [string, number] => [k, Math.round(v)]));
  const exported = (m: Map<string, number>): Record<string, number> => round(new Map([...m].filter(([task]) => tests.has(task))));
  const durations: Durations = {
    source: inputs.source,
    tests: round(tests),
    projects: round(projectSeconds(inputs.taskRows, inputs.projectWork, tests)),
  };
  if (inputs.lease !== undefined) {
    const { leases, classes } = leaseSeconds(inputs.lease.leaseRows);
    durations.overheads = exported(overheadSeconds(inputs.lease.executions, inputs.lease.itemSums));
    durations.leases = exported(leases);
    durations.classes = exported(classes);
  }
  return durations;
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

// Executions and class sums stay one row per job, so a BWC task's fixed cost is the median over every version's jobs.
export const versionedExecutions = (rows: ExecutionRow[]): ExecutionRow[] => rows.map((r) => ({ ...r, path: versionKey(r.path) }));

export const versionedItemSums = (rows: JobItemSum[]): JobItemSum[] => rows.map((r) => ({ ...r, task: versionKey(r.task) }));

/** One lease row per key, the slowest version's, for the BWC suite. */
export const versionedLeaseRows = (rows: LeaseRow[]): LeaseRow[] =>
  foldByKey(
    rows,
    (r) => versionKey(r.task),
    (r) => (r.builds > 0 ? r.ms / r.builds : 0),
    (r) => ({ ...r, task: versionKey(r.task) })
  );

/** Same layout as the checked-in files, so refreshes produce small diffs. */
export const formatDurations = (durations: Durations): string => JSON.stringify(durations, null, 1) + "\n";
