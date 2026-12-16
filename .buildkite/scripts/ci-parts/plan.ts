// Turns task durations exported from the CI stats cluster into a .ci/test-parts assignment, which build.gradle reads
// to decide which part task runs each project's share of a suite. Everything here is pure, so it is tested without
// the cluster.

export const TEST_TASK_TYPES = new Set([
  "org.gradle.api.tasks.testing.Test",
  "org.elasticsearch.gradle.testclusters.StandaloneRestIntegTestTask",
  "org.elasticsearch.gradle.internal.test.RestIntegTestTask",
]);

/**
 * Tasks that are not a project's own work: every part that runs a task of the project runs these too (they are
 * prerequisites, often of other projects' tests), so charging them to the project's part would count them twice.
 */
export const SHARED_PREREQUISITE_TYPES = new Set([
  "org.gradle.api.tasks.compile.JavaCompile",
  "org.gradle.api.tasks.compile.GroovyCompile",
  "org.gradle.api.tasks.bundling.Jar",
  "org.gradle.language.jvm.tasks.ProcessResources",
]);

/** Median executed duration (ms) of one Gradle task path and type in the part jobs, and how many runs it is from. */
export interface TaskRow {
  path: string;
  type: string;
  p50Ms: number;
  runs: number;
}

/** Which of the jobs' tasks are the suite's own work. */
export interface TaskSelection {
  /**
   * Only test tasks: the BWC and upgrade jobs also build the distributions they test against, in every part, so
   * only their test tasks are split.
   */
  testsOnly: boolean;
  /** Fold `v<version>#` task names of the BWC jobs to one task, at its slowest version. */
  foldVersions: boolean;
}

/** A project's work in a suite's parts: all of its tasks, and its longest single task. */
export interface ProjectWork {
  total: number;
  longest: number;
}

export interface Assignment {
  comment: string;
  source: string;
  parts: number;
  workers: number;
  /** Modeled minutes of each part, for reviewing a regenerated assignment. */
  estimatedMinutes: number[];
  projects: Record<string, number>;
}

export const projectOf = (taskPath: string): string => {
  const i = taskPath.lastIndexOf(":");
  return i <= 0 ? ":" : taskPath.substring(0, i);
};

const VERSION_PREFIX = /:v\d+\.\d+\.\d+#/;

/**
 * Rows of a task with fewer runs than this share of its busiest row are left out. PR branches not merged with main for
 * a while still run old variants of a task, under a task type main no longer uses or for a BWC version main no longer
 * tests, and a handful of such runs must not set the task's duration.
 */
export const MIN_RUN_SHARE = 0.25;

/**
 * Duration (s) of each of a suite's tasks. A task can come in more than one row: REST test tasks show up as both
 * `Test` and their own class over the window, and BWC tasks once per version when folded. Of the rows with at least
 * MIN_RUN_SHARE of the busiest row's runs, the task counts once, at the longest median.
 */
export const taskSeconds = (rows: TaskRow[], selection: TaskSelection): Map<string, number> => {
  const wanted = rows.flatMap((row) => {
    const keep = selection.testsOnly ? TEST_TASK_TYPES.has(row.type) : !SHARED_PREREQUISITE_TYPES.has(row.type);
    return keep ? [{ task: selection.foldVersions ? row.path.replace(VERSION_PREFIX, ":") : row.path, row }] : [];
  });
  const busiest = new Map<string, number>();
  for (const { task, row } of wanted) {
    busiest.set(task, Math.max(busiest.get(task) ?? 0, row.runs));
  }
  const tasks = new Map<string, number>();
  for (const { task, row } of wanted) {
    if (row.runs >= MIN_RUN_SHARE * (busiest.get(task) ?? 0)) {
      tasks.set(task, Math.max(tasks.get(task) ?? 0, row.p50Ms / 1000));
    }
  }
  return tasks;
};

export const projectWork = (tasks: Map<string, number>): Map<string, ProjectWork> => {
  const projects = new Map<string, ProjectWork>();
  for (const [path, seconds] of tasks) {
    const project = projectOf(path);
    const work = projects.get(project) ?? { total: 0, longest: 0 };
    projects.set(project, { total: work.total + seconds, longest: Math.max(work.longest, seconds) });
  }
  return projects;
};

/**
 * Places projects longest first on the part where they make the slowest part least slow, and among those on the part
 * with the least work, so parts that wait on one long task still get their share of the small projects. With the
 * configuration cache Gradle runs a project's tasks side by side, so a part takes at least its longest task, and
 * otherwise its total work spread over `workers` tasks at a time.
 */
export const plan = (work: Map<string, ProjectWork>, parts: number, workers: number): { projects: Map<string, number>; estimatedSeconds: number[] } => {
  if (work.size < parts) {
    throw new Error(`${work.size} projects cannot fill ${parts} parts`);
  }
  const total = new Array<number>(parts).fill(0);
  const longest = new Array<number>(parts).fill(0);
  const count = new Array<number>(parts).fill(0);
  const finish = (part: number, add: ProjectWork = { total: 0, longest: 0 }): number =>
    Math.max(longest[part], add.longest, (total[part] + add.total) / workers);
  const projects = new Map<string, number>();
  const ordered = [...work].sort(([a, x], [b, y]) => y.total - x.total || (a < b ? -1 : 1));
  let slowest = 0;
  for (const [project, w] of ordered) {
    let best = 0;
    for (let part = 1; part < parts; part++) {
      const d = Math.max(slowest, finish(part, w)) - Math.max(slowest, finish(best, w));
      // ties go to the part with less work, then fewer projects, so projects without durations still fill every part
      const tie = d === 0 && (total[part] < total[best] || (total[part] === total[best] && count[part] < count[best]));
      if (d < 0 || tie) {
        best = part;
      }
    }
    total[best] += w.total;
    longest[best] = Math.max(longest[best], w.longest);
    count[best]++;
    slowest = Math.max(slowest, finish(best));
    projects.set(project, best + 1);
  }
  // a part no project lands on would have no part task at all, and its job would fail
  const used = new Set(projects.values());
  for (let part = 1; part <= parts; part++) {
    if (!used.has(part)) {
      throw new Error(`part ${part} got no projects`);
    }
  }
  return { projects, estimatedSeconds: total.map((_, part) => finish(part)) };
};

/** The part counts a suite may use: fewer parts save agents, more can only help while the slowest part has room. */
export interface PartCountRule {
  min: number;
  max: number;
}

/** A slowest part this close to the best any count reaches is as good: more parts would not be worth their agents. */
export const FLOOR_TOLERANCE_SECONDS = 60;

/** A checked-in part count is replaced by a faster one only when the slowest part gets at least this much faster. */
export const MIN_IMPROVEMENT_SECONDS = 120;

export interface PartCountChoice {
  parts: number;
  /** The checked-in part count, if any. */
  previousParts?: number;
  /** The suite's longest single task: no part count makes the slowest part faster than this. */
  floorSeconds: number;
  /** The slowest part's estimate for every count tried. */
  slowestSeconds: Map<number, number>;
  /** Why this count, for the refresh's pull request. */
  reason: string;
}

const minutes = (seconds: number): string => `${Math.round(seconds / 6) / 10} min`;

/**
 * Picks a suite's part count. Every part runs a job per variant (and per BWC version), so the target is the smallest
 * count whose slowest part is within FLOOR_TOLERANCE_SECONDS of the best any allowed count reaches: the floor, the
 * suite's longest task, whenever some count gets there. Against the checked-in count `current` this is damped so
 * weekly noise doesn't flip the count back and forth: it changes only for a slowest part at least
 * MIN_IMPROVEMENT_SECONDS faster, or for fewer parts whose slowest part is as good. `override` (export's --parts) wins.
 */
export const choosePartCount = (
  work: Map<string, ProjectWork>,
  workers: number,
  rule: PartCountRule,
  { current, override }: { current?: number; override?: number } = {}
): PartCountChoice => {
  const floorSeconds = Math.max(0, ...[...work.values()].map((w) => w.longest));
  const slowestSeconds = new Map<number, number>();
  const counts = new Set([...Array.from({ length: rule.max - rule.min + 1 }, (_, i) => rule.min + i), ...(current ? [current] : [])]);
  for (const n of [...counts].sort((a, b) => a - b)) {
    if (n >= 1 && n <= work.size) {
      slowestSeconds.set(n, Math.max(...plan(work, n, workers).estimatedSeconds));
    }
  }
  const choice = (parts: number, reason: string): PartCountChoice =>
    override
      ? { parts: override, previousParts: current, floorSeconds, slowestSeconds, reason: `--parts ${override}; the rule: ${reason}` }
      : { parts, previousParts: current, floorSeconds, slowestSeconds, reason };
  const allowed = [...slowestSeconds].filter(([n]) => n >= rule.min && n <= rule.max);
  if (allowed.length === 0) {
    throw new Error(`${work.size} projects cannot fill ${rule.min} parts`);
  }
  const best = Math.min(...allowed.map(([, s]) => s));
  const [target, targetSeconds] = allowed.find(([, s]) => s <= best + FLOOR_TOLERANCE_SECONDS)!;
  const fewest = target === rule.min ? `the suite's minimum (${rule.min})` : "the fewest";
  const why = `${fewest} with the slowest part within a minute of the best (${minutes(targetSeconds)}; longest task ${minutes(floorSeconds)})`;
  const targetReason = `${target} parts: ${why}`;
  const currentSeconds = current === undefined ? undefined : slowestSeconds.get(current);
  if (current === undefined || currentSeconds === undefined || current < rule.min || current > rule.max) {
    return choice(target, targetReason);
  }
  if (target === current) {
    return choice(current, `keeps ${current} parts: ${why}`);
  }
  if (targetSeconds <= currentSeconds - MIN_IMPROVEMENT_SECONDS) {
    return choice(target, `${targetReason}, ${minutes(currentSeconds - targetSeconds)} faster than ${current} parts`);
  }
  if (target < current && targetSeconds <= currentSeconds + FLOOR_TOLERANCE_SECONDS) {
    return choice(target, `${targetReason}, as fast as ${current} parts (${minutes(currentSeconds)}) with fewer jobs`);
  }
  return choice(
    current,
    `keeps ${current} parts (${minutes(currentSeconds)}): ${target} parts (${minutes(targetSeconds)}) are not at least 2 min faster`
  );
};

export interface AssignmentInputs {
  rows: TaskRow[];
  selection: TaskSelection;
  parts: number;
  workers: number;
  source: string;
}

export const buildAssignment = (inputs: AssignmentInputs): Assignment => {
  const { projects, estimatedSeconds } = plan(projectWork(taskSeconds(inputs.rows, inputs.selection)), inputs.parts, inputs.workers);
  return {
    comment: "Generated by .buildkite/scripts/ci-parts/export.ts, see .ci/test-parts/README.md. Do not edit.",
    source: inputs.source,
    parts: inputs.parts,
    workers: inputs.workers,
    estimatedMinutes: estimatedSeconds.map((s) => Math.round(s / 6) / 10),
    projects: Object.fromEntries([...projects].sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))),
  };
};

/** One project per line, so refreshes produce small diffs. */
export const formatAssignment = (assignment: Assignment): string => JSON.stringify(assignment, null, 1) + "\n";
