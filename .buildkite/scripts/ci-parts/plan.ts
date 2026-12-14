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

/** Median executed duration (ms) of one Gradle task path in the part jobs. */
export interface TaskRow {
  path: string;
  type: string;
  p50Ms: number;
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
 * Duration (s) of each of a suite's tasks. A task path can come with more than one type (REST test tasks show up as
 * both `Test` and their own class over the window); it counts once, at its longest median.
 */
export const taskSeconds = (rows: TaskRow[], selection: TaskSelection): Map<string, number> => {
  const tasks = new Map<string, number>();
  for (const row of rows) {
    const wanted = selection.testsOnly ? TEST_TASK_TYPES.has(row.type) : !SHARED_PREREQUISITE_TYPES.has(row.type);
    if (wanted) {
      const path = selection.foldVersions ? row.path.replace(VERSION_PREFIX, ":") : row.path;
      tasks.set(path, Math.max(tasks.get(path) ?? 0, row.p50Ms / 1000));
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
