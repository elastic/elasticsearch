import { describe, expect, test } from "vitest";

import {
  buildDurations,
  formatDurations,
  isClusterTest,
  leaseSeconds,
  measuresFixedCost,
  MIN_OVERHEAD_SAMPLES,
  overheadSeconds,
  projectSeconds,
  testSeconds,
  versionedExecutions,
  versionedItemSums,
  versionedLeaseRows,
  versionedTaskRows,
  versionKey,
  type ExecutionRow,
  type TaskRow,
} from "./durations.ts";

const TEST = "org.gradle.api.tasks.testing.Test";
const REST = "org.elasticsearch.gradle.testclusters.StandaloneRestIntegTestTask";
const COMPILE = "org.gradle.api.tasks.compile.JavaCompile";
const OTHER = "de.thetaphi.forbiddenapis.gradle.CheckForbiddenApis";

const execution = (path: string, jobId: string, executedMs: number | null): ExecutionRow => ({ path, jobId, executedMs });

describe("tests and projects", () => {
  const rows: TaskRow[] = [
    { path: ":a:test", type: TEST, p50Ms: 60_000 },
    { path: ":a:javaRestTest", type: REST, p50Ms: 120_000 },
    { path: ":a:compileJava", type: COMPILE, p50Ms: 30_000 },
    { path: ":a:forbiddenApisMain", type: OTHER, p50Ms: 10_000 },
    { path: ":b:forbiddenApisMain", type: OTHER, p50Ms: 5_000 },
  ];

  test("test tasks in seconds", () => {
    expect(testSeconds(rows)).toEqual(new Map([[":a:test", 60], [":a:javaRestTest", 120]]));
  });

  test("project work leaves out the prerequisites every part running the tests pays anyway", () => {
    const tests = testSeconds(rows);
    expect(projectSeconds(rows, "all", tests)).toEqual(new Map([[":a", 10], [":b", 5]]));
    expect(projectSeconds(rows, "withTests", tests)).toEqual(new Map([[":a", 10]]));
    expect(projectSeconds(rows, "none", tests)).toEqual(new Map());
  });
});

describe("durations.json", () => {
  test("measured values only, rounded, in a stable order", () => {
    const durations = buildDurations({
      source: "test",
      projectWork: "all",
      taskRows: [
        { path: ":x:javaRestTest", type: REST, p50Ms: 300_000 },
        { path: ":y:test", type: TEST, p50Ms: 10_400 },
        { path: ":y:forbiddenApisMain", type: OTHER, p50Ms: 2_600 },
      ],
    });
    expect(durations).toEqual({
      source: "test",
      tests: { ":x:javaRestTest": 300, ":y:test": 10 },
      projects: { ":y": 3 },
    });
    expect(formatDurations(durations)).toMatch(/^\{\n "source": "test",\n "tests": \{\n  ":x:javaRestTest": 300,/);
  });
});

describe("fixed cost per execution", () => {
  test("median of the task's duration minus the classes it ran, per job", () => {
    const executions = [execution(":a:javaRestTest", "j1", 100_000), execution(":a:javaRestTest", "j2", 110_000), execution(":a:javaRestTest", "j3", 90_000)];
    const sums = executions.map((e) => ({ task: e.path, jobId: e.jobId, ms: 70_000 }));
    expect(overheadSeconds(executions, sums)).toEqual(new Map([[":a:javaRestTest", 30]]));
  });

  test("only measured for cluster tests that run their classes in one test JVM", () => {
    expect(measuresFixedCost(":a:javaRestTest")).toBe(true);
    expect(measuresFixedCost(":a:yamlRestTest")).toBe(true);
    expect(measuresFixedCost(":x:qa:single-node:csvSpecTests")).toBe(true);
    expect(measuresFixedCost(":a:internalClusterTest")).toBe(false);
    expect(measuresFixedCost(":a:test")).toBe(false);
    expect(isClusterTest(":a:internalClusterTest")).toBe(true);
    const unit = [execution(":a:test", "j1", 100_000), execution(":a:test", "j2", 100_000), execution(":a:test", "j3", 100_000)];
    expect(overheadSeconds(unit, unit.map((e) => ({ task: e.path, jobId: e.jobId, ms: 50_000 }))).has(":a:test")).toBe(false);
  });

  test("classes that overlap, tasks that did not run and too few samples give no measurement", () => {
    const executions = [1, 2, 3].map((j) => execution(":a:javaRestTest", `j${j}`, 100_000));
    expect(overheadSeconds(executions, executions.map((e) => ({ task: e.path, jobId: e.jobId, ms: 300_000 }))).has(":a:javaRestTest")).toBe(false);
    const few = executions.slice(0, MIN_OVERHEAD_SAMPLES - 1);
    expect(overheadSeconds(few, few.map((e) => ({ task: e.path, jobId: e.jobId, ms: 50_000 }))).has(":a:javaRestTest")).toBe(false);
    const cached = [...few, execution(":a:javaRestTest", "j3", null)];
    expect(overheadSeconds(cached, cached.map((e) => ({ task: e.path, jobId: e.jobId, ms: 50_000 }))).has(":a:javaRestTest")).toBe(false);
  });
});

describe("lease times", () => {
  test("are a task's class time per build, with its class count", () => {
    const { leases, classes } = leaseSeconds([
      { task: ":x:javaRestTest", ms: 4_800_000, builds: 2, classes: 12 },
      { task: ":y:test", ms: 0, builds: 0, classes: 0 },
    ]);
    expect(leases).toEqual(new Map([[":x:javaRestTest", 2400]]));
    expect(classes).toEqual(new Map([[":x:javaRestTest", 12]]));
  });

  test("are written with fixed costs for exported test tasks only, and not at all when not exported", () => {
    const inputs = {
      source: "test",
      projectWork: "all" as const,
      taskRows: [{ path: ":x:javaRestTest", type: REST, p50Ms: 300_000 }],
    };
    const without = buildDurations(inputs);
    expect(without.overheads).toBeUndefined();
    expect(without.leases).toBeUndefined();
    expect(without.classes).toBeUndefined();
    const jobs = ["j1", "j2", "j3"];
    const durations = buildDurations({
      ...inputs,
      lease: {
        executions: jobs.flatMap((j) => [execution(":x:javaRestTest", j, 300_000), execution(":gone:javaRestTest", j, 300_000)]),
        itemSums: jobs.flatMap((jobId) => [
          { task: ":x:javaRestTest", jobId, ms: 240_000 },
          { task: ":gone:javaRestTest", jobId, ms: 100_000 },
        ]),
        leaseRows: [
          { task: ":x:javaRestTest", ms: 2_400_400, builds: 2, classes: 7 },
          { task: ":gone:test", ms: 1_000, builds: 1, classes: 1 },
        ],
      },
    });
    expect(durations.overheads).toEqual({ ":x:javaRestTest": 60 });
    expect(durations.leases).toEqual({ ":x:javaRestTest": 1200 });
    expect(durations.classes).toEqual({ ":x:javaRestTest": 7 });
    expect(formatDurations(durations)).toMatch(/"projects": \{\},\n "overheads": \{\n  ":x:javaRestTest": 60\n \},\n "leases": /);
  });
});

describe("BWC versions", () => {
  test("keys replace the version of BWC test task paths only", () => {
    expect(versionKey(":qa:rolling-upgrade:v9.1.0#bwcTest")).toBe(":qa:rolling-upgrade:v{V}#bwcTest");
    expect(versionKey(":x:esql:qa:server:multi-clusters:v8.19.10#csvSpecTests#oldToNew")).toBe(
      ":x:esql:qa:server:multi-clusters:v{V}#csvSpecTests#oldToNew"
    );
    expect(versionKey(":server:test")).toBe(":server:test");
    expect(isClusterTest(":qa:rolling-upgrade:v9.1.0#bwcTest")).toBe(true);
    expect(isClusterTest(":qa:rolling-upgrade:v{V}#yamlBwcTest")).toBe(true);
    expect(isClusterTest(":qa:verify:verifyTest")).toBe(false);
  });

  test("task rows fold to the slowest version per key and type", () => {
    const rows: TaskRow[] = [
      { path: ":qa:ru:v9.1.0#bwcTest", type: REST, p50Ms: 600_000 },
      { path: ":qa:ru:v8.19.3#bwcTest", type: REST, p50Ms: 900_000 },
      { path: ":qa:ru:v9.0.0#bwcTest", type: REST, p50Ms: 700_000 },
      { path: ":qa:ru:compileJava", type: COMPILE, p50Ms: 5_000 },
    ];
    expect(versionedTaskRows(rows)).toEqual([
      { path: ":qa:ru:v{V}#bwcTest", type: REST, p50Ms: 900_000 },
      { path: ":qa:ru:compileJava", type: COMPILE, p50Ms: 5_000 },
    ]);
  });

  test("lease rows fold to the slowest version's time per build; executions and class sums keep their jobs", () => {
    expect(
      versionedLeaseRows([
        { task: ":qa:ru:v9.1.0#bwcTest", ms: 600_000, builds: 2, classes: 3 },
        { task: ":qa:ru:v8.19.3#bwcTest", ms: 400_000, builds: 1, classes: 3 },
      ])
    ).toEqual([{ task: ":qa:ru:v{V}#bwcTest", ms: 400_000, builds: 1, classes: 3 }]);
    expect(versionedExecutions([execution(":qa:ru:v9.1.0#bwcTest", "j", 1)])).toEqual([execution(":qa:ru:v{V}#bwcTest", "j", 1)]);
    expect(versionedItemSums([{ task: ":qa:ru:v9.1.0#bwcTest", jobId: "j", ms: 1 }])).toEqual([{ task: ":qa:ru:v{V}#bwcTest", jobId: "j", ms: 1 }]);
  });
});
