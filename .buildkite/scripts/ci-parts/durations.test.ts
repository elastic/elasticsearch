import { describe, expect, test } from "vitest";

import { buildDurations, formatDurations, projectSeconds, testSeconds, type TaskRow } from "./durations.ts";

const TEST = "org.gradle.api.tasks.testing.Test";
const REST = "org.elasticsearch.gradle.testclusters.StandaloneRestIntegTestTask";
const COMPILE = "org.gradle.api.tasks.compile.JavaCompile";
const OTHER = "de.thetaphi.forbiddenapis.gradle.CheckForbiddenApis";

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
