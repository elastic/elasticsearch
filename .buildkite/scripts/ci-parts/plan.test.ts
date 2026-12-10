import { describe, expect, test } from "vitest";

import { buildAssignment, formatAssignment, plan, projectOf, projectSeconds, type TaskRow } from "./plan.ts";

const TEST = "org.gradle.api.tasks.testing.Test";
const row = (path: string, seconds: number, type = TEST): TaskRow => ({ path, type, p50Ms: seconds * 1000 });

describe("plan", () => {
  test("project of a task path", () => {
    expect(projectOf(":server:test")).toBe(":server");
    expect(projectOf(":x-pack:plugin:esql:test")).toBe(":x-pack:plugin:esql");
    expect(projectOf(":precommit")).toBe(":");
  });

  test("a project's seconds are its own tasks once each, without shared compilation and jars", () => {
    const seconds = projectSeconds([
      row(":a:test", 60),
      row(":a:javaRestTest", 30),
      row(":a:checkstyleMain", 5, "org.gradle.api.plugins.quality.Checkstyle"),
      row(":a:compileJava", 100, "org.gradle.api.tasks.compile.JavaCompile"),
      row(":a:jar", 10, "org.gradle.api.tasks.bundling.Jar"),
      row(":b:test", 1),
      row(":c:javaRestTest", 40, "org.elasticsearch.gradle.internal.test.RestIntegTestTask"),
      row(":c:javaRestTest", 45),
    ]);
    expect(Object.fromEntries(seconds)).toEqual({ ":a": 95, ":b": 1, ":c": 45 });
  });

  test("a part takes at least its longest project, which runs its tasks one after another", () => {
    const { projects, estimatedSeconds } = plan(new Map([[":big", 1000], [":a", 10], [":b", 10], [":c", 10]]), 2, 4);
    expect(projects.get(":big")).toBe(1);
    // the small projects fit beside :big without making part 1 finish later, but part 2 finishes earlier still
    expect([":a", ":b", ":c"].map((p) => projects.get(p))).toEqual([2, 2, 2]);
    expect(estimatedSeconds).toEqual([1000, 10]);
  });

  test("work beyond the longest project is spread over the workers", () => {
    const seconds = new Map(Array.from({ length: 8 }, (_, i): [string, number] => [`:p${i}`, 100]));
    const { projects, estimatedSeconds } = plan(seconds, 2, 2);
    expect([...projects.values()].filter((p) => p === 1)).toHaveLength(4);
    expect(estimatedSeconds).toEqual([200, 200]);
  });

  test("a part waiting on one long project still gets small ones, as long as it doesn't get slower", () => {
    const seconds = new Map<string, number>([[":long", 100], [":mid", 60], ...Array.from({ length: 6 }, (_, i): [string, number] => [`:s${i}`, 20])]);
    const { projects, estimatedSeconds } = plan(seconds, 2, 2);
    // finishing earliest would put every small project beside :mid (60 + 120 over 2 workers = 90 s, still before 100 s);
    // spreading by work evens out the totals at 140 s each
    expect([...projects].filter(([p, part]) => p.startsWith(":s") && part === 1)).toHaveLength(2);
    expect(estimatedSeconds).toEqual([100, 70]);
  });

  test("every part gets a project, so every checkPartN task exists", () => {
    const { projects } = plan(new Map([[":a", 0], [":b", 0], [":c", 0]]), 3, 13);
    expect(new Set(projects.values())).toEqual(new Set([1, 2, 3]));
    expect(() => plan(new Map([[":a", 5]]), 2, 13)).toThrow(/cannot fill 2 parts/);
  });

  test("the assignment is sorted by project and records its estimates", () => {
    const assignment = buildAssignment([row(":b:test", 120), row(":a:test", 60)], 2, 13, "test rows");
    expect(Object.keys(assignment.projects)).toEqual([":a", ":b"]);
    expect(assignment).toMatchObject({ parts: 2, workers: 13, source: "test rows", estimatedMinutes: [2, 1] });
    expect(formatAssignment(assignment)).toMatch(/^\{\n "comment": .*\n \],\n "projects": \{\n  ":a": 2,\n  ":b": 1\n \}\n\}\n$/s);
  });
});
