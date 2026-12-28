import { describe, expect, test } from "vitest";

import {
  buildAssignment,
  choosePartCount,
  formatAssignment,
  plan,
  projectOf,
  projectWork,
  taskSeconds,
  type ProjectWork,
  type TaskRow,
} from "./plan.ts";

const TEST = "org.gradle.api.tasks.testing.Test";
const REST = "org.elasticsearch.gradle.internal.test.RestIntegTestTask";
const row = (path: string, seconds: number, type = TEST, runs = 100): TaskRow => ({ path, type, p50Ms: seconds * 1000, runs });
const CHECK = { testsOnly: false, foldVersions: false };
const BWC = { testsOnly: true, foldVersions: true };
/** Projects whose work is one task each. */
const single = (seconds: Record<string, number>): Map<string, ProjectWork> =>
  new Map(Object.entries(seconds).map(([p, s]): [string, ProjectWork] => [p, { total: s, longest: s }]));

describe("plan", () => {
  test("project of a task path", () => {
    expect(projectOf(":server:test")).toBe(":server");
    expect(projectOf(":x-pack:plugin:esql:test")).toBe(":x-pack:plugin:esql");
    expect(projectOf(":precommit")).toBe(":");
  });

  test("check counts a project's own tasks once each, without shared compilation and jars", () => {
    const tasks = taskSeconds(
      [
        row(":a:test", 60),
        row(":a:checkstyleMain", 5, "org.gradle.api.plugins.quality.Checkstyle"),
        row(":a:compileJava", 100, "org.gradle.api.tasks.compile.JavaCompile"),
        row(":a:jar", 10, "org.gradle.api.tasks.bundling.Jar"),
        row(":c:javaRestTest", 40, REST),
        row(":c:javaRestTest", 45),
      ],
      CHECK
    );
    expect(Object.fromEntries(tasks)).toEqual({ ":a:test": 60, ":a:checkstyleMain": 5, ":c:javaRestTest": 45 });
  });

  test("bwc counts only test tasks, each at its slowest version", () => {
    const tasks = taskSeconds(
      [
        row(":qa:rolling-upgrade:v9.6.1#bwcTest", 900, REST),
        row(":qa:rolling-upgrade:v9.7.0#bwcTest", 1000, REST),
        row(":qa:rolling-upgrade:v9.7.0#oldClusterTest", 100),
        row(":distribution:bwc:minor:buildBwcLinuxTar", 600, "org.gradle.api.tasks.Exec"),
      ],
      BWC
    );
    expect(Object.fromEntries(tasks)).toEqual({ ":qa:rolling-upgrade:bwcTest": 1000, ":qa:rolling-upgrade:oldClusterTest": 100 });
  });

  test("rows with few runs next to a busier row of the same task are left out", () => {
    // PR branches not merged with main for a while still run old variants of a task: under a task type main no longer
    // uses, or for a BWC version main no longer tests. A handful of such runs must not set the task's duration.
    const tasks = taskSeconds(
      [
        row(":qa:rolling-upgrade:v9.7.0#bwcTest", 1200, TEST, 300),
        row(":qa:rolling-upgrade:v9.7.0#bwcTest", 3000, REST, 1),
        row(":qa:rolling-upgrade:v9.6.0#bwcTest", 2500, TEST, 10),
        row(":qa:rolling-upgrade:v9.6.1#bwcTest", 1100, TEST, 80),
        row(":qa:full-cluster-restart:v9.7.0#bwcTest", 30, TEST, 2),
      ],
      BWC
    );
    expect(Object.fromEntries(tasks)).toEqual({ ":qa:rolling-upgrade:bwcTest": 1200, ":qa:full-cluster-restart:bwcTest": 30 });
    expect(Object.fromEntries(taskSeconds([row(":c:csvSpecTests", 1300, TEST, 400), row(":c:csvSpecTests", 1500, REST, 1)], CHECK))).toEqual({
      ":c:csvSpecTests": 1300,
    });
  });

  test("a project's work is its tasks' total and its longest task", () => {
    const work = projectWork(new Map([[":a:test", 60], [":a:javaRestTest", 30], [":b:test", 1]]));
    expect(Object.fromEntries(work)).toEqual({ ":a": { total: 90, longest: 60 }, ":b": { total: 1, longest: 1 } });
  });

  test("a part takes at least its longest task, since a project's tasks run side by side", () => {
    const work = new Map<string, ProjectWork>([
      [":esql", { total: 1800, longest: 1000 }],
      [":a", { total: 10, longest: 10 }],
    ]);
    const { estimatedSeconds } = plan(work, 2, 4);
    // 1800 s of work over 4 workers is 450 s, but its longest task alone takes 1000 s
    expect(estimatedSeconds).toEqual([1000, 10]);
  });

  test("work beyond the longest task is spread over the workers", () => {
    const { projects, estimatedSeconds } = plan(single(Object.fromEntries(Array.from({ length: 8 }, (_, i) => [`:p${i}`, 100]))), 2, 2);
    expect([...projects.values()].filter((p) => p === 1)).toHaveLength(4);
    expect(estimatedSeconds).toEqual([200, 200]);
  });

  test("a part waiting on one long task still gets small projects, as long as it doesn't get slower", () => {
    const work = single({ ":long": 100, ":mid": 60, ...Object.fromEntries(Array.from({ length: 6 }, (_, i) => [`:s${i}`, 20])) });
    const { projects, estimatedSeconds } = plan(work, 2, 2);
    // finishing earliest would put every small project beside :mid (60 + 120 over 2 workers = 90 s, still before 100 s);
    // spreading by work evens out the totals at 140 s each
    expect([...projects].filter(([p, part]) => p.startsWith(":s") && part === 1)).toHaveLength(2);
    expect(estimatedSeconds).toEqual([100, 70]);
  });

  test("every part gets a project, so every part task exists", () => {
    const { projects } = plan(single({ ":a": 0, ":b": 0, ":c": 0 }), 3, 13);
    expect(new Set(projects.values())).toEqual(new Set([1, 2, 3]));
    expect(() => plan(single({ ":a": 5 }), 2, 13)).toThrow(/cannot fill 2 parts/);
  });

  test("the assignment is sorted by project and records its estimates", () => {
    const assignment = buildAssignment({ rows: [row(":b:test", 120), row(":a:test", 60)], selection: CHECK, parts: 2, workers: 13, source: "test rows" });
    expect(Object.keys(assignment.projects)).toEqual([":a", ":b"]);
    expect(assignment).toMatchObject({ parts: 2, workers: 13, source: "test rows", estimatedMinutes: [2, 1] });
    expect(formatAssignment(assignment)).toMatch(/^\{\n "comment": .*\n \],\n "projects": \{\n  ":a": 2,\n  ":b": 1\n \}\n\}\n$/s);
  });
});

describe("part count", () => {
  // one 600 s task and 24 projects of 100 s: 3000 s of work over 2 workers. The floor is the 600 s task; 2 parts take
  // 750 s, 3 parts 600 s, 4 and more parts still 600 s
  const work = single({ ":long": 600, ...Object.fromEntries(Array.from({ length: 24 }, (_, i) => [`:s${i}`, 100])) });
  const rule = { min: 2, max: 6 };

  test("the smallest count whose slowest part is within a minute of the floor", () => {
    const choice = choosePartCount(work, 2, rule);
    expect(choice.parts).toBe(3);
    expect(choice.floorSeconds).toBe(600);
    expect(Object.fromEntries(choice.slowestSeconds)).toEqual({ 2: 750, 3: 600, 4: 600, 5: 600, 6: 600 });
  });

  test("a count whose slowest part is less than a minute above the floor is enough", () => {
    // 2 parts take 640 s: 40 s above the floor, not worth a third part
    const choice = choosePartCount(single({ ":long": 600, ...Object.fromEntries(Array.from({ length: 49 }, (_, i) => [`:s${i}`, 40])) }), 2, rule);
    expect(choice.slowestSeconds.get(2)).toBe(640);
    expect(choice.parts).toBe(2);
  });

  test("when no count reaches the floor, the smallest count within a minute of the best one", () => {
    // 60 projects of 100 s over 1 worker: 6000 s / n, never down to the 100 s floor
    const many = single(Object.fromEntries(Array.from({ length: 60 }, (_, i) => [`:p${i}`, 100])));
    const choice = choosePartCount(many, 1, { min: 2, max: 10 });
    expect(choice.slowestSeconds.get(10)).toBe(600);
    expect(choice.slowestSeconds.get(9)).toBe(700);
    expect(choice.parts).toBe(10);
  });

  test("the count stays within the suite's bounds", () => {
    expect(choosePartCount(work, 2, { min: 5, max: 8 })).toMatchObject({ parts: 5, reason: expect.stringMatching(/^5 parts: the suite's minimum \(5\)/) });
    expect(choosePartCount(work, 2, { min: 2, max: 2 }).parts).toBe(2);
  });

  test("the checked-in count stays unless the target is at least 2 minutes faster", () => {
    // 2 parts take 750 s against 600 s for 3: 2.5 minutes faster
    expect(choosePartCount(work, 2, rule, { current: 2 })).toMatchObject({ parts: 3, previousParts: 2 });
    // 2 parts take 680 s against 600 s for 3: under 2 minutes faster, so 2 parts stay
    const close = single({ ":long": 600, ...Object.fromEntries(Array.from({ length: 19 }, (_, i) => [`:s${i}`, 40])), ":t": 0 });
    const choice = choosePartCount(close, 1, rule, { current: 2 });
    expect(choice.slowestSeconds.get(2)).toBe(680);
    expect(choice).toMatchObject({ parts: 2, previousParts: 2 });
    expect(choice.reason).toMatch(/keeps 2 parts/);
  });

  test("fewer parts with the same slowest part replace the checked-in count", () => {
    expect(choosePartCount(work, 2, rule, { current: 6 })).toMatchObject({ parts: 3, previousParts: 6 });
  });

  test("a checked-in count outside the bounds moves to the target", () => {
    expect(choosePartCount(work, 2, rule, { current: 10 })).toMatchObject({ parts: 3, previousParts: 10 });
  });

  test("an explicit count overrides the rule", () => {
    const choice = choosePartCount(work, 2, rule, { current: 3, override: 5 });
    expect(choice).toMatchObject({ parts: 5, previousParts: 3 });
    expect(choice.reason).toMatch(/^--parts 5; the rule: keeps 3 parts: the fewest with/);
  });

  test("counts with more parts than projects are not tried", () => {
    const choice = choosePartCount(single({ ":a": 100, ":b": 100 }), 1, { min: 1, max: 4 });
    expect([...choice.slowestSeconds.keys()]).toEqual([1, 2]);
    expect(choice.parts).toBe(2);
  });
});
