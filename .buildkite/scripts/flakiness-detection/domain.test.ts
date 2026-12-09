import { describe, expect, test } from "vitest";

import {
  BLOCKING_LABELS,
  findNonBlockingTest,
  FLAKINESS_PROVEN_EXIT_CODE,
  matchedBlockingLabels,
  NON_BLOCKING_TESTS,
  type NonBlockingTest,
} from "./domain.ts";

describe("matchedBlockingLabels", () => {
  const OPTED_IN = BLOCKING_LABELS[0];

  test("returns the label that opted in, so the analyze step can name it", () => {
    expect(matchedBlockingLabels(OPTED_IN)).toEqual([OPTED_IN]);
  });

  test("finds it among other labels, whatever the spacing", () => {
    // Buildkite sets GITHUB_PR_LABELS as a comma-separated list; the spacing around entries is not
    // something we control, and pipeline.ts trims it the same way.
    expect(matchedBlockingLabels(`>bug, ${OPTED_IN} ,v9.3.0`)).toEqual([OPTED_IN]);
    expect(matchedBlockingLabels(`>bug, ${OPTED_IN},v9.3.0`)).toEqual([OPTED_IN]);
  });

  test("empty for a PR with no labels at all", () => {
    expect(matchedBlockingLabels("")).toEqual([]);
    expect(matchedBlockingLabels(",, ,")).toEqual([]);
  });

  test("empty when no label opted in", () => {
    expect(matchedBlockingLabels(">bug,v9.3.0,Team:SomeOtherTeam")).toEqual([]);
  });

  test("matches exactly, so a near miss does not opt a team in by accident", () => {
    expect(matchedBlockingLabels(`${OPTED_IN}-something`)).toEqual([]);
    expect(matchedBlockingLabels(OPTED_IN.toLowerCase())).toEqual([]);
  });
});

describe("findNonBlockingTest", () => {
  const CLASS = "org.example.FooTests";
  const method = (m: string): NonBlockingTest => ({ className: CLASS, method: m, reason: `${m} leaves state behind.` });

  test("a parameterised variant of another method that shares the prefix does not match", () => {
    expect(findNonBlockingTest(CLASS, "testFooBar {p0=x}", [method("testFoo")])).toBeUndefined();
  });

  test("parameters are only recognised after a space, as the JUnit name puts them", () => {
    expect(findNonBlockingTest(CLASS, "testFoo{p0=x}", [method("testFoo")])).toBeUndefined();
  });

  test("a parameterised variant that also carries a seed matches its method", () => {
    const entry = method("testFoo");
    expect(findNonBlockingTest(CLASS, "testFoo {p0=x seed=[AAAA:1]}", [entry])).toBe(entry);
  });

  test("the method is matched case-sensitively", () => {
    expect(findNonBlockingTest(CLASS, "testfoo", [method("testFoo")])).toBeUndefined();
  });

  test("returns the entry that matches, not the first entry of the class", () => {
    const list = [method("testFoo"), method("testBar")];
    expect(findNonBlockingTest(CLASS, "testBar", list)).toBe(list[1]);
  });

  test("an entry without a method covers every method of the class, parameterised ones included", () => {
    const entry: NonBlockingTest = { className: CLASS, reason: "Leaves an index behind." };
    expect(findNonBlockingTest(CLASS, "testAnything", [entry])).toBe(entry);
    expect(findNonBlockingTest(CLASS, "testOther {p0=x}", [entry])).toBe(entry);
  });

  test("an entry with a method matches that exact method and its parameterised variants", () => {
    const entry = method("testFoo");
    expect(findNonBlockingTest(CLASS, "testFoo", [entry])).toBe(entry);
    expect(findNonBlockingTest(CLASS, "testFoo {p0=x}", [entry])).toBe(entry);
    expect(findNonBlockingTest(CLASS, "testFoo {p0=x, p1=y}", [entry])).toBe(entry);
  });

  test("a method that only shares the prefix, or another method, does not match", () => {
    expect(findNonBlockingTest(CLASS, "testFooBar", [method("testFoo")])).toBeUndefined();
    expect(findNonBlockingTest(CLASS, "testBar", [method("testFoo")])).toBeUndefined();
  });

  test("class names are matched exactly, not by prefix", () => {
    const classOnly: NonBlockingTest = { className: "org.example.Foo", reason: "Leaves an index behind." };
    expect(findNonBlockingTest("org.example.FooBar", "testAnything", [classOnly])).toBeUndefined();
    expect(findNonBlockingTest("org.example.Fo", "testAnything", [classOnly])).toBeUndefined();
    expect(findNonBlockingTest(`${CLASS}Extra`, "testFoo", [method("testFoo")])).toBeUndefined();
    expect(findNonBlockingTest("org.example.OtherTests", "testFoo", [method("testFoo")])).toBeUndefined();
  });

  test("an empty list matches nothing", () => {
    expect(findNonBlockingTest(CLASS, "testFoo", [])).toBeUndefined();
  });
});

describe("NON_BLOCKING_TESTS", () => {
  test("has no duplicate entries, so each listed test has exactly one reason", () => {
    const keys = NON_BLOCKING_TESTS.map((e) => `${e.className}#${e.method ?? ""}`);
    expect(new Set(keys).size).toBe(keys.length);
  });

  test("no entry is shadowed by an earlier one, so each shows its own reason", () => {
    for (const entry of NON_BLOCKING_TESTS) {
      expect(findNonBlockingTest(entry.className, entry.method ?? "testAnything")).toBe(entry);
    }
  });

  test("holds exactly the four initial entries, each with a non-empty reason", () => {
    expect(NON_BLOCKING_TESTS.map((e) => [e.className, e.method])).toEqual([
      ["org.elasticsearch.search.aggregations.metrics.TopHitsIT", "testSortOnFieldMappedInOneIndexWithIncompatibleUnmappedType"],
      ["org.elasticsearch.xpack.rank.rrf.RRFRankCoordinatorCanMatchIT", "testCanMatchCoordinator"],
      ["org.elasticsearch.search.aggregations.metrics.StatsIT", "testScriptCaching"],
      ["org.elasticsearch.compute.operator.FailureCollectorTests", "testTransportExceptions"],
    ]);
    for (const e of NON_BLOCKING_TESTS) {
      expect(e.reason.trim()).not.toBe("");
    }
  });
});

describe("FLAKINESS_PROVEN_EXIT_CODE", () => {
  test("cannot collide with a code that means something other than a failing test", () => {
    // never-fail.sh propagates this one code and swallows every other. 124/137 are timeout's own exits, 1
    // is gradle's, and 2 is the wrapper's malformed-invocation exit: if the verdict shared any of them, a
    // labelled PR would go red for an infrastructure failure.
    expect([0, 1, 2, 124, 137]).not.toContain(FLAKINESS_PROVEN_EXIT_CODE);
    // Must also fit in a process exit status.
    expect(FLAKINESS_PROVEN_EXIT_CODE).toBeLessThan(126);
  });
});
