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
