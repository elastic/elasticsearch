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
  const METHOD: NonBlockingTest = { className: "org.example.FooTests", method: "testFoo", reason: "Leaves an index behind." };
  const SECOND_METHOD: NonBlockingTest = { className: "org.example.FooTests", method: "testBaz", reason: "Leaks a thread." };
  const CLASS_ONLY: NonBlockingTest = { className: "org.example.BarTests", reason: "Leaves an index behind." };

  test.each<[string, string, NonBlockingTest | undefined]>([
    ["org.example.FooTests", "testFoo", METHOD],
    ["org.example.FooTests", "testFoo {p0=x, p1=y}", METHOD],
    ["org.example.FooTests", "testFoo {p0=x seed=[AAAA:1]}", METHOD],
    ["org.example.FooTests", "testFooBar", undefined],
    ["org.example.FooTests", "testFooBar {p0=x}", undefined],
    ["org.example.FooTests", "testBaz", SECOND_METHOD],
    ["org.example.FooTests", "testBar", undefined],
    ["org.example.FooTestsExtra", "testFoo", undefined],
    ["org.example.BarTests", "testAnything", CLASS_ONLY],
    ["org.example.BarTests", "testOther {p0=x}", CLASS_ONLY],
    ["org.example.BarTestsExtra", "testAnything", undefined],
    ["org.example.Bar", "testAnything", undefined],
  ])("%s#%s", (className, method, expected) => {
    expect(findNonBlockingTest(className, method, [METHOD, SECOND_METHOD, CLASS_ONLY])).toBe(expected);
  });
});

describe("NON_BLOCKING_TESTS", () => {
  test("each entry is not shadowed by another and has a reason that fits in one annotation table cell", () => {
    for (const entry of NON_BLOCKING_TESTS) {
      expect(findNonBlockingTest(entry.className, entry.method ?? "testAnything")).toBe(entry);
      expect(entry.reason.trim()).not.toBe("");
      expect(entry.reason).not.toMatch(/[|\r\n]/);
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
