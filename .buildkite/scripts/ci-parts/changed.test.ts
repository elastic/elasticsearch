import { describe, expect, test } from "vitest";

import { assignmentChanged, type Assignment } from "./changed.ts";

const before: Assignment = { parts: 2, projects: { ":a": 1, ":b": 2 } };

describe("assignment changed", () => {
  test("same parts and projects in another key order is no change", () => {
    expect(assignmentChanged(before, { parts: 2, projects: { ":b": 2, ":a": 1 } })).toBe(false);
  });

  test("a moved project is a change", () => {
    expect(assignmentChanged(before, { parts: 2, projects: { ":a": 2, ":b": 2 } })).toBe(true);
  });

  test("a new part count is a change", () => {
    expect(assignmentChanged(before, { parts: 3, projects: { ":a": 1, ":b": 2 } })).toBe(true);
  });

  test("an added, removed or renamed project is a change", () => {
    expect(assignmentChanged(before, { parts: 2, projects: { ":a": 1, ":b": 2, ":c": 1 } })).toBe(true);
    expect(assignmentChanged(before, { parts: 2, projects: { ":a": 1 } })).toBe(true);
    expect(assignmentChanged(before, { parts: 2, projects: { ":a": 1, ":c": 2 } })).toBe(true);
  });

  test("no checked-in assignment is a change", () => {
    expect(assignmentChanged(undefined, before)).toBe(true);
  });
});
