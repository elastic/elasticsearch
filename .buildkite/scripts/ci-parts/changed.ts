import { execFileSync } from "child_process";
import { readFileSync } from "fs";
import { fileURLToPath } from "url";

// Tells the weekly refresh whether a regenerated assignment differs from the checked-in one in what decides where
// tasks run: the part count and the project-to-part mapping. Every export rewrites the data window and the estimates,
// so a plain diff would open a pull request every week even when no project moved.
//
//   node .buildkite/scripts/ci-parts/changed.ts .ci/test-parts/check.json ...   # prints the files that changed vs HEAD

export interface Assignment {
  parts: number;
  projects: Record<string, number>;
}

/** Whether the part count or any project's part differs; key order is ignored. A missing `before` is a change. */
export const assignmentChanged = (before: Assignment | undefined, after: Assignment): boolean => {
  if (before === undefined || before.parts !== after.parts) {
    return true;
  }
  const beforeKeys = Object.keys(before.projects);
  const afterKeys = Object.keys(after.projects);
  return beforeKeys.length !== afterKeys.length || afterKeys.some((p) => before.projects[p] !== after.projects[p]);
};

const committed = (file: string): Assignment | undefined => {
  try {
    return JSON.parse(execFileSync("git", ["show", `HEAD:${file}`], { encoding: "utf8", stdio: ["ignore", "pipe", "ignore"] }));
  } catch {
    return undefined;
  }
};

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const files = process.argv.slice(2);
  if (files.length === 0) {
    throw new Error("usage: changed.ts <assignment.json>...");
  }
  for (const file of files) {
    if (assignmentChanged(committed(file), JSON.parse(readFileSync(file, "utf8")))) {
      console.log(file);
    }
  }
}
