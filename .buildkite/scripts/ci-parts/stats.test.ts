import { describe, expect, test } from "vitest";

import { compositeSearch, jobFilter, numberAt, taskRows, type SearchClient } from "./stats.ts";

// A search client that answers each composite request with the next page and records the requests, standing in for
// the CI stats cluster.
const fakeClient = (pages: object[][]): SearchClient & { requests: { index: string; body: Record<string, unknown> }[] } => {
  const requests: { index: string; body: Record<string, unknown> }[] = [];
  return {
    requests,
    async search(index: string, body: object): Promise<unknown> {
      requests.push({ index, body: body as Record<string, unknown> });
      const buckets = pages[requests.length - 1] ?? [];
      return { aggregations: { c: { buckets, after_key: { page: String(requests.length) } } } };
    },
  };
};

const jobs = { jobName: "part-[0-9]+", days: 14 };

describe("stats", () => {
  test("composite searches page until a short page", async () => {
    const client = fakeClient([[{ key: { p: "a" } }, { key: { p: "b" } }], [{ key: { p: "c" } }]]);
    const buckets = await compositeSearch(client, "gradle-tasks", [], { p: "path.keyword" }, {}, 2);
    expect(buckets.map((b) => b.key.p)).toEqual(["a", "b", "c"]);
    expect(client.requests).toHaveLength(2);
    expect(JSON.stringify(client.requests[1].body)).toContain('"after":{"page":"1"}');
  });

  test("an unexpected response fails loudly", async () => {
    const client: SearchClient = { search: async () => ({ error: "nope" }) };
    await expect(compositeSearch(client, "gradle-tasks", [], {}, {})).rejects.toThrow(/unexpected search response/);
  });

  test("the job filter selects the suite's jobs of PRs against main, without retries", () => {
    const filter = JSON.stringify(jobFilter(jobs));
    expect(filter).toContain('"build.values.Job Name.keyword":"part-[0-9]+"');
    expect(filter).toContain('"build.values.PR Target Branch.keyword":"main"');
    expect(filter).toContain('"gte":"now-14d"');
    expect(filter).toContain('"must_not":[{"term":{"build.tags.keyword":"RETRY"}}]');
    expect(filter).not.toContain("Job Number");
    expect(JSON.stringify(jobFilter({ ...jobs, builds: ["197107", "197162"] }))).toContain('"build.values.Job Number.keyword":["197107","197162"]');
  });

  test("a scope replaces the pull request pipeline and branch clauses", () => {
    const scope = [{ term: { "build.values.Pipeline.keyword": "other-pipeline" } }];
    const filter = JSON.stringify(jobFilter({ ...jobs, scope }));
    expect(filter).toContain('"build.values.Pipeline.keyword":"other-pipeline"');
    expect(filter).not.toContain("elasticsearch-pull-request");
    expect(filter).not.toContain("PR Target Branch");
    expect(filter).toContain('"build.values.Job Name.keyword":"part-[0-9]+"');
    expect(filter).toContain('"must_not":[{"term":{"build.tags.keyword":"RETRY"}}]');
  });

  test("task rows read the median executed duration and run count of each path and type", async () => {
    const client = fakeClient([[{ key: { p: ":x:test", t: "org.gradle.api.tasks.testing.Test" }, doc_count: 3, d: { values: { "50.0": 1500 } } }]]);
    expect(await taskRows(client, jobs)).toEqual([{ path: ":x:test", type: "org.gradle.api.tasks.testing.Test", p50Ms: 1500, runs: 3 }]);
    expect(JSON.stringify(client.requests[0].body)).toContain('"outcome.keyword":["SUCCESS","FAILED"]');
  });

  test("numberAt reads nested numbers and nothing else", () => {
    expect(numberAt({ a: { b: 3 } }, "a", "b")).toBe(3);
    expect(numberAt({ a: { b: "3" } }, "a", "b")).toBeNull();
    expect(numberAt({ a: null }, "a", "b")).toBeNull();
  });
});
