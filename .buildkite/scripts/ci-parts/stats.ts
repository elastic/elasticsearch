import type { TaskRow } from "./plan.ts";

// Queries the CI stats cluster (gradle-tasks index, fed from the Develocity build scans of every
// CI job) for the durations the CI part planner balances.

export interface SearchClient {
  search(index: string, body: object): Promise<unknown>;
}

export const fetchClient = (url: string, apiKey: string): SearchClient => ({
  async search(index: string, body: object): Promise<unknown> {
    const response = await fetch(`${url.replace(/\/$/, "")}/${index}/_search`, {
      method: "POST",
      headers: { Authorization: `ApiKey ${apiKey}`, "Content-Type": "application/json" },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(300_000),
    });
    if (!response.ok) {
      throw new Error(`${index}/_search failed: HTTP ${response.status} ${(await response.text()).substring(0, 1000)}`);
    }
    return response.json();
  },
});

/** The CI jobs whose durations one suite's assignment balances, and the window to read. */
export interface JobSelection {
  /** Regular expression (Elasticsearch regexp syntax) the Buildkite job name must match in full. */
  jobName: string;
  days: number;
  /** Only these build numbers (within the window), for example builds that ran a part layout main doesn't run yet. */
  builds?: string[];
  /**
   * Query clauses that pick the pipelines and branches whose jobs count: the code the assignment applies to. Defaults to
   * PULL_REQUESTS_AGAINST_MAIN. elasticsearch-serverless, which runs these scripts from its elasticsearch submodule,
   * passes its own pipelines.
   */
  scope?: object[];
}

/** Jobs of pull requests against main in the pull request pipeline. */
export const PULL_REQUESTS_AGAINST_MAIN: object[] = [
  { term: { "build.values.Pipeline.keyword": "elasticsearch-pull-request" } },
  { term: { "build.values.PR Target Branch.keyword": "main" } },
];

/**
 * The selected jobs in the window (see JobSelection.scope). Retried jobs are left out: smart retry skips the tests that
 * passed in the attempt before, so a retry's durations cover only part of a task.
 */
export const jobFilter = (jobs: JobSelection): object[] => [
  { range: { "@timestamp": { gte: `now-${jobs.days}d` } } },
  ...(jobs.scope ?? PULL_REQUESTS_AGAINST_MAIN),
  { regexp: { "build.values.Job Name.keyword": jobs.jobName } },
  ...(jobs.builds ? [{ terms: { "build.values.Job Number.keyword": jobs.builds } }] : []),
  { bool: { must_not: [{ term: { "build.tags.keyword": "RETRY" } }] } },
];

const EXECUTED = ["SUCCESS", "FAILED"];

interface CompositeBucket {
  key: Record<string, string>;
  doc_count: number;
  [agg: string]: unknown;
}

const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === "object" && value !== null;

const compositeBuckets = (response: unknown): { buckets: CompositeBucket[]; afterKey?: Record<string, string> } => {
  const aggs = isRecord(response) ? response.aggregations : undefined;
  const c = isRecord(aggs) ? aggs.c : undefined;
  if (!isRecord(c)) {
    throw new Error(`unexpected search response: ${JSON.stringify(response).substring(0, 500)}`);
  }
  // the bucket and after_key shapes are fixed by the composite request built in compositeSearch; metric values are
  // still read defensively through numberAt
  const buckets = Array.isArray(c.buckets) ? (c.buckets as CompositeBucket[]) : [];
  const afterKey = isRecord(c.after_key) ? (c.after_key as Record<string, string>) : undefined;
  return { buckets, afterKey };
};

/** Pages through a composite aggregation named `c`. */
export const compositeSearch = async (
  client: SearchClient,
  index: string,
  filter: object[],
  sources: Record<string, string>,
  aggs: object,
  pageSize = 5000
): Promise<CompositeBucket[]> => {
  const all: CompositeBucket[] = [];
  let after: Record<string, string> | undefined;
  for (;;) {
    const composite = {
      size: pageSize,
      sources: Object.entries(sources).map(([name, field]) => ({ [name]: { terms: { field } } })),
      ...(after ? { after } : {}),
    };
    const response = await client.search(index, { size: 0, query: { bool: { filter } }, aggs: { c: { composite, aggs } } });
    const { buckets, afterKey } = compositeBuckets(response);
    all.push(...buckets);
    if (buckets.length < pageSize || !afterKey) {
      return all;
    }
    after = afterKey;
  }
};

/** The number at `path` inside an aggregation response, or null. */
export const numberAt = (value: unknown, ...path: string[]): number | null => {
  let current: unknown = value;
  for (const key of path) {
    if (!isRecord(current) || !(key in current)) {
      return null;
    }
    current = current[key];
  }
  return typeof current === "number" ? current : null;
};

const P50_AGG = { d: { percentiles: { field: "duration", percents: [50] } } };
const p50 = (bucket: CompositeBucket): number | null => numberAt(bucket, "d", "values", "50.0");

/** Median executed duration and run count of every task path and type (test or not) in the selected jobs. */
export const taskRows = async (client: SearchClient, jobs: JobSelection): Promise<TaskRow[]> => {
  const buckets = await compositeSearch(
    client,
    "gradle-tasks",
    [...jobFilter(jobs), { terms: { "outcome.keyword": EXECUTED } }],
    { p: "path.keyword", t: "type.keyword" },
    P50_AGG
  );
  return buckets.flatMap((b) => {
    const v = p50(b);
    return v === null ? [] : [{ path: b.key.p, type: b.key.t, p50Ms: v, runs: b.doc_count }];
  });
};
