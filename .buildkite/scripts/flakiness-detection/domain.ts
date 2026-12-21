export const AGENTS = {
  provider: "gcp",
  image: "family/elasticsearch-ubuntu-2404",
  machineType: "n4-custom-32-98304",
  diskType: "hyperdisk-balanced",
  buildDirectory: "/dev/shm/bk",
};

// The test kinds. These are assigned authoritatively by the Java resolver
// (build-tools-internal `FlakinessResolveProjectTask`) from the real Gradle project model + compiled bytecode,
// not by path regexes. Keep this union in sync with `Kinds.java` on the Java side - the strings are a
// hard wire contract shared by `flakiness-plan.json`.
export type TestKind =
  | "test"
  | "internalClusterTest"
  | "javaRestTest"
  | "yamlRestTestSuite"
  | "yamlRestTestRunner"
  | "yamlRestTestCase";

export interface ClassifiedTest {
  gradleProject: string;
  kind: TestKind;
  sourceSet: string;
  fqcn?: string;
  suitePath?: string;
  /**
   * Full JUnit test descriptor for a single parameterized yaml test case,
   * e.g. "test {yaml=10_apm/Test template reinstallation}". Only set for
   * {@link TestKind} of "yamlRestTestCase".
   */
  yamlTest?: string;
}

// ---------------------------------------------------------------------------
// Contract 1: flakiness-refs.json (bootstrap -> Java resolver)
//
// Heterogeneous input references. A changed-file ref carries a repo-relative path; an unmute ref carries
// a class name (+ optional method descriptor, plus optional task filters when only some tasks were unmuted);
// an explicit ref carries a developer-supplied spec. The Java resolver (build-tools-internal) turns these
// into a plan.
// ---------------------------------------------------------------------------
export interface FlakinessRef {
  source: "changed-file" | "unmute" | "explicit";
  path?: string; // changed-file
  className?: string; // unmute
  method?: string; // unmute
  spec?: string; // explicit
  includeTasks?: string[]; // unmute
  excludeTasks?: string[]; // unmute
}

export interface FlakinessRefsFile {
  mergeBase: string;
  refs: FlakinessRef[];
}

// ---------------------------------------------------------------------------
// Contract 2: flakiness-plan.json (Java resolver -> generate step); single source of truth.
// Abstract bases are already flattened to concrete subclasses by the resolver.
// ---------------------------------------------------------------------------
export interface PlanEntry {
  gradleProject: string;
  sourceSet: string;
  kind: TestKind;
  fqcn?: string;
  suitePath?: string;
  yamlTest?: string;
  disposition: "run" | "skip";
  // Set on skip: why the target cannot be re-run, from the Java resolver's TestTaskSelector -
  // "no-runnable-task" (the source set has no enabled Test task) or "requires-packaging-host" (only the
  // destructive packaging tasks would run it). Folded into `not_applicable` by the analyze step.
  reason?: string;
  expandedFrom?: string; // set when this concrete entry came from an abstract base
  // The authoritative Gradle task paths that re-run this entry, from the project's real Test tasks - so a
  // bwc target carries its `v<version>#bwcTest` tasks rather than the disabled bare task. Empty on a skip.
  // TS never has to build a task path itself; the Java side already baked these into `commands`.
  runnableTasks?: string[];
}

export interface PlanExpansion {
  abstractFqcn: string;
  ran: number;
  total: number;
  cap: number;
}

/**
 * One target whose candidate Test tasks were capped by the resolver: `selected` of `total` candidates were
 * kept (newest-first). Reported so a bwc target that fans out to dozens of `v<version>#bwcTest` tasks
 * visibly says which ones actually ran.
 */
export interface PlanTaskSelection {
  gradleProject: string;
  sourceSet: string;
  selected: string[];
  total: number;
  cap: number;
}

/**
 * A target the resolver could not re-run, as written to `flakiness-skipped.json` for the analyze step. It is
 * a {@link ClassifiedTest} plus the resolver's machine-readable reason, so the recorded `not_applicable`
 * outcome explains itself ("requires-packaging-host" reads very differently from "no-runnable-task").
 */
export interface SkippedTest extends ClassifiedTest {
  reason?: string;
}

export interface PlanUnresolved {
  ref: FlakinessRef;
  reason: string;
}

/**
 * A ready-to-run batch command emitted by the Java scan task, one per Buildkite batch step. The Java side
 * has already done all batching (dedupe, yaml-suite collapse, per-cap slicing, gradle-string assembly), so
 * TS treats this as opaque - it only needs to swap the gradle binary token (see {@link withGradleBinary}).
 *
 * `command` contains the literal token `__GRADLE__` wherever the gradle binary belongs (both plain
 * invocations and inside the `repeat-gradle-run.sh <runs> __GRADLE__ <args>` form). Java stays target
 * neutral; the TS runner layer substitutes the target-appropriate binary. `kind`, `key` and `label` are all
 * stamped in by the Java side from its own {@code Kinds} tables, so TS never derives them here; see
 * {@link KIND_KEYS} for the one table it still keeps a copy of, and {@link TestKind} for the kind vocabulary.
 */
export interface PlanCommand {
  kind: TestKind;
  label: string;
  key: string;
  command: string;
  /** Distinct Test-task paths this command invokes; see PlanCommand.taskPaths on the Java side. */
  taskPaths?: string[];
}

export interface FlakinessPlan {
  buildFailed: boolean;
  reason?: string | null;
  entries: PlanEntry[];
  expansions?: PlanExpansion[];
  taskSelections?: PlanTaskSelection[];
  unresolved?: PlanUnresolved[];
  // Ready batch commands, one per BK batch step. Present and possibly empty (no run entries). A buildFailed
  // plan carries no useful commands (handle buildFailed first). See {@link PlanCommand}.
  commands?: PlanCommand[];
}

// The compile phase's task list. These are LIFECYCLE task names, invoked UNQUALIFIED so gradle runs each in
// every project that has the matching source set - i.e. the whole repo's test code is compiled, not just the
// projects that own a resolved ref.
//
// Compiling everything is deliberate. A subset compile cannot answer "is this class abstract, and what are its
// concrete subclasses?" when the abstract base and the subclasses live in different Gradle projects: the ASM
// scan can only report a class abstract if it visited that class's own .class file. Compiling everything makes
// that question always answerable and removes the need to derive, carry and concatenate a per-project compile
// task list.
//
// Keep in sync with FlakinessProjectModel.CANDIDATE_SOURCE_SETS on the Java side: one compile task per source
// set flakiness detection can resolve a ref into.
export const COMPILE_TASKS = [
  "compileTestJava",
  "compileInternalClusterTestJava",
  "compileJavaRestTestJava",
  "compileYamlRestTestJava",
] as const;

// Layout of the per-job observability artifacts, shared because both sides address the same files: the
// never-fail wrapper in runners/buildkite.ts writes them as workspace-relative shell paths, and
// entrypoints/analyze.ts reads them back by joining against PROJECT_ROOT. Only the primitives are shared -
// each side composes the shape it needs, so neither carries the other's directory prefix.
// Run-scoped artifact names, shared because both the runner scripts and the pipeline's artifact_paths
// address the same files. Keeping them here means orchestrate.sh does not re-spell them in bash.
export const FLAKINESS_REFS_ARTIFACT = "flakiness-refs.json";
export const FLAKINESS_PLAN_ARTIFACT = "flakiness-plan.json";
// Where each project drops its share of the resolve answer. Keep in sync with
// FlakinessLayout.TARGETS_DIR on the Java side.
export const FLAKINESS_TARGETS_DIR = "build/flakiness/project-targets";
export const FLAKINESS_TARGETS_ARCHIVE = "flakiness-project-targets.tgz";

export const STATUS_DIR_NAME = "flakiness-status";

/**
 * What the analyze step has to report, declared by the generate step in the analyze step's env. The report
 * takes its mode from here, never from which input files happened to download, so a failed download cannot
 * turn a compile failure into a clean, empty report.
 */
export interface ReportInputs {
  // The generate job's UUID: the only producer of the skip list, which analyze downloads scoped to it.
  producerJobId: string;
  compileFailed: boolean;
  skippedCount: number;
}
export const COMPILE_FAILED_ENV = "FLAKINESS_COMPILE_FAILED";
export const SKIPPED_COUNT_ENV = "FLAKINESS_SKIPPED_COUNT";

// Per-job copy of gradle-runner's build/task-status.json. analyze.ts rebuilds this exact filename from a
// jobId, so the prefix is a real contract between the writer and the reader.
export const TASK_STATUS_FILE_PREFIX = "tasks-";

// Per-job rc + wall-clock report from the wrapper. NOT a contract: analyze reads every *.json in the status
// dir and discriminates on the parsed shape, so it never matches this prefix (see readJobStatuses).
export const JOB_STATUS_FILE_PREFIX = "status-";

// Emit order, labels and per-kind caps live only on the Java side now
// (Kinds.KIND_ORDER / KIND_LABEL / KIND_CAP), because Java assembles the batch commands and stamps each
// one's key and label into the plan. Analyze step has to name a step key for
// a SKIPPED test, which never ran as a job and so has no command to read one from.
export const KIND_KEYS: Record<TestKind, string> = {
  test: "flakiness-detection:unit",
  internalClusterTest: "flakiness-detection:integ",
  javaRestTest: "flakiness-detection:java-rest",
  yamlRestTestRunner: "flakiness-detection:yaml-runner",
  yamlRestTestSuite: "flakiness-detection:yaml-suite",
  yamlRestTestCase: "flakiness-detection:yaml-case",
};

export interface RunnableCommand {
  kind: TestKind;
  label: string;     // "unit tests"
  key: string;       // "flakiness-detection:unit"
  command: string;   // shell-ready invocation
  taskPaths: string[]; // the Test tasks it invokes, for the batch wrapper's skipped-task check
}

export interface AgentConfig {
  agents: typeof AGENTS;
  timeoutInMinutes: number;
  groupName: string;
}

export const DEFAULT_AGENT_CONFIG: AgentConfig = {
  agents: AGENTS,
  timeoutInMinutes: 60,
  groupName: "flakiness-detection",
};

// ---------------------------------------------------------------------------
// Blocking
//
// Flakiness detection reports rather than blocks: every batch step and the analyze step run through
// never-fail.sh, which exits 0 whatever the wrapped command did (that script's header explains why a
// soft_fail step is not an alternative). Proven flakiness turns the build red on a non-PR build, on every
// PR while BLOCK_ALL_PRS is on, and otherwise on a PR carrying one of BLOCKING_LABELS.
//
// The whole decision lives in the analyze step (entrypoints/analyze.ts `shouldBlock`), which is the only
// place that has the build's PR number, labels and deriveOutcome's verdict. Detection, resolution, batching
// and reporting never look at labels.
// ---------------------------------------------------------------------------

/** Makes proven flakiness fail every PR build; BLOCKING_LABELS is then a no-op. */
export const BLOCK_ALL_PRS = true;

/**
 * PR labels that make flakiness detection blocking. A team opts in by adding its GitHub label here.
 */
export const BLOCKING_LABELS: readonly string[] = [
  "Team:Core/Infra",
  "Team:Distributed",
];

export interface NonBlockingTest {
  /** Fully qualified class name, matched exactly against the JUnit `classname` attribute. */
  className: string;
  /** Without it, the entry covers every method of the class. */
  method?: string;
  /** Why the entry exists; shown in the annotation's table, so one line without `|`. */
  reason: string;
}

/**
 * Tests whose failures never fail the build, for any reason, including a detection bug nobody understands
 * yet. Their failures are counted as exempted rather than real, so a job whose only failures are exempted is
 * never `flaky_detected`, and nothing about blocking has to know about this list.
 *
 * Give every entry a `reason`, ideally linking a tracking issue. Keep the list short and temporary: remove an entry
 * once the test survives repeated runs.
 */
export const NON_BLOCKING_TESTS: readonly NonBlockingTest[] = [
  {
    className: "org.elasticsearch.search.aggregations.metrics.TopHitsIT",
    method: "testSortOnFieldMappedInOneIndexWithIncompatibleUnmappedType",
    reason:
      "Creates `top_hits_sort_mapped` and `top_hits_sort_unmapped` in a suite-scoped cluster and never deletes them, so every repeat fails because they already exist.",
  },
  {
    className: "org.elasticsearch.xpack.rank.rrf.RRFRankCoordinatorCanMatchIT",
    method: "testCanMatchCoordinator",
    reason: "Creates `time_index` in a suite-scoped cluster and never deletes it, so every repeat fails because it already exists.",
  },
  {
    className: "org.elasticsearch.search.aggregations.metrics.StatsIT",
    method: "testScriptCaching",
    reason: "Creates `cache_test_idx` in a suite-scoped cluster and never deletes it, so every repeat fails because it already exists.",
  },
  {
    className: "org.elasticsearch.compute.operator.FailureCollectorTests",
    method: "testTransportExceptions",
    reason: "Asserts transport address port 1, which only the first iteration gets from ESTestCase's static port counter.",
  },
];

/**
 * The {@link NON_BLOCKING_TESTS} entry covering a test, if any. `method` is the seed-stripped testcase name; an
 * entry's `method` also matches its parameterised variants (`testFoo {p0=x}`), but not another method sharing
 * its prefix (`testFooBar`).
 */
export function findNonBlockingTest(
  className: string,
  method: string,
  list: readonly NonBlockingTest[] = NON_BLOCKING_TESTS
): NonBlockingTest | undefined {
  return list.find(
    (e) => e.className === className && (e.method === undefined || method === e.method || method.startsWith(`${e.method} {`))
  );
}

/**
 * The exit code the analyze step uses to report proven flakiness, and the only one never-fail.sh
 * propagates when given `--hard-fail-rc`.
 *
 * It is deliberately distinct from every code that can reach the wrapper for a reason other than a
 * failing test - `timeout`'s 124 and 137, gradle's 1, and the 2 the wrapper itself uses for a malformed
 * invocation - so that a red PR means exactly one thing. Propagating any non-zero code instead would
 * redden a labeled PR when the analyze step crashed or overran, which is the sort of false failure the
 * whole outcome taxonomy exists to keep off PRs.
 */
export const FLAKINESS_PROVEN_EXIT_CODE = 42;

/**
 * Which of a build's PR labels opt it into blocking, empty when none do. Pure: the caller supplies the raw
 * `GITHUB_PR_LABELS` value, comma-separated as Buildkite sets it.
 *
 * Returns the matched labels rather than a boolean so the analyze step can name the label that blocked a
 * PR, which is the one thing a blocked developer needs in order to disagree with it.
 *
 * Matching is exact, as in .buildkite/scripts/pull-request/pipeline.ts. Buildkite captures the variable
 * when the build is created, so labelling an open PR takes effect on its next build.
 */
export function matchedBlockingLabels(labels: string): string[] {
  return labels
    .split(",")
    .map((label) => label.trim())
    .filter((label) => BLOCKING_LABELS.includes(label));
}
