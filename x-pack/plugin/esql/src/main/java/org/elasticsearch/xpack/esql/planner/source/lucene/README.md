# Source-local computation: target architecture

Status: draft for discussion. Nothing in this package is wired into planning or execution, and nothing here changes behavior.
Every name is a proposal. The point is to agree on the responsibilities and the boundaries between them, not on class names.

The design is meant to guide development, but the planning types (`SourcePlan`, `SourcePredicate`, `SourceCapabilities`,
`ExecutionRequirements`, `SourceOutput`, `SourcePlanner`, `SourceCompiler`) are not stable: they get revised when the minimal source
plan meets real code. The runtime types they compile to (`PassStage`, `PassBatches.Sink`, `PassSource`, from #169888) are more
mature, so the planning types are written from them inward: each says what the compiler needs to build the runtime ones.

## Why

The source pass PRs teach the ES|QL source to run more of the plan above it, one batch of docs at a time, inside the source
operator:

| PR | What the source takes |
|---|---|
| [#169888](https://github.com/elastic/elasticsearch/pull/169888) | the whole `WHERE`: Lucene runs what it can, the rest is evaluated on the docs Lucene matched |
| [#168134](https://github.com/elastic/elasticsearch/pull/168134) | the exact branches of an `OR` as Lucene leaves, per shard |
| [#169889](https://github.com/elastic/elasticsearch/pull/169889) | `NOT (a OR b)` rewritten to `NOT a AND NOT b`, so more of it reaches Lucene |
| [#168003](https://github.com/elastic/elasticsearch/pull/168003) | an ungrouped `COUNT(*)` over a residual filter |
| [#168004](https://github.com/elastic/elasticsearch/pull/168004) | an `EVAL` directly above the source, as computed columns |
| [#168005](https://github.com/elastic/elasticsearch/pull/168005) | a `STATS` fed by the source, without emitting rows |

They build the execution capabilities incrementally, and that is the right way to deliver them. This document is about the
information model that controls those capabilities, which is spread across the PRs today:

- Seven places decide: `PushResidualToSourcePass`, `PushEvalToSourcePass`, `PushCountToSourcePass`,
  `CarryLoadedColumnsToSource`, `CarryAggregatedColumnsToSource`, `EsPhysicalOperationProviders` and `LocalExecutionPlanner`.
  Each rule checks for itself whether the source can take an operation. The checks overlap but differ: a residual filter can read
  a metadata field, a computed column cannot.
- `EsQueryExec` grows a field for each operation: `residualFilter`, `runsPass`, the carried columns in its output, and
  `computedColumns`. `EsStatsQueryExec` gets its own `residualFilter`. The aggregation fusion is decided in
  `LocalExecutionPlanner` and is not visible in the plan.
- The dependencies between values are implicit. A filter above an `EVAL` is moved into the source with the `EVAL`'s definitions
  inlined, so a computed column is evaluated once by the filter and again for the output (a limitation #169888 lists).
- The only ordering decision is that conjuncts that read fewer fields run first. The `OR` split is decided per shard, at operator
  construction, in `ResidualNode`.

Each new capability interacts with the existing ones. The goal is to make source-local execution one coherent optimization
capability, and the main risk to avoid is building a second query planner inside the source operator.

## What this is not

- Not a second compute engine. The source keeps using Lucene queries and weights, block loaders, the evaluators `EvalMapper`
  builds, `Page` and `Block`, and the aggregators the planner already builds.
- Not a second physical plan framework. The source plan is one immutable value on the existing source node, with a deliberately
  bounded scope: the general physical planner keeps exchanges, sorts, joins, distributed aggregation and the execution topology.
- Not a general executable DAG. Stages are ordered transformations; branching lives inside predicate trees.

## Scope and future extensibility

The initial architecture targets Elasticsearch indices backed by Lucene. It establishes the planning, compilation and execution
contracts required for source-local computation over Lucene documents.

External datasets, including Parquet, have similar opportunities for predicate evaluation, late materialization, computed columns
and aggregation. Their storage and execution models differ, and supporting them is outside the initial scope. The model was
checked against them only conceptually: `FilterPushdownSupport` already classifies a predicate as exact, recheck or not pushable,
a pushed filter is translated again for each file's schema much as a predicate is lowered per shard, and #167998 evaluates the
part Parquet cannot push on the pages it emits.

As source-local execution evolves across multiple source types, we expect to identify and extract common abstractions from
concrete implementations. The current design preserves the separation between computation semantics and source-specific execution
to facilitate that evolution. That is why these types live in `planner.source.lucene`: `planner.source` is left for the shared
abstractions once a second source needs them.

## Target layers

```
PhysicalPlan                    general execution strategy
  │
LocalPhysicalPlanOptimizer      existing Lucene pushdowns, then:
  │
SourcePlanner                   one coordinated fusion decision, from reusable eligibility checks
  │                             │
EsQueryExec + SourcePlan        remaining ordinary operators
  │
SourceCompiler                  per shard, within the planner's guarantees
  │
SourcePass                      batch and selection; load and compute values; evaluate predicates
  │
SourceOutput                    rows │ count │ existing aggregator
```

## Values on selections

The unit of source-local computation is **a value on a selection of docs**. A stage has two kinds of dependencies:

| Dependency | Says |
|---|---|
| value | which attributes the stage reads |
| selection | which docs the stage runs on |

Value dependencies alone are not enough. A filter produces no value, it produces a selection, so in
`WHERE a > b | STATS COUNT(*)` nothing but the selection ties the count to the filter. The selection is also what says that a
field read only by the output is loaded after the filter, not before it.

```
S0 = Select(query)
a  = Load(a, S0)
b  = Load(b, S0)
x  = Compute(a + b, S0)
S1 = Filter(x > 100, S0)
y  = Compute(x * 2, S1)
k  = Load(k, S1)
out: Aggregate(SUM(y) BY k, S1)
```

At runtime there is one selection per window that each filter narrows in place (`Batch` and `Selection` in #169888), so `S0`,
`S1`, ... name points in that sequence; they are not separate doc sets to materialize. The branches of an `OR` fork and rejoin
selections inside one filter (`OrStage` in #168134), where no other stage can see them, so a value a branch computes is scoped to
that branch.

### Reusing values

A value is reused when the selection it was materialized on covers the selection its consumer runs on. `Batch.column` already
does this for loaded fields: it keeps the positions still in play from a cached block, and reloads the field when the cached docs do
not cover the docs asked for. That happens with `WHERE k == "x" OR a > b | STATS SUM(a)`: the evaluated branch loads `a` only for
the docs Lucene did not match, and the aggregation needs it for every doc that passed. Loading upfront, reloading, or loading only
the missing positions and merging are all reasonable; which is best depends on the workload, and the profile should show which
happened.

A computed value is different: the source cannot reload it. **A computed value must be computed on a selection that covers every
stage and output that reads it.** A plan that breaks this is invalid, not slower, and `SourcePlan` cannot be built with it.

## Output strategies

Stages transform one batch at a time. Reduction keeps state across batches, segments and shards, has partial and final modes,
owns grouping memory, finishing and draining, and has its own constraints on parallel workers. So it is not a stage but the
**output** of the source:

| `SourceOutput` | What leaves the source | Today |
|---|---|---|
| `Rows` | pages of the selected docs' columns, with doc ids if fields are extracted later | #169888, #168004 |
| `Count` | the number of selected docs, without loading a value | #168003 on `LuceneCountOperator` |
| `Aggregate` | the existing aggregation over the selected docs; its output is `AggregateExec#output()`, intermediate attributes in partial modes | #168005 on `LuceneAggregatingOperator` |

The planner's existing aggregation machinery stays in charge of modes, intermediate layouts and parallel promotion.

## Who decides what

| Decision | Owner |
|---|---|
| whether to fuse an operation | `SourcePlanner` |
| whether removing an ordinary operator is safe | `SourcePlanner` |
| the output the plan above needs | `SourcePlanner` |
| the legal order of stages | `SourcePlanner` |
| Lucene leaf or evaluator, per shard | `SourceCompiler` |
| the order among interchangeable stages | `SourceCompiler` |
| evaluators, readers, operator factories | `SourceCompiler` |
| block ownership and release | `SourcePass` |

Fallback is decided before removing anything. Once the planner has removed a `FilterExec`, a shard that cannot run the predicate
cannot put it back. So the planner establishes that every stage it takes has a valid implementation on every shard of the query:
the evaluated form, checked with the capabilities of all the shards together. The compiler can only upgrade a leaf to a Lucene
query on a shard that supports it, never fail to run it. This is what #168134 does today: a branch is a Lucene leaf on a shard
only when that shard translates it exactly, and is evaluated otherwise.

## API contracts

The contract the interfaces are reviewed against:

> The planner produces a valid, immutable description of source-local computation. The compiler specializes that description for
> a shard while preserving its semantics, value identities and output schema. The runtime executes the compiled computation within
> explicit selection and resource ownership boundaries. Every optimization remains observationally equivalent to the ordinary
> execution path under the documented warning semantics.

Each boundary below states what crosses it and what the side that receives it may rely on.

### Planner to plan

`SourcePlanner` and `SourcePlan`.

- The planner answers `NotTaken(refusals)` or `Taken(plan, remainder, refusals)`. With `Taken`, the remainder over the plan is
  equivalent to the subtree it replaces: the same output attributes in the same order, the same rows, and no warning the subtree
  would not raise. `NotTaken` is always a valid answer.
- A `SourcePlan` is immutable and cannot be built invalid. Its constructor checks that every stage runs on `ALL` or on a selection
  an earlier filter produced; that every value is produced once, before any stage reads it; that every computed value covers the
  stages and output that read it; and that every output column is produced.
- Every predicate leaf is at least `EVALUATED` on every shard: `SourcePredicate.Leaf` cannot be built `UNSUPPORTED`. Every computed
  expression is computable on every shard.
- The planner takes nothing it cannot satisfy in `ExecutionRequirements`: no stages when the plan above reads `_score`, or relies
  on any order.

### Plan to compiler

`SourceCompiler`.

- `SourcePredicate` is logical: which docs pass, and what every shard guarantees for each leaf. The compiler picks, per shard,
  whether a leaf runs as a Lucene query or its evaluator, never weaker than the leaf's `everyShard`. That per-shard physical tree
  is what `ResidualNode` builds in #168134, lowered into the runtime stages.
- `SourceCapabilities` compose by one rule: the answer for every shard is the weakest answer of any one shard, so one shard is
  never weaker than what the planner relied on. Questions are asked per leaf; the planner composes the answers into the predicate.
- Compiling is total for a plan the planner accepted. The ordinary operators are already gone, so a failure is a planner bug.
- It keeps semantics, value identities (every `Attribute` keeps its `NameId`) and the output schema.
- What it builds (`PassSource` today) is built once per shard, shared by the drivers that read the shard, and owns nothing that
  needs releasing. Each driver builds its own runtime pass from it.

### Compiler to runtime

`PassSource`, `PassStage`, `Batch` and `Selection`, from #169888. These are the most mature contracts:

- a `PassStage` runs on the docs of one window still in play and only narrows them;
- `PassBatches.Sink` receives the docs that passed and the blocks loaded for them, owns the blocks, and can stop the run;
- the runtime pass owns every block it loads or computes, releases them when the window moves or the pass closes, and is closed by
  the operator that built it, on every path.

Two need tightening before computed values move through them:

- **Value identity is a string.** `Batch` keys columns by field name, so a computed column needs an invented key. The compiler
  should give each attribute an integer slot, and `Batch` should index by slot.
- **`Selection` exposes its array.** `Batch.column` decides to reuse a cached block because the docs array is the same object, so
  copying or rebuilding the array silently stops reuse. A version that changes whenever the selection narrows would make the rule
  explicit, and the array could be read-only.

### Runtime to operator and profile

`SourceOutput` and `SourceStageProfile`.

- Every output fixes its page layout, in the order of `SourceOutput#output()`, which the `Layout` above is built from:
  - `Rows`: the doc block first when the plan above extracts more fields, then one block per column;
  - `Count`: the intermediate state of `COUNT(*)`, a long count and a boolean that is always true, as `LuceneCountOperator` emits it;
  - `Aggregate`: the blocks of `AggregateExec#output()`, intermediate in partial modes, as the existing operators lay them out.
- An output keeps its state across batches, segments and shards. Finishing and draining stay with the operator, as today.
- The profile reports each stage against its index in `SourcePlan#stages()`, which the compiler carries into the runtime stage, so
  profiles of all shards and drivers add up and map back to the plan. #171154 reports a first version keyed by the runtime stage's
  description, until plans give stages an index.

### Types

| Type | Responsibility | Today |
|---|---|---|
| `SourcePlan` | stages, output and requirements; valid by construction; derives what is loaded, what is computed and who produces what | fields of `EsQueryExec` and `EsStatsQueryExec` |
| `SourceStage` | `Load`, `Compute` or `Filter`, each with its inputs and its selection | conjuncts, `Alias`es, carried attributes |
| `SourcePredicate` | the logical tree of a filter, with what every shard guarantees for each leaf | the residual filter; per shard, `ResidualNode` (#168134) |
| `SourceOutput` | `Rows`, `Count` or `Aggregate`, with their page layout | three operators and three decision points |
| `SourceCapabilities` | what all shards, or one shard, can run natively, load or evaluate, per leaf | `LucenePushdownPredicates`, `canRunPass`, `loadable`, per-rule checks |
| `ExecutionRequirements` | the attributes, order and limit the plan above needs | per-rule checks |
| `SourcePlanner` | the fusion decision: taken or not, with refusal reasons | the five rules and `LocalExecutionPlanner` |
| `SourceCompiler` | per-shard lowering within the planner's guarantees | `EsPhysicalOperationProviders#passSource` |
| `SourcePass` | run the stages, own the blocks | `SourcePass`, `PassBatches`, `Batch` (#169888) |
| `SourceStageProfile` | what each stage did | #171154, by description |

The stages are the single source of truth. What earlier drafts kept as a separate schema and dependency graph is derived from
them, so there is one representation to keep consistent. A cost model is deferred until profiles exist.

## Invariants

1. **Reuse ES|QL expression semantics and evaluators.** A stage evaluates an `Expression` with the evaluator `EvalMapper` builds
   for it, never a reimplementation.
2. **Keep attribute identity.** A value inside the source is the same `Attribute` (same `NameId`) as outside it, so `Layout`, the
   plan above and the plan consistency checks need no translation.
3. **Reuse values whose selection covers the consumer.** Avoid loading and evaluating again where that is cheaper and safe. A
   computed value must be computed on a selection that covers all its consumers.
4. **Separate planning from execution.** The planner decides what runs and in which legal orders. The compiler specializes per
   shard within that, and decides nothing else.
5. **Guarantee every shard before fusing.** Every fused stage has an evaluated implementation valid on every shard.
6. **Preserve nulls, warnings and multivalued semantics.** A doc passes a filter only when the predicate is a single true value.
   `NOT` keeps the false docs, not the complement of the true ones. A stage evaluated on fewer docs may raise fewer warnings than
   the separate operator would, never more or different ones. Approximate (recheck) translations are always rechecked.
7. **Allow the ordinary operators as a fallback.** Taking nothing is always valid.
8. **Make block ownership and memory accounting explicit.** The runtime pass owns every block it loads or computes and releases
   it when the window moves or the pass closes. Memory a Lucene scorer charges to the breaker is charged inside the scope the
   operator releases. Everything is released on every path, including failures.

## Examples

### A residual filter

```
FROM idx | WHERE k == "x" AND a > b
```

```
S0 = Select(k == "x")
a = Load(a, S0); b = Load(b, S0)
S1 = Filter(Leaf(a > b, EVALUATED), S0)
out: Rows(S1, docIds, [])              doc ids, for the field extraction above
```

### A disjunction that differs per shard

```
FROM idx | WHERE k == "x" OR a > b
```

```
S1 = Filter(Or(Leaf(k == "x", EVALUATED), Leaf(a > b, EVALUATED)), S0)
```

`k == "x"` is `EVALUATED` for every shard because one shard does not index `k`. The compiler lowers the one logical plan per shard:

```
OrStage(NativeStage(k:x), ExpressionStage(a > b))       on a shard where k is indexed
OrStage(ExpressionStage(k == "x"), ExpressionStage(a > b))   on a shard where it is not
```

### A negation

```
FROM idx | WHERE NOT (k == "x" OR a > b)
```

#169889 normalizes this to `NOT k == "x" AND NOT a > b`: the first is a Lucene leaf behind its single-value guard, the second is
evaluated. A `NOT` over a mix of a Lucene leaf and an evaluated leaf that cannot be normalized stays one evaluated expression,
because selections track only the true docs and a doc for which the child is null must stay rejected.

### A count

```
FROM idx | WHERE a > b | STATS COUNT(*)
```

```
S1 = Filter(a > b, S0)
out: Count(S1, count, seen)            adds up the docs each window keeps
```

## Decisions

| Question | Decision |
|---|---|
| Linear, tree or DAG? | Ordered stages, predicate trees, and value and selection dependencies. No general executable DAG. |
| Track the false docs for `NOT`? | No, true docs only. Normalize safe negations; evaluate the others whole. |
| Release blocks early? | Not yet. Blocks are owned per window; release earlier only when profiles show it pays. |
| Where does the plan live? | On `EsQueryExec`, replacing `residualFilter`, `runsPass`, the carried columns and `computedColumns`, with an explicit output for count and aggregation. |
| One planner or several rules? | One coordinated fusion decision, built from small reusable eligibility checks and transformations. |
| Cost model? | Deterministic heuristics and profiling first; a cost model once real workloads are measured. |
| Serialization? | None, while the plan is built only during data-node local optimization. |

## Observability and performance

Fusion removes operators from the profile, so profiling comes before any scheduling decision. Per stage and driver
(`SourceStageProfile`):

- docs in and out of each stage: actual selectivity;
- docs evaluated per predicate branch: whether short-circuiting works;
- values loaded, reused and reloaded: whether late materialization and reuse work;
- time per stage and peak block memory held by the batch;
- for the planner, why each operation was refused.

Fewer operators is not automatically faster. Benchmarks should cover the cases fusion could make slower: very selective Lucene
queries, high-cardinality grouping, expensive field loads and residual filters that keep most docs.

## How the current PRs map onto the target

| PR | Target responsibility | Note |
|---|---|---|
| #169888 | `Filter` stages; the runtime `SourcePass`, `PassStage`, `Batch` and `Selection` | essential foundation |
| #168134 | `SourcePredicate.Or`, and per-shard lowering in the compiler through `ResidualNode` | complex selection semantics |
| #169889 | predicate normalization before the planner builds predicates | belongs with predicate optimization |
| #168003 | `SourceOutput.Count` | specialized output |
| #168004 | `Compute` stages, reuse of loaded fields | exposes the need for explicit dependencies |
| #168005 | `SourceOutput.Aggregate` | most significant, highest risk |

None of them needs to change to land. #168004 and #168005 should keep their representations easy to migrate.

## Migration

| Phase | Work | Priority |
|---|---|---|
| 1 | Profiling of the pass (#171154), and a randomized comparison of results and warnings with the pass on and off (in #168004 and #168005) | in review |
| 2 | A minimal `SourcePlan` on `EsQueryExec` with value and selection dependencies, replacing the per-operation fields without changing what the rules decide | immediate |
| 3 | Remove the duplicate `EVAL` computation: a filter reads the computed column instead of inlining it | high |
| 4 | One capability check and one fusion decision | high |
| 5 | `SourcePredicate` as the logical tree, `ResidualNode` as its per-shard lowering, integer value slots in `Batch` | high |
| 6 | `Rows`, `Count` and `Aggregate` outputs, absorbing `PushCountToSourcePass`, the residual on `EsStatsQueryExec` and the aggregation fusion in `LocalExecutionPlanner` | high |
| 7 | Scheduling and cost estimation from measured profiles | later |
