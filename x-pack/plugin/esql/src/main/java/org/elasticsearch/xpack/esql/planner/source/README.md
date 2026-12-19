# Source-local computation: target architecture

Status: draft for discussion. Nothing in this package is wired into planning or execution, and nothing here changes behavior.
Every name is a proposal. The point is to agree on the responsibilities and the boundaries between them, not on class names.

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

- Each operation has its own rule (`PushResidualToSourcePass`, `PushEvalToSourcePass`, `PushCountToSourcePass`,
  `CarryLoadedColumnsToSource`, `CarryAggregatedColumnsToSource`), and each rule checks for itself whether the source can take it.
  The checks overlap but differ: a residual filter can read a metadata field, a computed column cannot.
- `EsQueryExec` grows a field for each operation: `residualFilter`, `runsPass`, the carried columns in its output, and
  `computedColumns`. `EsStatsQueryExec` gets its own `residualFilter`. The aggregation fusion is decided later still, in
  `LocalExecutionPlanner`, and is not visible in the plan at all.
- The dependencies between values are implicit. A filter above an `EVAL` is moved into the source with the `EVAL`'s definitions
  inlined, so a computed column is evaluated once by the filter and again for the output (a limitation #169888 lists).
- The only ordering decision is that conjuncts that read fewer fields run first. The `OR` split is decided per shard, at operator
  construction, in `ResidualNode`.

As more operations become eligible, the interactions between rules and the responsibilities of `EsQueryExec` grow with them.

## What this is not

It is not a second compute engine inside the source, and not a second physical plan framework. The source keeps using the
compute engine's existing parts: Lucene queries and weights, block loaders, the evaluators `EvalMapper` builds, `Page` and
`Block`, and the aggregators the planner already builds. What is proposed is a coherent way to plan and schedule those parts
within the source boundary.

It also does not commit to a linear stage model. Whether the stages form a sequence, a tree of predicate branches or a DAG is an
open question, and so is whether the existing `SourcePass`, `PassStage`, `ResidualNode` and `EsQueryExec` can be extended to
carry this model instead of adding new types.

## Target layers

```
PhysicalPlan                 general execution strategy: exchanges, sorts, limits, joins, ...
  │
SourcePlanner                what the source takes: fusion, dependencies, capabilities, costs
  │
SourcePlan                   declarative description of the computation inside the source
  ├─ SourceStage             one step: select, load, filter, compute, aggregate
  ├─ SourceSchema            what can be loaded, what is loaded, what is computed
  ├─ ValueDependencies       producer, consumers and lifetime of each value
  └─ ExecutionRequirements   what the plan above needs: doc ids, scores, order, limit
  │
SourceCompiler               per shard: lowering to executable stages and operator factories
  │
SourcePass                   runtime: windows, batches, selections, blocks, existing evaluators
  │
Driver / Operator / Page / Block
```

The split mirrors the one ES|QL already has between physical plans and operators: `SourcePlan` describes the source computation,
`SourcePass` executes it.

## Contracts

| Contract | Responsibility | Today |
|---|---|---|
| `SourcePlan` | Describe the computation inside the source | fields of `EsQueryExec` and `EsStatsQueryExec` |
| `SourceStage` | Describe one step and its inputs, outputs and effect on the docs in play | conjuncts, `Alias`es, carried attributes |
| `SourcePredicate` | Describe a filter as a tree of Lucene and evaluated leaves | `ResidualNode` (#168134) |
| `SourceSchema` | Account for every value the plan reads or produces | spread over the rules |
| `ValueDependencies` | Producer, consumers and lifetime of each value | implicit; `Batch` caches loaded fields by name |
| `ExecutionRequirements` | What the plan above needs from the source | `canRunPass` and per-rule checks |
| `SourceCapabilities` | What a source, or one shard, can run natively, load or evaluate | `LucenePushdownPredicates`, `loadable`, per-rule checks |
| `SourceCostModel` | Selectivity and cost of a stage | conjuncts sorted by number of fields read |
| `SourcePlanner` | Decide what to fuse, push down or leave to ordinary operators | the five rules and `LocalExecutionPlanner` |
| `SourceCompiler` | Turn a plan into executable stages per shard | `EsPhysicalOperationProviders#passSource` |
| `SourcePass` | Run the stages and own the runtime state | `SourcePass`, `PassBatches`, `Batch` (#169888) |
| `SourceStageProfile` | Report what each stage did | nothing yet |

The interfaces in this package are intentionally incomplete. Three signatures show the shape:

```java
interface SourceStage {
    AttributeSet inputs();
    List<Attribute> outputs();
    DocEffect docEffect();          // KEEPS, NARROWS or REDUCES the docs in play
}

interface SourcePlan {
    List<Attribute> output();
    List<SourceStage> stages();     // not an execution order
    SourceSchema schema();
    ValueDependencies dependencies();
    ExecutionRequirements requirements();
}

interface SourceCompiler {
    Compiled compile(SourcePlan plan, SourceExecutionContext context);   // Compiled ~ PassSource today
}
```

## Invariants

These matter more than the interfaces.

1. **Reuse ES|QL expression semantics and evaluators.** A stage evaluates an `Expression` with the evaluator `EvalMapper` builds
   for it, never a reimplementation.
2. **Keep attribute identity.** A value inside the source is the same `Attribute` (same `NameId`) as outside it, so `Layout`,
   the plan above and the plan consistency checks need no translation.
3. **Make loaded and computed values reusable.** A field is loaded once and a value computed once per batch, whatever reads them:
   a filter, another computed value, an aggregation or the output.
4. **Separate planning from execution.** The planner decides what runs in the source. The compiler decides how, per shard, and
   decides nothing else.
5. **Support shard-specific strategies.** Shards of one query can differ in mappings and indexing. A predicate can be a Lucene
   leaf on one shard and an evaluator on another, and both must keep the same docs.
6. **Preserve nulls, warnings and multivalued semantics.** A doc passes a filter only when the predicate is a single true value.
   `NOT` keeps the false docs, not the complement of the true ones. A stage evaluated on fewer docs may raise fewer warnings than
   the separate operator would, never more or different ones. Approximate (recheck) translations are always rechecked.
7. **Allow the ordinary operators as a fallback.** Taking nothing is always valid, and a plan the source cannot take keeps its
   ordinary operators unchanged.
8. **Make block ownership and memory accounting explicit.** The runtime pass owns every block it loads or computes and releases
   it when the window moves or the pass closes. Memory a Lucene scorer charges to the breaker is charged inside the scope the
   operator releases. Every listener and every reservation is released on every path, including failures.

## Examples

### A residual filter

```
FROM idx | WHERE k == "x" AND a > b
```

```
Select(k == "x")                 Lucene query
Load(a), Load(b)
Filter(Evaluated(a > b))         NARROWS
output: [doc]
```

### Dependencies between filters, computed values and an aggregation

```
FROM idx | EVAL x = a + b | WHERE x > 100 | EVAL y = x * 2 | STATS SUM(y) BY k
```

```
Select(match_all)
Load(a), Load(b)                 for every doc Lucene matched
Compute(x = a + b)               KEEPS     reads a, b
Filter(x > 100)                  NARROWS   reads x
Compute(y = x * 2)               KEEPS     reads x, only for the docs that passed
Load(k)                                    only for the docs that passed
Aggregate(SUM(y) BY k)           REDUCES   reads y, k
output: [SUM(y), k]              only the aggregation leaves the source
```

From the dependencies alone the planner knows that `a` and `b` are loaded once, `x` is computed once (not once inlined in the
filter and again for the output), `y` and `k` are produced only for the docs that passed, and `a`, `b` and `x` can be released
once `y` is computed.

### A disjunction that differs per shard

```
FROM idx | WHERE k == "x" OR a > b
```

```
Filter(Or(Native(k == "x", exact), Evaluated(a > b)))     on a shard where k is indexed
Filter(Evaluated(k == "x" OR a > b))                      on a shard where it is not
```

The planner builds one plan. The compiler lowers it per shard from that shard's `SourceCapabilities`, which is what
`ResidualNode` does today.

### A negation

```
FROM idx | WHERE NOT (k == "x" OR a > b)
```

With #169889 this becomes `NOT k == "x" AND NOT a > b`: the first is a Lucene leaf behind its single-value guard, the second is
evaluated. A `Not` over an `And` of a Lucene leaf and an evaluated leaf cannot be lowered to "complement of what the child kept",
because a doc for which the child is null must stay rejected. It needs either a runtime that tracks the false docs as well as the
true ones, or it stays one evaluated expression.

### A count

```
FROM idx | WHERE a > b | STATS COUNT(*)
```

```
Select(match_all), Load(a), Load(b), Filter(a > b), Aggregate(COUNT(*))
```

The compiler recognizes an `Aggregate` that counts docs and needs no value, and runs it by adding up the docs each window keeps,
as #168003 does with `LuceneCountOperator`. A count with no filter at all keeps the `Weight.count` shortcut.

## How the current PRs map onto the target

| PR | Target responsibility |
|---|---|
| #169888 | `Filter` stages with `Native` and `Evaluated` leaves; the runtime `SourcePass`, `Batch` and `Selection` |
| #168134 | `SourcePredicate.Or`, and per-shard lowering in the compiler |
| #169889 | predicate normalization before the planner builds `SourcePredicate`s |
| #168003 | `Aggregate` that counts docs, compiled to the count source |
| #168004 | `Compute` stages, and reuse of loaded fields across stages and output |
| #168005 | `Aggregate` stages, compiled to the aggregating source |

None of them needs to change to land. Each is a piece of the target.

## Open questions

- **Linear, tree or DAG.** Is a sequence of stages, with branching only inside `SourcePredicate`, enough? Or does an `OR` whose
  branches compute different values need branching at the stage level?
- **Document-set semantics.** Does the runtime track only the docs kept, or also the docs decided false, so `NOT` can be composed
  over any predicate?
- **Value lifetime.** Is releasing blocks as soon as `ValueDependencies` says they are dead worth it, or is releasing everything
  at the end of each window enough?
- **Where the plan lives.** A field of `EsQueryExec` that replaces `residualFilter`, `runsPass` and `computedColumns`, or a
  physical node of its own? The plan is built on the data node, during local physical optimization, so it needs no wire format.
- **Planner and rules.** Is `SourcePlanner` one rule that replaces the five rules, or do the rules stay and target `SourcePlan`
  instead of `EsQueryExec` fields?
- **Cost model inputs.** What can `SearchStats` give per shard (doc counts, min and max, single-valuedness), and is a profile of
  earlier runs a usable input?

## Migration

Each step is behavior-preserving or changes behavior in one place, and can land on its own:

1. **Explicit dependencies.** Let a residual filter read a column the source computes instead of inlining its definition, and
   schedule filters and computed values from their dependencies. This removes the duplicate evaluation #169888 lists, and is the
   first user of a small `SourcePlan`-like description inside `passSource`.
2. **One description.** Replace `residualFilter`, `runsPass`, the carried columns and `computedColumns` on `EsQueryExec` (and
   `residualFilter` on `EsStatsQueryExec`) with one source plan value, without changing what the rules decide.
3. **One capability check.** Fold `canRunPass`, `loadable` and the per-rule checks into `SourceCapabilities`, so every rule
   accepts and refuses the same things for the same reasons.
4. **Predicate trees.** Generalize `ResidualNode` into `SourcePredicate` and decide on `NOT` from the document-set question above.
5. **Profiling.** Report `SourceStageProfile`s in the source operator's status, before any cost-based decision.
6. **Costs.** Order stages, and decide whether a stage runs in the source at all, from `SourceCostModel`, starting from the current
   heuristic.
