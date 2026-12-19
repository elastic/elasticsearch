# Source-local execution over Lucene

**Design draft for [#171152](https://github.com/elastic/elasticsearch/pull/171152).** The Java types in this package
illustrate the proposal. They do not yet participate in planning or execution. This document describes the target and calls out contract changes
that the sketches still need.

The goal is to evaluate an eligible part of an ES|QL query in **one forward pass over a shard's candidates**.
Each driver advances through its assigned segment ranges in bounded windows. Within a window, Lucene and
ES|QL narrow the same set of documents. The source can then emit rows, count survivors or feed them to
an existing aggregation operator. A field may be read again. Aggregation state can outlive the window.

## Follow one query

```esql
FROM idx
| EVAL x = a + b
| WHERE x > 100
| EVAL y = x * 2
| STATS SUM(y) BY k
```

In the incremental implementation, pushing the filter through `EVAL` can inline `a + b` in the filter and
compute it again for surviving rows. The proposed plan makes the shared value explicit.

```text
S0  = Select(match_all)
a   = Load(a, S0)
b   = Load(b, S0)
x   = Compute(a + b, S0)
S1  = Filter(x > 100, S0)
y   = Compute(x * 2, S1)
k   = Load(k, S1)
out = Aggregate(S1, SUM(y) BY k)
```

The examples use pseudocode. `Select` denotes the source's existing Lucene query. `S0` is
`Selection.ALL` within the current candidate window. Only `Load`, `Compute` and `Filter` are stages.

Two dependencies explain the plan. The **value** dependency lets the filter and `y` share `x`.
The **selection** dependency ensures that only survivors need `k`. Even if the query ends with
`STATS COUNT(*)`, which reads no column, the count still depends on `S1`.

## Who decides what

Today the pushdown and carry rules, `EsPhysicalOperationProviders` and `LocalExecutionPlanner` each make
part of the fusion decision. The target is one coordinated decision and one immutable `SourcePlan` on
`EsQueryExec`. While the plan is built locally on the data node, it needs no transport format.

| Boundary | Contract |
| --- | --- |
| [SourcePlanner](SourcePlanner.java) | Choose the operations the source can take, the legal stage order, the output and the remaining operators. Check all shards served by this local plan before removing an operator. |
| [SourcePlan](SourcePlan.java) | Validate the sequence of selections, value dependencies and output inputs. Preserve each attribute's `NameId`. |
| [SourceCompiler](SourceCompiler.java) | Choose a per-shard implementation. Reorder only stages the planner marked interchangeable. Preserve results, attribute identities and output layout. |
| Runtime pass | Execute each window, manage temporary blocks and hand survivors to the output. Keep mutable execution state local to the driver. |
| Physical planner | Retain control of joins, sorts, exchanges, aggregation modes, parallelism and distributed execution. |

### When fusion is safe

`NotTaken(refusals)` keeps the original subtree. For `Taken(plan, remainder, refusals)`, the remainder
over the source must produce the same rows, required ordering and output attributes in the same order.
Use the ordinary ES|QL evaluators and single-value rules. Under the proposed warning policy, skipping
evaluation may suppress warnings for skipped documents. Fusion must never introduce a new warning.

- [ExecutionRequirements](ExecutionRequirements.java) describes what the consumer needs **from the source**.
  The initial pass declines work requiring scores or a specific source order. A downstream sort can
  establish its own order.
- For `WHERE p | LIMIT n`, early termination is safe once enough rows have passed every required filter.
  Moving that stop past a filter in `LIMIT n | WHERE p` changes the result. A per-driver limit requires
  a global limit above it. A limit on aggregate output generally says nothing about input rows.
- [SourceCapabilities](SourceCapabilities.java) must establish a valid implementation on every participating
  shard. For the initial predicate model, every accepted leaf has an evaluator fallback. The weakest
  shard then sets the guaranteed support. Exact native execution can replace evaluation for a filter.
  A candidate query must include every true document and be rechecked. A native-only operation would
  require a separate capability decision.
- An unsupported operation stays above the source. Discovering a missing implementation after removing
  its operator is a planning error. I/O failures, cancellation and breaker trips follow normal cleanup.

## One current selection per window

**Proposed validation rule.** Start with `current = S0`. Each top-level stage reads `current`.
Only a filter advances it, producing a fresh selection containing a subset of the current documents.
The output consumes the final `current`. Branches can fork and rejoin inside a filter. Branch selections
never escape it.

For the query above, `Count(S1, count, seen)` would count the survivors if it replaced the aggregation.
`Count(S0, count, seen)` must be rejected. The illustrative validator currently checks whether a
selection is known. It also needs to check that the requested selection is current.

A value has one producer, before its first use. A computed value must cover every consumer. For example,
`y` can read `x` by projecting the positions of `S1` into the block computed on `S0`. Compiling attributes
to integer slots preserves identity even when names collide. Cached blocks need explicit document coverage
and position mapping within a window. Array identity alone cannot establish either.

### What a load promises

Consider two shards where both can evaluate the predicate, but only one has an exact Lucene translation
for `k == "x"`.

```esql
FROM idx | WHERE k == "x" OR a > b | STATS SUM(a)
```

```text
S0  = Select(match_all)
k   = Load(k, S0)
a   = Load(a, S0)
b   = Load(b, S0)
S1  = Filter(Or(Leaf(k == "x", EVALUATED), Leaf(a > b, EVALUATED)), S0)
out = Aggregate(S1, SUM(a))
```

**Proposed load contract.** A logical [Load](SourceStage.java) makes the field available on the named
selection. The compiler may defer or fuse the physical read with its consumers when semantics permit.
For example, an exact native branch can avoid reading the corresponding field into a block. The
current stage documentation implies eager materialization and needs to reflect this distinction.

| Shard | Execution |
| --- | --- |
| Exact translation for the first branch | Lucene accepts the matching documents. Evaluate `a > b` only on the rest, then reunite the survivors in document order. |
| Neither branch translates exactly | Evaluate the original disjunction as one expression, as [#168134](https://github.com/elastic/elasticsearch/pull/168134) allows. |

Suppose Lucene accepts document 1 and the evaluator reads `a` on documents 2 and 3, accepting 3.
The sum needs `a` on **1 and 3**. The cached block for 2 and 3 is insufficient. The runtime may reload
`a` for the survivors or fill the missing positions. It must never substitute a branch's partial block
for a complete result.

### Where true documents are insufficient

A filter retains only single-valued true results. For `NOT p`, it needs the false results of `p`.
A null remains null. Normalize safe cases such as `NOT (p OR q)` to `NOT p AND NOT q`, preserve
single-value guards for negated native leaves and evaluate the whole expression otherwise.

Nested predicates exercise the same boundary. In the following conceptual example both conditions must
hold for **the same child**.

```esql
FROM orders | WHERE NESTED_ANY(items.sku == "a" AND items.qty > items.price)
```

A nested implementation can reuse the pass primitives over bounded child windows. It must map children
to parents and reduce their results before narrowing the parent selection. A parent may span windows.
A positive filter only needs a true witness. With no children, `ANY` is false and `NOT ANY` passes.
With one null result and no true match, `ANY` is null and `NOT ANY` rejects the parent.
This distinction belongs in the child-to-parent reduction. See [#168002](https://github.com/elastic/elasticsearch/pull/168002).

Projecting `ANY` would return one nullable boolean per parent. Expanding children changes row
cardinality and needs its own output contract. A key lookup on a `flattened` field stays a value
on the parent selection.

## Output and lifetime

[SourceOutput](SourceOutput.java) separates inputs consumed on the final selection from the ordered
attributes the next operator receives. `Layout` follows `output()` exactly.

| Output | What leaves the source |
| --- | --- |
| `Rows` | Optional doc ID block for later extraction, then one block per requested column. |
| `Count` | The intermediate `COUNT(*)` state, a long count followed by a boolean set to true. Keep the Lucene count shortcut when eligible. |
| `Aggregate` | The blocks of `AggregateExec.output()` in order, including intermediate attributes in partial modes. Existing operators own grouping state, finishing and draining. |

The compiler builds shareable factories. Each driver creates its own readers, evaluators and batch.
`PassBatches.Sink` borrows the selection for the callback and owns the block references it receives, including
on early stop or failure. The pass releases its own retained references on window reset or close. The
operator closes the pass on every exit path and accounts for scorer memory within its breaker scope.

## How the implementation converges

| PR | Responsibility in the target |
| --- | --- |
| [#169888](https://github.com/elastic/elasticsearch/pull/169888) | Residual filters, bounded windows, field reuse and row output |
| [#168134](https://github.com/elastic/elasticsearch/pull/168134) | Per-shard lowering of mixed disjunctions |
| [#169889](https://github.com/elastic/elasticsearch/pull/169889) | Safe predicate normalization before lowering |
| [#168003](https://github.com/elastic/elasticsearch/pull/168003) | Count the final selection |
| [#168004](https://github.com/elastic/elasticsearch/pull/168004) | Compute and carry values with explicit dependencies |
| [#168005](https://github.com/elastic/elasticsearch/pull/168005) | Feed the final selection to existing aggregators |

1. **Establish a baseline.** Compare results and warnings with fusion enabled and disabled. Extend
   [#171154](https://github.com/elastic/elasticsearch/pull/171154) to record stage input and output, branch
   evaluations, loads, reuse, reloads, time and peak batch memory. Identify stages by index within a plan.
2. **Introduce the minimal plan.** Replace the separate fields on `EsQueryExec` while preserving existing
   eligibility decisions. Test stale selections, missing inputs, repeated producers and output layouts.
3. **Share computed values.** Verify that the opening query computes `x` once per candidate and reads
   `k` only for survivors. Cover empty windows and partially cached fields.
4. **Consolidate planning and compilation.** Check refusal reasons, mixed shard capabilities, native
   rechecks and null-aware negation. Exercise early termination and cleanup on failure.
5. **Make outputs explicit.** Move count and aggregation decisions into the plan. Compare partial layouts,
   empty inputs and grouped results with ordinary execution before tuning scheduling or release policies.

Keep these contracts in `planner.source.lucene` initially. External datasets such as
[Parquet](https://github.com/elastic/elasticsearch/pull/167998) also support filtering and late materialization.
A second implementation can establish which planning contracts are shared and which depend on Lucene's
document identities, segment readers and shard capabilities.
