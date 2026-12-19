# Source-local execution over Lucene

**Design draft for [#171152](https://github.com/elastic/elasticsearch/pull/171152).** The Java types in this package
illustrate the proposal. They do not yet participate in planning or execution. This document describes the target and calls out contract changes
that the sketches still need.

The goal is to evaluate an eligible part of an ES|QL query in **one forward pass over a shard's candidates**.
Each driver advances through its assigned segment ranges in bounded windows. Within a window, Lucene and
ES|QL narrow the same set of documents. The source can then emit rows, count survivors or feed them to
an existing aggregation operator. A field may be read again. Aggregation state can outlive the window.

## What the plan must express

```esql
FROM idx | EVAL x = a + b | WHERE x > 100 | EVAL y = x * 2 | STATS SUM(y) BY k
```

The filter and `y` both need `x`. Inlining `a + b` into the filter can compute it twice for surviving
rows. A **value dependency** lets both consumers share the result. A **selection dependency** tells the
source to load `k` only for survivors. Even `COUNT(*)`, which reads no column, depends on that selection.

## Follow a query from shard to result

A retailer wants to rank regions by total losses. Consider paid orders that lost money and included
at least one unit of SKU A sold below cost. Include an order if it had high priority or if the retailer
absorbed part of the shipping cost.

```esql
FROM orders
| WHERE status == "paid"
    AND (priority == "high" OR shipping_cost > shipping_fee)
    AND NESTED_ANY(items.sku == "A" AND items.unit_price < items.unit_cost)
| EVAL loss = item_cost + shipping_cost - revenue
| WHERE loss > 0
| STATS order_count = COUNT(*), total_loss = SUM(loss) BY region
| SORT total_loss DESC, region ASC
| LIMIT 10
```

Each root document is an order. `items` is nested. All amounts are in cents. `item_cost` is the
total cost of the order's items and `revenue` includes the shipping fee. The loss is for the whole order.
Two matching items still contribute one order and one loss.

**Target plan.** The drafts implement parts of this example on separate branches.
[#168005](https://github.com/elastic/elasticsearch/pull/168005) still excludes nested predicates from
its residual pass. [#168002](https://github.com/elastic/elasticsearch/pull/168002) adds nested filtering
on top of [#169888](https://github.com/elastic/elasticsearch/pull/169888). Use this query to test the combined plan as the branches
converge.

### One possible shard plan

Assume Lucene can answer the status check exactly. In this pseudocode, `Select` denotes the existing
Lucene query and `S0` is `Selection.ALL` within its current window. The nested filter binds its fields
in a separate child batch.

```text
S0   = Select(status == "paid")
       Load(priority, S0)
       Load(shipping_cost, S0)
       Load(shipping_fee, S0)
S1   = Filter(priority == "high" OR shipping_cost > shipping_fee, S0)
S2   = Filter(NESTED_ANY(items.sku == "A" AND items.unit_price < items.unit_cost), S1)
       Load(item_cost, S2)
       Load(revenue, S2)
loss = Compute(item_cost + shipping_cost - revenue, S2)
S3   = Filter(loss > 0, S2)
       Load(region, S3)
out  = Aggregate(S3, COUNT(*), SUM(loss) BY region)
```

The source feeds the two aggregates from the same surviving orders. Grouped `COUNT(*)` belongs to
`Aggregate` here. The specialized `Count` output is for an eligible ungrouped count alone. The rest
of the physical plan merges partial results and ranks regions globally. `LIMIT 10` cannot stop a
driver after ten orders or ten local groups.

### Trace one window

Suppose this shard can answer the priority test exactly in Lucene. Five paid orders enter the window.

| Selection | Order IDs | What happened |
| --- | --- | --- |
| `S0` | 1, 2, 3, 4, 5 | Lucene selected paid orders. |
| `S1` | 1, 3, 4, 5 | High priority admits 1 and 4. The shipping comparison runs on 2, 3 and 5 and admits 3 and 5. |
| `S2` | 1, 3, 5 | Order 4 has SKU A and a below-cost item, but they are different children. Order 1 has two qualifying items. |
| `S3` | 1, 3 | The three losses are 200, 500 and −400 cents respectively. Only positive losses survive. |

The shipping comparison cached `shipping_cost` for **2, 3 and 5**. Computing `loss` needs the field
for **1, 3 and 5**. The two sets even have the same size. Using the cached block by position would
silently charge order 1 for order 2's shipping. The source must fetch the missing value or reload
the field for `S2`.

The filter and sum share the `loss` block. Only orders 1 and 3 need `region`. If both are in the
West, this window contributes **2 orders and 700 cents** to that group.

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
- Before removing a predicate from `FilterExec`, establish **where it is answered exactly**. The
  implementation must see the right rows and values and preserve the truth outcomes its consumer needs.
  Candidate pruning alone leaves a recheck obligation. The plan must identify who performs that recheck.
- The planner checks [SourceCapabilities](SourceCapabilities.java) across the local shards. For ordinary
  Lucene leaves with an evaluator fallback, the weakest shard sets the guaranteed support. A specialized
  implementation such as a nested child pass must establish its own eligibility before fusion.
- An unsupported operation stays above the source. Discovering a missing implementation after removing
  its operator is a planning error. I/O failures, cancellation and breaker trips follow normal cleanup.

## One current selection per window

**Proposed validation rule.** Each batch has its own current selection. Start with `current = S0`.
Each top-level stage reads `current`. Only a filter advances it, producing a fresh selection that
contains a subset of the current documents.
The output consumes the final `current`. Branches can fork and rejoin inside a filter. Branch selections
never escape it.

If the worked query ended in a standalone `STATS COUNT(*)`, `Count(S3, count, seen)` would be
valid. `Count(S2, count, seen)` would incorrectly include order 5. The illustrative validator checks
whether a selection is known. It also needs to check whether it is current.

A value has one producer, before its first use. A computed value must cover every consumer. The sum
reads `loss` by projecting the positions of `S3` into the block computed on `S2`. Compiling attributes
to integer slots preserves identity even when names collide. Cached blocks need explicit document coverage
and position mapping within a window. Array identity alone cannot establish either.

### What a load promises

**Proposed load contract.** A logical [Load](SourceStage.java) makes the field available on the named
selection. The compiler may defer or fuse the physical read with its consumers when semantics permit.
The current stage documentation implies eager materialization and needs to reflect this distinction.

The same logical `OR` in the worked example can run differently on two shards under
[#168134](https://github.com/elastic/elasticsearch/pull/168134).

- With an exact native priority check, Lucene can accept high-priority orders without decoding
  `priority`. The evaluator reads the shipping fields only for the remaining candidates.
- If neither branch has an exact translation, the evaluator can run the original disjunction as a
  single expression. Both shards must produce the same selection for the same input.

### Where true documents are insufficient

A filter retains only single-valued true results. For `NOT p`, it needs the false results of `p`.
A null remains null. Normalize safe cases such as `NOT (p OR q)` to `NOT p AND NOT q`, preserve
single-value guards for negated native leaves and evaluate the whole expression otherwise.

### Nested predicates run in a child scope

In [#168002](https://github.com/elastic/elasticsearch/pull/168002), `NestedAnyStage` runs ordinary
pass stages in a separate child `Batch`. In the worked example, both conditions must hold for **the
same child**. Lucene can select children matching the SKU and ES|QL evaluates the price comparison
on those children. A match marks the parent and lets later windows skip its remaining children.
Only the parent selection leaves the stage.

For `WHERE NOT NESTED_ANY(...)`, a parent passes only if every child is definitely false. A parent with
no children passes. A parent with one null result and no true match is rejected. The draft keeps the
whole child predicate and uses `ExpressionStage.keepingUnknown` because pruning to true children would
lose that distinction.

The logical [SourcePredicate](SourcePredicate.java) should retain the original predicate, nested path
and child dependencies. The parent plan must not require a parent `Load` for a child field. The compiler
can split the predicate into a native child query and a residual once it has established that both can
run in the child scope. The residual alone cannot serve as a fallback for the original predicate.

The draft handles eligible top-level conjuncts and their negations. A nested predicate inside `OR` or
`EVAL` remains outside this optimization. Projecting `ANY` would require a nullable boolean per parent.
Expanding children would change cardinality. A `flattened` key lookup stays on the parent selection.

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
| [#168002](https://github.com/elastic/elasticsearch/pull/168002) | Evaluate a child predicate in its own batch and narrow the parent selection |

1. **Establish a baseline.** Compare results and warnings with fusion enabled and disabled. Extend
   [#171154](https://github.com/elastic/elasticsearch/pull/171154) to record stage input and output, branch
   evaluations, loads, reuse, reloads, time and peak batch memory. Identify stages by index within a plan.
2. **Introduce the minimal plan.** Replace the separate fields on `EsQueryExec` while preserving existing
   eligibility decisions. Test stale selections, missing inputs, repeated producers and output layouts.
3. **Share computed values.** Verify that the worked example computes `loss` once per order in `S2` and reads
   `region` only for `S3`. Include equal-sized selections covering different orders and empty windows.
4. **Consolidate planning and compilation.** Check refusal reasons, mixed shard capabilities, native
   rechecks and null-aware negation. For nested filters, test a parent spanning multiple child
   windows and two children that each satisfy only one conjunct. Exercise cleanup on failure.
5. **Make outputs explicit.** Move count and aggregation decisions into the plan. Compare partial layouts,
   empty inputs and grouped results with ordinary execution. Check that a region can enter the global
   top ten even when it falls outside the top ten on each shard.

## What carries over to Parquet

[#167998](https://github.com/elastic/elasticsearch/pull/167998) implements residual filtering for a
second source using the external data source SPI. Consider the simpler filter
`WHERE status == "paid" AND item_cost + shipping_cost > revenue` when Parquet can push the status check.

- The reader applies native filtering. `SourceResidualFilter` identifies the arithmetic comparison
  that `SourceResidualPages` evaluates exactly on decoded pages using the compute engine's `FilterOperator`.
  Apply the row limit after this residual so that only surviving rows count.
- If a file requires a cast of `revenue` above the reader, the comparison stays in `FilterExec` so it sees
  the converted value. A native predicate that only prunes candidates also keeps its recheck in `FilterExec`.

Both implementations must establish which predicates the source answers exactly, which values are
available there and which checks remain above it. Keep `SourcePlan` in `planner.source.lucene` for now.
Parquet can make those guarantees over pages through its existing SPI without adopting Lucene document
IDs, segment readers or the shard compiler.
