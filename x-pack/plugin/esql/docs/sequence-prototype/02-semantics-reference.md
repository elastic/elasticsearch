# ES|QL SEQUENCE semantics

Exact matching, retention, ordering, and error behavior of the `SEQUENCE` prototype (code as of `279587c9c6e8`).

## Terms

| Term | Meaning |
|---|---|
| **Candidate** | One row produced by a stage pipeline. When `MV_EXPAND` emits multiple rows from one document, they are **expanded siblings**. |
| **Document ordinal** | A source document's position in the shared snapshot: `(nanosecond @timestamp, _shard_doc)`. Expanded siblings share one ordinal; valid chains require strictly increasing ordinals. |
| **Listed** | A candidate currently occupying a waiting-list slot (default 8 per earlier stage and key). |
| **Remembered chain** | The single latest valid earlier chain attached to a listed middle candidate on admission, keeping those ancestors alive after they leave their own stage's list. |
| **Kept** | Any candidate that is **listed** or part of a listed candidate's **remembered chain** (still in the search pool). |
| **Substitute** | An unused, kept candidate that could replace one chosen member of a matched chain while the rest of the chain stays fixed and valid. |
| **Used** | A candidate marked consumed after a match (chosen member, substitute, or another earlier-stage row of the same document on the same key) and unavailable to later searches. |

## 1. Reading a sequence

Each stage filters and prepares its own rows and evaluates its `BY` correlation key (combining header and stage-local `BY` fields). For each final-stage row, the matcher searches backward for the newest valid chain on that key. It emits at most one row for that final candidate. The designated `PRIMARY` stage supplies the row, `MEMBER` exposes fields from other members, and `sequence_provenance` identifies the source documents.

## 2. Inputs, Stages, Ordering, and Keys

### Stage structure

```esql
SEQUENCE [BY <shared_keys>] WITHIN <total_span> PRIMARY <primary_stage>
  ( FROM <sources> [| <stage_commands>] ) [AS <stage_1>] [BY <stage_1_keys>],
  ( FROM <sources> [| <stage_commands>] ) [AS <stage_2>] [BY <stage_2_keys>] [WITHIN <gap_12>],
  ...
[| <downstream_esql_pipeline>]
```

- A query accepts two to four positive stages over local indices, aliases, or data streams (views are rejected as stage sources). Stage aliases (`AS <name>`) are optional, unique, and unquoted; stages can be referenced by alias or 1-based number. An alias cannot be an ES|QL keyword or one of a fixed list of ECS field set names such as `process` or `host`.
- A stage accepts `WHERE`, `EVAL`, `KEEP`, `DROP`, `RENAME`, `MV_EXPAND`, `DISSECT`, `GROK`, and `URI_PARTS`. `SEQUENCE` must be the top-level source command and cannot appear inside a subquery or union. Downstream commands must be single-input, except `LOOKUP JOIN`. `FORK` and `LET` are rejected. `HIGHLIGHT` after `SEQUENCE` requires an explicit `analyzer`.
- Overall `WITHIN` is mandatory. Later stages can set a gap from the previous stage, including one as long as or longer than the overall window. Durations take positive integers with fixed units from nanoseconds (`ns`) to days (`d`); a leading `+` is allowed, units are case-insensitive except standalone uppercase `M`, and the duration must fit in a signed nanosecond span.
- The request filter and caller's privileges apply to each stage's input. Indexed full-text filters must be exact top-level `AND` terms of a `WHERE` placed directly after `FROM`. An outer `OR` or `NOT` is refused, as is `METADATA _score` on a source with indexed stage search. Downstream single-field full-text functions on mapped text require an exportable analyzer that agrees across source branches.
- Stage filters can use local `IN` and `NOT IN` subqueries; a membership subquery and a stage `MEMBER` condition must appear in separate `AND` terms. Cross-cluster membership sources are rejected inside stages. Because the API request filter also applies to local membership index reads, time bounds belong inside event stages when the membership list needs its own scope.

### Keys (`BY`)

- Header keys apply to every stage, and a stage appends its own local keys after them. All stages need the same number of local components, with the same type at corresponding positions. Because local keys match by position rather than name, swapping two same-typed local keys compiles silently and changes which events pair. Duplicate field names within a combined key fail. Without any `BY`, all rows share one group.
- A key can use a stage-computed column. A null component drops the candidate. A multivalued component fails execution even if another component is null; expanding a multivalued key requires `MV_EXPAND`.
- Admitted scalar key types are `boolean`, `integer`, `long`, `unsigned_long`, `double`, `keyword`, `ip`, `version`, `date`, and `date_nanos`. Null-typed columns pass verification (and drop rows at runtime). Double keys distinguish signed zero and normalize NaNs. Malformed version values that differ only in marker bytes can normalize to the same value.
- Unmapped columns follow the request's ES|QL unmapped-field setting, except that a stage cannot load one from `_source`: `LOAD` fails verification when a stage needs it, and `NULLIFY` yields typed nulls (including under stage `KEEP` wildcards). Required source columns that need per-index type conversions on a single `FROM` fail verification (a stage union mixing `date` and `date_nanos` takes a different path; see section 5 below). Unused columns can be pruned; unsupported raw types such as `shape` are rejected if retained and must be dropped when unused. `geo_point` and `cartesian_point` are supported output types.

### Processing Order, Recency Order, and Ties

The clock is the source's original mapped `date` or `date_nanos` `@timestamp`. Different stages can use different timestamp units. Mixing the two types within one source branch fails verification even if the stage drops `@timestamp`. Missing timestamps are skipped. A fetched multivalued timestamp fails execution. A stage that overwrites `@timestamp` fails verification. A runtime or runtime-shadowed timestamp is refused when the source is searched. An alias for an ordinary mapped date field can supply the clock.

- **Processing order.** Documents are sorted by nanosecond `@timestamp`, then the shared snapshot's `_shard_doc` (the document ordinal). When one document qualifies for multiple stages, later stages are processed first, followed by typed key components in order, then expansion order. Keyword keys use Java string order, as do the display strings for IP and version keys. Every expanded row of a source document shares its document ordinal, so strict document order prevents a document from following itself in a chain.
- **Recency within a stage.** Newest document ordinal first. If a document expands to several rows, the first row produced is treated as the most recent sibling. A later sibling can itself be the row removed from a full list. Expanded indexed keyword fields use sorted, deduplicated indexed values.
- **Across executions.** Equal-timestamp order depends on shard layout and can change between snapshots. In Secondary Logon, splitting from one to ten primaries changed the order of tied events and removed the match in both engines in two windows. Relative date math uses a fixed request clock throughout one execution. External runtime inputs can still change between pages. [Tie evidence](05-prototype-capabilities-and-evidence.md#rule-behavior).

## 3. Exact matching contract

### Window and validity conditions

For a final candidate with key `k`, a valid chain contains that candidate and one kept, unused row on `k` for each earlier stage. Its source document ordinals must be strictly increasing. The final timestamp minus the first timestamp must be within the overall span. Each configured gap must hold between adjacent members. Both limits are inclusive and use nanosecond arithmetic. Every cross-event stage condition must return a single `true`. False, null, and multivalued results reject the chain.

### Selection Order (Lexicographically Latest From the Back)

Compare valid chains starting with their penultimate member. Prefer the most recent candidate at that stage. If those candidates tie, compare the previous members until one chain wins. For example, if both `(A1, B2, C)` and `(A2, B2, C)` fit, and `A2` is newer than `A1`, select `(A2, B2, C)`.

### Consumption

When a match is emitted under key `k`, consumption updates state as follows:

- **Chosen members and single-member substitutes.** Mark each chosen earlier-stage member used under `k`, along with any other unused candidate that could replace one chosen member while keeping the rest of the chain fixed and valid (evaluated against the used set from before this match). For example, on a two-stage rule where two starts (`D1`, `D2`) and two finals (`E1`, `E2`) can all pair: `D1, D2, E1, E2` emits **1 match** (`E1` matches `D2` and also consumes `D1` as a substitute), whereas `D1, E1, D2, E2` emits **2 matches**.
- **Same document across earlier stages.** For every consumed member or substitute, also mark that source document's rows at every other earlier stage under `k`. Expanded siblings in the same stage remain available unless they qualify as substitutes themselves.
- **Final event stays reusable.** The final candidate's source document is not marked used, so its rows at earlier stages can still start or extend later chains (for example, `P1 -> P2` followed by `P2 -> P3`). Expanded final rows search independently and can emit several rows with the same primary document.
- **Scope and downstream filters.** Retention and consumption are scoped to the `BY` key and follow final-candidate arrival order, so changing keys or event interleaving can change match counts. A downstream `WHERE` only filters rows already emitted; it cannot undo consumption or trigger another search.

## 4. Bounded retention

Each earlier stage lists up to eight candidates per key by default. A listed middle candidate can keep one earlier chain alive after its ancestors leave their own lists. A used row keeps its slot and remembered chain until it leaves the list.

1. **Expire by the overall window.** On any new row, expire listed and remembered candidates older than that window. An outgoing per-link deadline alone cannot expire a candidate, because it can still pair with later-stage rows that are already kept; each search re-checks the gap.
2. **Admit starts.** Add the first-stage row to its list.
3. **Admit middle rows.** Search earlier kept, unused rows in newest-first order, deduplicating listed and remembered occurrences. On success, list the arriving row and attach its single latest valid chain. With no valid chain, discard the row without an additional warning. If the work limit interrupts the search, list the row without a remembered chain and count an abandoned search. An admission condition can warn or fail even when that row never yields a match.
4. **Trim the list.** Keep the newest rows. Take the new row's references before releasing the departing row's chain. Count a drop when trimming makes an in-window unused row unavailable because it is no longer listed or remembered. This can happen to the arriving row or to a remembered ancestor. Expansion consumes one slot per row.
5. **Search at the final stage.** Search the same kept pools, reevaluating all conditions on the proposed chain. Count one step for every unused candidate visited, before testing it. A completed search can emit one row and consume candidates. A search that finds no chain or exhausts its work budget consumes nothing.

With the default bound of eight, a ninth start on one key can evict a start that a later condition needs. In a two-stage chain, the match is lost if the final condition accepts only the evicted start. A start burst can also evict a candidate before a middle event arrives. Remembering a chain can save earlier candidates, but greedy consumption can also change which later matches remain possible. [Bounded-retention controls](05-prototype-capabilities-and-evidence.md#scope-and-retention).

| Stages | Maximum kept per earlier stage at the default of eight | Maximum visits per final search |
|---:|---|---:|
| 2 | 8 | 8 |
| 3 | 16, 8 | 136 |
| 4 | 24, 16, 8 | 3,208 |

The work limit is 131,072 steps per search. The default bound stays below it. For four stages, a list cap of 27 also stays below it, while a cap of 28 can reach it. Each query has one memory budget (`esql.sequence.max_memory`) for matcher state, buffers, and pages. Its default is the lower of 2% of the JVM heap and 100 MiB.

## 5. MEMBER, PRIMARY, and output

`MEMBER(stage, field)` takes an unquoted stage alias or bare 1-based integer and a field identifier. It reads the referenced stage's final output, including computed and renamed columns. Apply expressions outside it, as in `TO_LOWER(MEMBER(download, file.name))`.

| Where | What the reference can read |
|---|---|
| In a stage's final group of `WHERE` clauses | Any earlier stage, including the designated primary if it is earlier. Current-row fields are read by name before trailing projections; adjacent trailing `WHERE` clauses combine with `AND`, and only `KEEP`, `DROP`, or `RENAME` may follow. |
| Downstream of `SEQUENCE` | Any non-primary stage. Primary fields are read directly by ordinary column name; member fields are projected via `EVAL` and `KEEP`. |

Stage 1 has no earlier member. Inside stages, `BY` and commands other than the final `WHERE` group cannot use `MEMBER`, and an `AND` term that uses `MEMBER` cannot contain a full-text or scoring function. `MEMBER` is unavailable inside membership subquery bodies, including downstream, and on the right side of `LOOKUP JOIN`. Null and multivalued member fields follow ordinary ES|QL semantics.

The prototype rejects a widened `date_nanos` payload when a demanded reference still expects `date` (including when a downstream filter uses the payload and final `KEEP` drops it); cast each branch with `TO_DATE_NANOS` before the union. [Evidence](05-prototype-capabilities-and-evidence.md#fixed-in-279587c9c6e8).

### PRIMARY row and sequence_provenance

The query designates exactly one primary stage. Each emitted match gets its own result row with that stage's output and any downstream projections. Several matches can share the same source document as primary. `sequence_provenance` is a generated multivalued keyword column. Each JSON string identifies the 1-based `stage`, physical `index`, and document `id` using the source identity even if the stage changes displayed metadata. A primary stage exposing a column with that reserved name fails verification.

## 6. Warnings, Failures, and Completeness

| Message or outcome | Meaning |
|---|---|
| `No limit defined, adding default limit of [1000]` | The ordinary ES\|QL result limit applies, even on queries yielding fewer rows. |
| `SEQUENCE dropped [X] candidates at the limit of [8] per stage and key; matches may be missing` | The list bound removed in-window unused candidates. Age expiry and middle rows with no valid chain do not generate this warning. |
| `SEQUENCE abandoned [X] searches at the work limit of [131072] steps; matches may be missing` | A search did not reach a conclusion within its work budget. |

The reader can stop once the final stage is exhausted and drained, or once the first stage is exhausted and drained with no unused starts. Later-stage reads skip rows timestamped before the earliest eligible start. Once first-stage sources are exhausted, the reader can prune by known keys and skip rows beyond the latest buffered or unused start plus the overall `WITHIN`. Warnings and data errors on skipped rows may be absent.

Exhausting the memory budget fails the query with HTTP 429. The reader requires a complete point-in-time (PIT) snapshot and fails on event-search shard failures or timeouts even with `allow_partial_results=true`. Field discovery and local membership subqueries follow ordinary ES|QL handling: with `allow_partial_results=true`, a failed membership shard can change matches while returning `is_partial: true`. A streaming caller can receive earlier rows before a terminal error. Runtime or demanded-output expressions can fail on rows that never match.

A stage filter term that contains `IS NULL`, `IS NOT NULL`, or a spatial relation is evaluated in the stage rather than pushed down, so it does not narrow the stage's search. Filtered aliases mixed with differently mapped sibling indices keep their alias scope on each index. [Tested controls and prior-build history](05-prototype-capabilities-and-evidence.md#fixed-in-279587c9c6e8).
