# Status, intended behavior, and known limits

One list of what a reviewer of this branch will meet that is already intended, known, or tracked. It describes the code as of `279587c9c6e8`. "Run" means reproduced on the build named; "read" means found in the source and not run.

## Status

- The prototype is exploratory and unsupported. This branch is not a merge-ready pull request; the ES|QL team is welcome to reuse, rework, or replace any part of it.
- `SEQUENCE` is gated to snapshot (development) builds (`EsqlCapabilities.Cap.SEQUENCE_COMMAND`); in release builds the command and its `EsqlPlugin` search hooks remain disabled.
- Against upstream base `c0504959c376`, the code changes 205 files inside `x-pack/plugin/esql` and [21 outside it](#changes-outside-the-esql-plugin) (excluding this documentation directory).
- 3,465 branch tests passed with one expected skip. The full Elasticsearch suite and `precommit` were not run ([Build, tests, and cleanup](#build-tests-and-cleanup)).

## Intended

Choices the prototype made on purpose. Each stays open for a native design.

| A reviewer will see | The choice |
|---|---|
| Local sources only | A cross-cluster source in a stage fails verification. Rules that span clusters stay on EQL for now. |
| Two to four positive stages | The verifier refuses a fifth stage (`Sequence.MAX_EXECUTION_STAGES`), matching all 199 catalogued migratable EQL sequences and keeping the bounded search cap small ([Scope evidence](05-prototype-capabilities-and-evidence.md#scope-and-retention)); the parser and plan node accept up to 256 (`Sequence.MAX_STAGES`). `until`, `with runs`, missing events, and a tiebreaker field are not built. [Differences from EQL](04-eql-translation-notes.md#high-level-differences-from-eql). |
| `SEQUENCE` must start the query; `WITHIN` and `PRIMARY` are mandatory | [Stage structure](02-semantics-reference.md#stage-structure). |
| Stage-local keys pair by position, not by name | Swapping two same-typed keys compiles and changes which events pair. A null key component drops the row; a multivalued one fails the query. [Keys](02-semantics-reference.md#keys-by). |
| The latest valid chain, searched backward from the final event | It can choose a different middle event than EQL, which advances eligible partial chains stage by stage. [Selection order](02-semantics-reference.md#selection-order-lexicographically-latest-from-the-back). |
| A match consumes its earlier members and their single-member substitutes | The final event stays eligible to start or extend a later chain (for example, `P1 -> P2` followed by `P2 -> P3`). Substitute consumption collapses retries and can also suppress a separate qualifying execution. [Consumption](02-semantics-reference.md#consumption). |
| Eight waiting candidates per earlier stage and key; overflow warns and does not fail | A full list keeps its newest rows. Losing an unused candidate warns that matches may be missing and does not fail the query, so one busy key cannot stop it; many distinct keys still share the query-wide memory budget. The warning can appear when no match is missing. A search that passes 131,072 steps is abandoned with its own warning. [Bounded retention](02-semantics-reference.md#4-bounded-retention). |
| Equal timestamps ordered by the snapshot's `_shard_doc` | As in EQL's default. The order can change with shard layout and between executions. [Ties](02-semantics-reference.md#processing-order-recency-order-and-ties). |
| Event searches require complete data | Shard failures and timeouts fail the query even with `allow_partial_results=true`. Exhausting `esql.sequence.max_memory` (default: the lower of 2% of heap and 100 MiB) fails it with HTTP 429. [Completeness](02-semantics-reference.md#6-warnings-failures-and-completeness). |
| Matching runs on the coordinating node | One point-in-time snapshot over all stage sources, sorted paged searches (256 hits, then 1,024), then stage pipelines and the matcher. [How the prototype reads events](06-prototype-engine-lessons.md#how-the-prototype-reads-events). |
| Ordinary pushed stage filters only narrow the search | Ordinary pushed scalar filters are rechecked on fetched rows; exact indexed full-text filters (such as a directly placed `KQL(...)`) run at the index, and cross-event conditions run during chain selection. A term that contains `IS NULL`, `IS NOT NULL`, or a spatial relation is not sent to the index at all; the cost of that was not measured. |
| Can-match shard prefiltering is off | It keeps the `_shard_doc` tie order stable across pages. Every page search then reaches every shard of the snapshot. [Fanout](06-prototype-engine-lessons.md#fanout-across-310-primary-shards). |
| A `date` reference over a payload widened to `date_nanos` fails verification | Refused with cast advice, not rebound. [MEMBER, PRIMARY, and output](02-semantics-reference.md#5-member-primary-and-output). |
| Retired spellings remain in the grammar | `WITH {...}` and `RETURN MATCHES` are parsed only to return a diagnostic. |

## Known

Not repaired in this code.

### Results and completeness

- **Local membership subqueries follow the request, not the sequence.** With `allow_partial_results=true`, a failed shard of an `IN (FROM ...)` list changed matches and the reply reported `is_partial: true`. The request filter also applies to the list's index. Run on `e603a1185a50`. [Still open](05-prototype-capabilities-and-evidence.md#still-open).
- **A field alias used as `@timestamp` and re-pointed between two pages of a stage read** can lose a match. Read.
- **Two observations are unexplained:** one corpus difference (Launch Service Creation) and one reply without its default-limit warning. [Still open](05-prototype-capabilities-and-evidence.md#still-open).

### Cost

- **Every page search reaches every shard of the snapshot.** With 300 extra one-shard indices behind the pattern: 10.7 s against EQL's 4.0 s, and about 17 times the transport bytes. [Fanout](06-prototype-engine-lessons.md#fanout-across-310-primary-shards).
- **Busy-key middle-event scan.** On `89af354fb14c`, one unprofiled `SEQUENCE` call took 53.7 s on a key with one million middle events, while EQL's median was 44 ms. [Key filter](06-prototype-engine-lessons.md#when-later-reads-can-filter-by-key).
- **The later-stage key prefilter applies under narrow conditions:** the first stage fully read, at most 128 key tuples, and keys of a supported type read as stored. Outside them a later stage reads every event its filter admits. [Key filter](06-prototype-engine-lessons.md#when-later-reads-can-filter-by-key).
- **Waiting keys are held in coordinator memory.** With ID-only output and a 100 MiB budget, 100,000 waiting keys completed and one million failed with HTTP 429. [Performance and scale](05-prototype-capabilities-and-evidence.md#performance-and-scale).
- **Every requested field is attached and charged, empty or not.** 200 empty keyword fields raised the peak from 878,616 to 9,887,440 bytes. Run on `e603a1185a50`. [Still open](05-prototype-capabilities-and-evidence.md#still-open).
- **A scripted runtime field on a synthetic-source index** makes the stage rebuild `_source` for every fetched hit. Read.

### Operations and compatibility

- **`search.check_ccs_compatibility=true` rejects `SEQUENCE`** with HTTP 400. Run on `e603a1185a50`. [Still open](05-prototype-capabilities-and-evidence.md#still-open).
- **Mixed-version clusters are not handled.** The branch adds one transport version (`esql_sequence_repeatable_input`), and every node must run the same build.
- **Stopping an async query does not end a `SEQUENCE` source early;** cancelling does. Run on an earlier build.
- **The snapshot is leased for five minutes** and renewed by each page search. A query that finds it expired fails.

### Build, tests, and cleanup

- **`precommit` was not run and is expected to fail** on at least these (read): a `DateTimeFormatter` built without a locale (`SequenceSourceOperator.java:119`), console output in two tests (`SequenceRetainedExpansionIT`, `SequenceTimeBoundIT`), `for` and `while` loops without braces (two in `Sequence.java`, the rest in six test classes), and ten lines over 140 characters.
- **The full Elasticsearch test suite was not run.**
- **`CsvFlattenedKeywordIT` fails on the sequence cases:** its query rewriter does not enter stages. Run on `e603a1185a50`. [Still open](05-prototype-capabilities-and-evidence.md#still-open).
- **No changelog entry and no reference page.** The only documentation outside this directory is generated: the command definition and the profile schema.
- **Prototype leftovers:** three retired, always-zero slots in the `SequenceSourceStatus` wire format; `SequenceMatchOutput.prepare` runs on every parsed statement in snapshot builds; `esql.sequence.max_memory` and the `sequence` usage counter exist in release builds, where the command does not.
- **Not run:** a shard fault limited to field discovery; a view over a lookup-mode index on the right of `LOOKUP JOIN`; a Basic license with document-level security; `IN (ROW ...)` under `unmapped_fields="nullify"`; the filtered-alias repair through a remote coordinator.

### Changes outside the ES|QL plugin

21 files. A production design would need each owner's review; none is requested here.

| Area | Files |
|---|---|
| Search and point in time (`server`, `action/search`) | `OpenPointInTimeRequest`, `TransportOpenPointInTimeAction`, `PointInTimeAuthorization` (new), `SearchRequest`, `TransportSearchAction`, `SearchQueryThenFetchAsyncAction` |
| Fetch (`server`, `search/fetch`) | `FetchContext` |
| Authorization (`x-pack/plugin/security`) | `AuthorizationService` |
| Transport versions | `esql_sequence_repeatable_input.csv` (new), `upper_bounds/9.7.csv` |
| Generated documentation | `commands/sequence.json` (new), `profile/esql_profile.schema.json` |
| Tests | Five under `server/src/test`, `AuthorizationServiceTests`, and three YAML REST tests (`320_sequence.yml`, `321_sequence_source.yml`, `60_usage.yml`) |

## Tracked

- **Ordinary ES|QL defects** met while translating rules do not depend on `SEQUENCE` and are to be filed as separate issues. Their links will be added in [Filter translation gaps](esql-filter-translation-gaps.md), section 3.
- **Per-field optional fields** (EQL's `?field`): [elastic/elasticsearch#153650](https://github.com/elastic/elasticsearch/issues/153650).
- Nothing else on this page has an issue. This page is its record.

A finding that is not on this list is welcome. So is a reasoned objection to anything on it.
