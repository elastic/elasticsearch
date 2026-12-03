# Evidence and open findings

Commit `279587c9c6e8` passed 3,465 branch tests with one expected skip across 109 fresh JUnit reports (run on the exact committed file set). The findings section below separates what `279587c9c6e8` fixed from what remains open. Timings retain their own recorded builds and layouts. [Receipts](#receipts).

## Rule behavior

| Check | Result and scope |
|---|---|
| MSIEXEC condition placement | The three diagnostic cases returned 1, 1, and 0 rows on the captured 1,037-event window; replays on `158b937433c8` and `e603a1185a50` matched ordered IDs, row counts, and warning code, message, and count (the literal `Warning` header differed only in its server build stamp). |
| RMM replay from empty indices | Independent run on `e603a1185a50` (and rechecked on `279587c9c6e8`) verified the full rule and competing-download control; all calls returned HTTP 200 with complete responses and the default-limit warning. [Runnable inputs](examples/rmm/README.md). |
| Rule rewrites on captured data | Azure Run Command, RMM, and GKE ran on captured events; a separate field audit verified 14 provenance events, 17 projected member values, and 2 condition-only values against source documents. Build `e603a1185a50` matched all 17 saved variants across six rewritten rules. |
| Certificate issuance and sign-in | Synthetic fixture with inferred mappings returned 1 row on `e603a1185a50`; negative controls (self-sign-in and two missing-identity pairs) returned 0 rows. |
| Prebuilt EQL translations | 21 of 22 matched ordered source IDs and multiplicity on `358276b8279b` (17 untouched positive windows, 4 disclosed single-document edits). All 24 competition cases agreed; M365 OAuth differed on the middle member. |
| Secured corpus | 88 of 91 request pairs matched on `18bbf7f9aee8` across 49 rule IDs and 78 windows (both engines returned 0 rows on 21 pairs across 16 windows). The three differences were MSIEXEC (newer vs older connection), Simple HTTP Web Server (different tied start), and Launch Service Creation (1 live EQL chain, 0 replay EQL chains, 1 `SEQUENCE` chain with a different tied file; exact cause unisolated). Build `e603a1185a50` matched 182 of 182 stored plain/profiled ES\|QL responses. |
| Timestamp ties | Repartitioning Secondary Logon from 1 to 10 primaries changed the order of events tied at `17:12:36.366 UTC`; both engines lost the match in two windows on the 3-node layout (`f9195e020125`). |

### Additional example controls (`e603a1185a50`)

- **Azure fixture.** With mixed `date` and `date_nanos` sources, an uncast `DATE_TRUNC` key failed verification; casting with `TO_DATETIME` matched both expected chains while still ordering events 1 ns apart by original `@timestamp`.
- **Certificate fixture.** Eight newer issuances with null requesters crowded out the valid start (warning and returning 0 rows); filtering `Esql.requester IS NOT NULL` in stage 1 restored the match.
- **Entra fixture.** Both query versions selected the same chain on a replay of fields from an 83-event capture. In a separate constructed fixture, scoping each stage to its own dataset excluded a deliberately misrouted identity alert that a shared-source scan matched.

## Scope and retention

| Check | Result and scope |
|---|---|
| Author demand and stage count | A survey of the 365 ES\|QL rules at detection-rules `1a666d715` (4 November) found 18 with ordered or timed correlation (14 derive a key; 1 handles a missing event) plus 16 possible matches. Counting the rules added since, 22 of the 403 ES\|QL rules at `2356c77b` (2 December) qualify (16 derive a key), and so do 15 of the 41 new ES\|QL rules in open pull requests on 3 December (13 derive a key). Of the 225 EQL sequences at the November commit, 199 avoid `with runs`, missing events, and `until` (181 two-stage, 16 three-stage, 2 four-stage); 12 of the 199 omit `maxspan`. |
| Retention changes outcomes | With 8 slots, 9 starts before a final event displaced the only matching start in a two-stage condition fixture. Across 98,261 generated histories with overflow, the remembered-chain model missed 3,190 matches by ordered member identity against an unlimited reference (in one history returning 1 match vs 3). |
| Consumption policy | Consuming only emitted members differed from single-member substitute consumption in 234 of 10,000 generated model histories. |
| Grouping changes consumption | In a synthetic control on `e603a1185a50`, grouping by `host.id` returned 1 chain; adding a second key component returned 2 chains with identical stage filters and no candidate-limit warning. |
| Search bound | At 8 slots, maximum candidate visits per final search are 8 (2 stages), 136 (3 stages), or 3,208 (4 stages). |
| Warnings with matching rows | Downloaded Windows Script matched EQL's members despite 13 candidate drops, whereas the two-stage condition fixture lost its match with 1 drop. |

## Performance and scale

| Check | Measured scope and result |
|---|---|
| Warm paired timings | `18bbf7f9aee8`, 1 node, 1.1 GiB heap, 3 CPUs, 1 shard/index, security enabled, same read-only API key (EQL used `filter_path` for IDs/indices; ES\|QL projected `sequence_provenance`). Across 45 two-stage comparisons, median delta vs EQL was +3.0 ms (range -11.4 to +33.0 ms). Across all 49 cases, medians were 21.6 ms vs 17.4 ms. |
| Concurrency and throughput | At 50 concurrent Elasticsearch requests (including one 100,000-event busy host), slowest regular and busy-host calls were 0.487 s and 5.473 s on 1 node (`89af354fb14c`), and 1.025 s (10 primaries) and 8.097 s (busy-host index on 50 primaries; 4.936 s and 4.709 s on 1 and 10) on 3 nodes on 1 VM (`f9195e020125`). At 200 clients (1 node, 8 CPUs, 8 GiB, 60 s warmup + 300 s measured), throughput was 15,516 vs 20,683 correct answers/min. One reply in the 50-client repeat lacked its default-limit warning (driver retained parsed headers only; cause unisolated; did not recur in 762,026 follow-up replies). |
| Waiting-key memory | With ID-only output and a 100 MiB budget, 100,000 waiting keys returned all 50 matching chains (76.2 MB at `89af354fb14c`; 76.06 to 77.63 MB on multi-node builds). One million waiting keys failed with HTTP 429 after ~10.7 s while EQL completed in ~187–192 s. Wider retained fields reach the budget earlier. |
| Late busy host (1M middle events) | On `89af354fb14c` (256-hit pages), both engines returned 50 chains and chose different middle events on the busy host (EQL chose the first qualifying middle event on that single-start host, `SEQUENCE` chose the latest; other 49 matched). EQL had a 44 ms median reading 1,049 middle events. One unprofiled `SEQUENCE` call took 53.7 s with one warning reporting 999,992 dropped candidates (a separate profiled call timed out). |

## Prototype findings: fixed vs. open

Findings are grouped by their state at commit `279587c9c6e8`. Each fixed item states the prior failure on `e603a1185a50` followed by the verified result on `279587c9c6e8`.

### Fixed in 279587c9c6e8

- **Mixed date payloads (silent wrong result).** A stage union of `date` and `date_nanos` payloads returned corrupted `PRIMARY` and downstream `MEMBER` values (HTTP 200, `is_partial: false`), and a before-2030 filter returned 0 rows for 2026 dates (an in-stage `MEMBER` comparison already failed verification). Now the unsafe binding fails verification with HTTP 400 and cast advice; casting with `TO_DATE_NANOS` in each branch returned both original pairs with full precision while keeping a `date` ordering clock.
- **Scripted runtime fields on synthetic source (silent wrong result).** A scripted runtime field reading `params._source` on a synthetic-source index returned `null` in projection (HTTP 200, `is_partial: false`) and 0 rows when filtered, while ordinary ES|QL and stored-source controls succeeded. Now both projection and stage filter return the expected runtime value and matched pair without keeping `_source`.
- **Remote stage filters (silent wrong result and HTTP 500).** With all five primaries on node A, remote `SEQUENCE` on node B silently dropped the populated event in flattened and nested `IS NULL` probes (`is_partial: false`) and failed on `ST_INTERSECTS` with HTTP 500 (`Unimplemented: toXContent()`), while ordinary ES|QL and local `SEQUENCE` succeeded. Now all 24 flattened/nested null-filter checks pass from both coordinators and `ST_INTERSECTS` returns only the inside point from both. The stage evaluates `IS NULL`, `IS NOT NULL`, and spatial-relation terms itself, so they no longer narrow the stage's search (cost unmeasured). [Portable two-node reproduction](examples/remote-shards/README.md).
- **Ordinary `LOOKUP JOIN` with a view on the right.** `FromDatasetViewIT` passed on upstream `c0504959c376` (unknown index) and regressed on `e603a1185a50` because view expansion hit the lookup target. Now `FromDatasetViewIT` passes again, reporting an unknown index.
- **View exclusion in a stage `FROM`.** Excluding an existing view in a stage `FROM` failed with HTTP 500 (`NullPointerException` in `SequenceSourceExpressions`). Now exclusions keep the positive wildcard and return expected members with an out-of-pattern decoy present.
- **Wildcard `KEEP` under `NULLIFY`.** `SET unmapped_fields="nullify"` with a stage `KEEP` wildcard failed with HTTP 500 (`unresolved_exception`). Now both tested stage shapes return the expected columns and members.
- **Filtered alias beside a sibling index.** Mixing a date-filtered alias alongside a differently mapped sibling index in one stage `FROM` failed with HTTP 400 on the sibling index. Now mixed-source, split-source, and explicit-format queries return the same two ordered members, and a closer start outside the alias range stays excluded.

### Still open

- **Completeness of local inputs.** With `allow_partial_results=true`, losing one membership shard admitted a `NOT IN` match and suppressed an `IN` match (both reported `is_partial: true`); with `allow_partial_results=false`, the request failed explicitly. Separately, an API lookback removed an older exclusion and admitted a match with `is_partial: false` (event-stage time filters preserved the exclusion). A discovery-only fault remains untested.
- **CCS compatibility setting.** At `e603a1185a50`, `search.check_ccs_compatibility=true` rejected `SEQUENCE` with HTTP 400 while ordinary `FROM` and ordinary PIT `_search` succeeded. Not addressed.
- **Memory for empty fields.** At `e603a1185a50`, projecting 200 empty mapped keyword fields raised `peak_bytes_held` from 878,616 to 9,887,440 bytes (11.25×); budget exhaustion is untested. Not addressed.
- **Flattened CSV test variant.** At `e603a1185a50`, focused `*sequence*` runs passed 17/17 on `CsvColumnarIT` (on retry) and failed 11/11 on `CsvFlattenedKeywordIT` (10 generated sequence cases plus one class-level `field_extract` coverage assertion; 7 spec cases not generated). Not addressed.
- **Not run on `279587c9c6e8`.** The full Elasticsearch suite and `precommit`; a view over an Elasticsearch lookup-mode index on the right of a `LOOKUP JOIN` also remains untested.
- **Unexplained observations.** Launch Service Creation in the secured corpus ([Rule behavior](#rule-behavior)), and one answer recorded without its default-limit warning ([Performance and scale](#performance-and-scale)).

## Running branch tests

Run the focused checked-in tests from the repository root on a test VM:

```bash
./gradlew :x-pack:plugin:esql:test \
  --tests 'org.elasticsearch.xpack.esql.execution.sequence.SequenceLatestValidMatcherTests' \
  --tests 'org.elasticsearch.xpack.esql.execution.sequence.SequenceLatestValidLimitsTests'

./gradlew :x-pack:plugin:esql:internalClusterTest \
  --tests 'org.elasticsearch.xpack.esql.CsvIT.*sequence*' \
  --tests 'org.elasticsearch.xpack.esql.execution.sequence.Sequence*IT'

./gradlew :x-pack:plugin:esql:qa:security:javaRestTest \
  --tests 'org.elasticsearch.xpack.esql.SequenceSecurityIT'
```

To verify ordinary `LOOKUP JOIN` view handling:

```bash
./gradlew :x-pack:plugin:esql:internalClusterTest \
  --tests 'org.elasticsearch.xpack.esql.action.FromDatasetViewIT.testDatasetViewRejectedAsRHSOfLookupJoin' \
  -Dtests.seed=53E062FF
```

Key test and spec files: [CSV query cases](../../qa/testFixtures/src/main/resources/sequence.csv-spec), [matcher tests](../../src/test/java/org/elasticsearch/xpack/esql/execution/sequence/SequenceLatestValidMatcherTests.java), [time bounds](../../src/internalClusterTest/java/org/elasticsearch/xpack/esql/execution/sequence/SequenceTimeBoundIT.java), [retention and work limits](../../src/internalClusterTest/java/org/elasticsearch/xpack/esql/execution/sequence/SequenceLatestValidLimitsIT.java), [failure and cleanup tests](../../src/internalClusterTest/java/org/elasticsearch/xpack/esql/execution/sequence/SequenceFailureIT.java), and [stage-level authorization](../../qa/security/src/javaRestTest/java/org/elasticsearch/xpack/esql/SequenceSecurityIT.java).

## Receipts

The two examples in this directory carry their own fixtures and recorded responses. Full run receipts, benchmark records, the per-clause test inventory, and the matcher specification are retained by TRaDE.
