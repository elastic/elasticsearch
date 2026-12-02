# Engineering lessons for a native ordered reader

## How the prototype reads events

The coordinator opens one point-in-time snapshot over the stage sources under the caller's privileges. It pages sorted searches from that snapshot, applies stage pipelines, merges the ordered rows, and runs the bounded matcher. It keeps demanded values on the first read and emits the primary row and member projections into the ordinary ES|QL pipeline. The prototype branch (code as of `279587c9c6e8`) touches 21 files outside `x-pack/plugin/esql`, covering shared snapshot and search hooks, authorization, transport versions, generated documentation, and tests.

The measurements below retain their original builds and layouts. Commit `279587c9c6e8` passed 3,465 branch tests (see open items in the [evidence index](05-prototype-capabilities-and-evidence.md#still-open)).

## Where execution cost lives

### Small real windows

On the secured single-node build (`18bbf7f9aee8`), the median delta against EQL was +2.8 ms even in the 30 cases where `SEQUENCE` fetched at most as many events as EQL. In separate profiles, matching took 0.05 to 0.8 ms while planning took roughly 7 to 24 ms across sampled rules; a plain stage-one ES|QL query sometimes took as long as the complete EQL chain. These measurements point to fixed query overhead, alongside wider gaps on Java, Startup Folder, and Password Reset whose causes remain unisolated.

### Fanout across 310 primary shards

The fixtures ran on three nodes on one VM (`f9195e020125`), with 100,000 base noise events and 900 distractors across 300 extra indices. Both contained 50 expected chains and 300 waiting hosts, and neither engine could use its key filter.

- **Distractors before the later-stage search floor.** EQL skipped the extra shards after probing them once. The prototype disabled can-match shard prefiltering (`pre_filter_shard_size = Integer.MAX_VALUE`) so renumbering `shardRequestIndex` would not change `_shard_doc`'s high bits across pages, sending 121,830 shard queries against EQL's 1,330. Of the CPU samples added between the 10-shard and 310-shard layouts, 50.9% fell in data-node query setup, rewrite, and authorization, and 38.1% in transport and dispatch across all three nodes.
- **Distractors spread across the later-stage interval.** Both engines had to query the extra shards. Increasing continuation pages from 256 to 1,024 aligned shard-query counts (the first page stayed at 256). The remaining wall-time gap is unisolated; a narrow `LIMIT 1` control stayed at 61 ms.

Removing a duplicate index filter saved about 1.10 GB of transport per call in both fixtures and cut wall time by 12.2% in the first fixture (spread timings overlapped).

| Spread fixture | Median | Searches | Shard queries | Transport sent | Data-node CPU |
|---|---:|---:|---:|---:|---:|
| Prototype (256-hit continuation pages) | 31.107 s | 393 | 121,830 | 11.80 GB | 106.5 s |
| Prototype (1,024-hit continuation pages) | 10.746 s | 101 | 31,310 | 3.09 GB | 30.4 s |
| Same-session EQL | 3.983 s | 102 | 31,630 | 0.18 GB | 12.1 s |

### Per-event work

Memory-budget bookkeeping accounted for the largest named inclusive coordinator CPU share on the 100,000-event multi-node workloads. A separate experiment deferring retained-value construction reduced the busy-host median from 3.523 s to 2.874 s (300-host noise medians overlapped at 2.565 s vs 2.617 s), though deferral can change when runtime errors surface on rejected rows.

### When later reads can filter by key

The reader enables the later-stage key prefilter after all first-stage cursors reach raw EOF with at most 128 complete key tuples. Every target key component must have a supported type and retain its mapped field identity. A full raw page—including hits the stage later filters out—does not establish EOF. In a control test, 128 waiting hosts led both engines to read 50 later events; at 129, both read all 100,050 (EQL counts values per key column while the prototype counts complete tuples).

In the late busy-host case (`89af354fb14c`), EQL had a 44 ms median and read 1,049 middle events at the 1M-event rung: its first matching middle advanced the only start on that host, letting later middle requests omit the key. One unprofiled `SEQUENCE` call took 53.7 s, returned all 50 matching chains (choosing the latest middle event on the busy host), and emitted one warning reporting 999,992 dropped candidates. [Measurement sources](05-prototype-capabilities-and-evidence.md#performance-and-scale).

For `A, B1, B2, C`, latest-valid selection must still consider `B2` at `C` after `B1` qualifies. Whether a native reader can reach the later candidate with fewer reads is an open design question.

## What the prototype exposed

1. **Stage semantics across nodes.** In two-node controls, moving which node coordinated a request changed prototype results when `IS NULL` or spatial filters were pushed remotely, while plain ES|QL agreed from both coordinators. [Tested behavior](05-prototype-capabilities-and-evidence.md#fixed-in-279587c9c6e8).
2. **Ordered delivery and physical identity.** The prototype compares complete document ordinals before stage order; expanded siblings share a document ordinal. Because a transient Lucene document ID (`SearchHit.docId()`) arrives as `-1` over transport, pagination uses numeric `search_after` on `[@timestamp, _shard_doc]`.
3. **Continuous consumption state.** Independent overlapping time partitions can re-emit candidates already consumed in another partition. A constructed five-event history (starts at `-1` and `1`, middle at `6`, finals at `7` and `11`) yields an extra match; this was reasoned against a partitioned design rather than run.
4. **Source scope and authorization.** Fetching by concrete index can lose the original alias filter, routing, or authorization scope. The prototype's view-resolution hook also initially leaked into ordinary `LOOKUP JOIN` before being scoped out. [Findings](05-prototype-capabilities-and-evidence.md#fixed-in-279587c9c6e8).
5. **Member values and errors.** A second fetch can observe different field values and change whether an output-only runtime expression throws on an unmatched row. The prototype keeps demanded values on the first read.
6. **Cross-stage conditions and candidate retention.** Beyond join keys and monotonic `maxspan`/`until` checks, EQL has no condition between stages, so the newest prior waiting event is always at least as good as any older one: a later event extends it and EQL discards the older ones. With a cross-stage field condition or minimum-gap check, the newest earlier event can fail the test while an older one passes. Several earlier candidates must be kept to choose from, and that state needs a ceiling. The prototype caps the count per stage and key and warns when a key's waiting list overflows, so one busy key cannot grow unboundedly while processing continues (many distinct keys still share the query-wide memory budget). A native design that keeps cross-stage conditions needs its own answer and has to maintain it. Authors can often stay under the limit by moving an equality into `BY`.

### Ordinary ES|QL per-stage feasibility check

In a count-only feasibility experiment comparing against running ordinary ES|QL per stage instead of a dedicated reader, an unpaged ordinary stage plan refused 100,001 events; paging the ordinary plan handled 100,000 events with faster first-match delivery and slower completion than the prototype reader in one observation per case. Payload fields, inner-query memory bounds, and cross-page consistency remain open. [Receipts](05-prototype-capabilities-and-evidence.md#receipts).
