# Block-level predicate cache (logs-program#152)

Status: prototype for string columns is in and tested. Not yet benchmarked.

## Goal

Remember, for a query on one column of one segment, which blocks of the column hold no match, hold only
matches, or hold both. A repeat of the query skips the first kind, emits the second without reading
values, and scans only the third.

## Decisions (agreed)

- Lives in `libs/columnar`, not in the Lucene filter cache. The cache is per segment, owned by the
  segment's `ColumNARDocValuesProducer`, and it goes away when the producer closes.
- One entry covers one query on one column. Key: the query's `equals`/`hashCode` plus the field.
- An entry holds a state per cache block, not a bitset per value. A state is `NONE`, `ALL`, `MIXED`, or
  `UNKNOWN`. Only `MIXED` and `UNKNOWN` blocks are scanned.
- Eviction: a simple LRU. A query inserts on its first run.
- Cost rule: creating or filling an entry must never cost much more than the query itself.

## Partial caching

A query often stops early, because another filter rules out the rest of the segment. So an entry is
filled lazily, by the scan that is already running.

- A new entry starts with every block `UNKNOWN`. Creating it costs one small array.
- The scan records a block's state only when it has evaluated the whole cache block. It then knows the
  match count, so `NONE`, `ALL` and `MIXED` are free to derive.
- A cache block that the scan visited only in part stays `UNKNOWN`. One exception: if the visited part
  already holds both a match and a non-match, the block can be marked `MIXED` at once.
- A later query fills more blocks. The cache never makes a query read more values than it would have.
- Memory: 2 bits per cache block. A segment of 10M values with 256-value blocks needs about 10 KB
  per cached query.

## Block size

The codec block is 128 values (`valuesPerBlock` for strings, `blockShift` for numerics). A cache block is
a multiple of it. Candidates are 1024, 4096 and 8192. A bigger block means less memory and less
bookkeeping, but fewer blocks are `NONE` or `ALL`. The benchmark decides. The size must be one constant,
easy to change.

Cache blocks are counted in value addresses. For a single-valued column a value address and a rank are
equal, and `ColumnIterator.docIDRunEnd()` maps a rank run back to doc ids.

## Where the cache helps most

| Column | Skip index today | Value of the cache |
| --- | --- | --- |
| Numeric, range query | Yes, per-interval min/max | Depends on the data. Min/max prunes well when values are clustered, for example a sorted or time-ordered field. When values are spread out, every interval spans the range and prunes nothing, so the cache can still help. |
| Numeric, other predicates | Yes, range only | Medium. |
| String, plain layout | None ("No skip index yet" in the README) | High. Term, prefix and contains scan block by block. |
| String, dictionary layout | None, but ordinal matching is cheap | Medium. |

The skip index and the cache are not rivals. Min/max says where a value range cannot be, and the cache
remembers the exact answer for one query. Numeric columns need a measurement on both data shapes.

So the first prototype targets the **plain string column**, through `PlainStringColumnReader`
(`unorderedMatches`, `valueMatches`). Its scan already works a block at a time, and it already has a
`LastSeen` shortcut and a length window.

## Plan

1. Add `BlockPredicateCache`: a per-segment LRU of `BlockStates`. Interface only in `libs/columnar`.
   The memory budget comes in through a small interface, as `ScanBudget` does.
2. Add `BlockStates`: the 2-bit array with `get`, `record(block, matchCount, blockSize)`, and
   `markMixed(block)`.
3. Hook the plain string scan. On a `NONE` block skip it. On an `ALL` block emit the run. Otherwise
   scan, and record what the scan found.
4. Benchmark, in `benchmarks/.../index/codec/columnar`, next to `ColumnarPlainStringTermsSlicingBenchmark`.
   Parameters: block size (1024, 4096, 8192), selectivity, data order (clustered or random), and cold
   run against warm run. Also measure the cold run against no cache, to check the cost rule.
5. Only after that, look at numeric and dictionary columns.

## Open questions

- Does a merge or a segment update need to invalidate an entry? A segment is immutable, so probably not.
  An updated field is read as an overlay, and that path does not use the cache.
- Does a multi-valued column need its own rule? Not in the first version.
- Who accounts for the memory in the circuit breaker?

## What is built (prototype, string columns)

Package `org.elasticsearch.columnar.predicatecache`:

- `BlockStates`: one byte a block, in **document** space (`UNKNOWN`/`NONE`/`ALL`/`MIXED`). Document space
  means the same states work for dense, sparse and multi-valued columns, and need no rank mapping.
  `ALL` means every document of the block matches, so a block with an absent value is never `ALL`.
- `BlockPredicateCache`: per-segment LRU of `BlockStates` keyed by the query. Owned by
  `ColumNARDocValuesProducer`. Block size is `2^shift` documents, default 4096, 128 entries.
- `BlockRecorder`: turns ranges the scan has decided into states. It only counts, so filling the cache
  costs no extra reads. A block is `MIXED` as soon as a match and a non-match are both seen, and
  `NONE`/`ALL` only when every document of it was decided.
- `BlockCachingTwoPhase`: wraps the reader's two-phase iterator. It sits in the query layer, so the
  readers are unchanged. The approximation skips `NONE` blocks and emits every document of `ALL` blocks.
  `matches()` is still the only place a value is compared. `intoBitSet` works one cache block at a time.
  The four string queries (term/prefix/contains, any-of, range, automaton) use it.

A candidate range the wrapped iterator steps over (`advance` from `at` to `candidate`) is recorded as
decided non-matching. That holds because the wrapped approximation is a superset of the matches.

Tests: `BlockPredicateCacheTests` drives one cache through nextDoc, advance, two-phase and `intoBitSet`
on small blocks and checks every answer, and every recorded state, against brute force.

Not done yet: benchmark, circuit-breaker accounting, numeric columns, and a check that each query's
`equals` names everything that changes its answer, since `equals` is the cache key.

## Block size, measured

A sweep over 128 to 8192 documents a block (1M documents, plain strings, term query, with and without a leading
filter) found that smaller blocks win in every shape:

- Where the matches are in runs, 128 to 512 documents a block gave the same gain (about 8 to 13 times on a warm
  run), and 4096 gave 25% to 50% less. At 8192 a window-led query was slower than no cache.
- Where the matches are spread thin (0.1% of rows at random), 128 documents gave about 2 times, 256 about 1.7,
  512 about 1.5, 1024 about 1.2, and 4096 nothing.
- Where every block holds both a match and a miss nothing helps at any size.

The default is 256 documents a block: half the memory of 128 for most of its gain. Entries are about 1 KB a
million documents at that size, so the memory is bounded by bytes and not only by the number of entries.

## Cost, measured and cut

A cold run costs 1% to 4% over no cache on scans. On a cheap query led by a narrow window it was 28%, from reading
the block state for every candidate and running the general recording code for every document; remembering the state
of the block being read and counting a single document directly brought it to 11%. Where the cache cannot help
(every block mixed) an entry is left unwrapped once a quarter of the segment is decided and fewer than one block in
twenty is useful, which removes the warm cost there.

## Memory bounds

The circuit breaker is out of reach: a segment's doc values are opened by name and are handed nothing from the shard.
So the cache bounds itself, three ways, and gives back what it takes:

- entries: 128 a segment;
- bytes for a segment: 1 MB by default, an entry being the states plus an estimate of 256 bytes for the key and the
  map entry, which varies with the query;
- bytes for every segment of the node: 32 MB by default, taken as entries are made and given back as they are evicted
  and when the segment is closed. A cache at the ceiling gives up its own least recently used entries for room, and
  refuses only when it has none; a refused query runs as if there were no cache.

Three dynamic node settings control it: `indices.columnar.predicate_cache.enabled` (default true),
`indices.columnar.predicate_cache.block_size` (documents a block, a power of two from 128 to 1048576, default 256)
and `indices.columnar.predicate_cache.size` (the node ceiling, default 32mb). They are node settings and not index
settings because a segment is opened by name, from its files alone, with nothing of the index. They reach the cache
through process-wide values, so a JVM running several nodes has the settings of whichever set them last. The block size
applies to segments opened after it is changed, and a segment keeps the cache it was opened with.

Real circuit-breaker accounting would need the segment to be given a breaker, which means plumbing from the shard
layer that the codec has no seam for today.

## Numeric columns, measured

A numeric range query returns the column's own two-phase iterator, with every document that has a value as a candidate and
the range check in `matches`, so the same wrapper serves it, for the single-valued fast path and the scan of a
multi-valued column. A numeric scan costs about 1 ns a document, and the column already has a skip index, so it was not
a given that a cache would pay. 1M documents, 256-document blocks, cache off against on:

| Column | Warm run | Cold run |
| --- | --- | --- |
| runs inside or outside the range | 0.76 to 0.018 ms and 0.82 to 0.033 ms (about 25 to 40 times) | +0.08 to +0.09 ms |
| noise, 0.1% in range | 0.78 to 0.23 ms (about 3 times) | +0.07 ms |
| noise, 10% in range | no change: every block is mixed, so the entry is left unwrapped | +0.10 ms |
| sorted by the value | 0.03 to 0.011 to 0.02 ms | +0.08 to +0.12 ms |

- On a sorted column the skip index finds the range outright, so the cache has nothing to add and still costs a
  little to fill. Nothing tells the two cases apart yet, and the cost there is small in absolute terms but large against
  a scan that takes 0.03 ms.
- Behind a leading window the picture is mixed. Where the range is made of runs and rare (0.1%) a warm run is 4 to 8
  times faster, and where it is common (10%) there is little to gain.
- A cold run pays for recording, about 20 ns a block, which is 5% to 10% of a scan of a million documents that has no
  skip index to lean on. Reading the consecutive blocks that are not yet decided with one call to the wrapped iterator,
  and counting only the ones not yet decided, took about 30% off that, and is what a column with a skip index needs most.
