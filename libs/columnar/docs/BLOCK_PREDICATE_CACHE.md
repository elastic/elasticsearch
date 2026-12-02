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
- Memory: 2 bits per cache block. A segment of 10M values with 4096-value blocks needs about 600 bytes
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
