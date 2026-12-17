# Block predicate cache

A segment remembers, for each string query it has answered, which blocks of its documents hold no match, hold only
matches, or hold both. A later run of the same query skips the first kind, emits the second without reading a value,
and reads only the third. It serves the string queries of ColumNAR columns: term, prefix and contains, any-of, range and
automaton.

## How it works

- **States.** An entry is one query on one segment: a state for each block of documents, `UNKNOWN`, `NONE`, `ALL` or
  `MIXED`, two bits a block. Blocks are fixed ranges of documents starting at document 0, so the states mean the same
  for a dense or a sparse column and for a single- or multi-valued one. `ALL` means every document of the block matches,
  so a block with a document that has no value is never `ALL`.
- **Filled by the scan.** An entry starts all `UNKNOWN`, which costs one small array and no reading. The scan that runs
  the query anyway records what it decides: a block is `MIXED` once it has seen a match and a miss in it, and `NONE` or
  `ALL` only once every document of it is decided. A query that stops early, or that a leading filter only asks about
  some documents, leaves the rest `UNKNOWN`. Nothing is read to fill the cache.
- **The wrapper.** `BlockCachingTwoPhase` wraps the query's own two-phase iterator, keyed by the query's `equals`, so no
  column reader knows about the cache. Its approximation skips `NONE` blocks and walks every document of an `ALL` block;
  `matches` is still the only place a value is compared. A bulk read reads a run of undecided or mixed blocks with one
  call to the wrapped iterator.
- **Bypass.** Where nearly every block holds both a match and a miss the cache skips and emits nothing and only adds its
  bookkeeping. Once a quarter of the segment, and at least 64 blocks, is decided with fewer than one block in twenty
  `NONE` or `ALL`, the query is left unwrapped.
- **Concurrency.** Searches share an entry, and so do the slices of one search. A state only moves from `UNKNOWN` to its
  answer, and two writers that decide a block decide it alike, since the answer is a fact of the segment. A write is a
  compare-and-set on the word of 32 blocks it shares with its neighbours. Reads take no lock. The map of entries is
  synchronized.

## Block size

The default is 1024 documents a block. Smaller blocks find more to skip where the matches are spread thin, but an
entry is dense, two bits a block of the whole segment, so the block size is also what an entry costs:

| Segment | 256 a block | 1024 a block | 4096 a block |
| --- | --- | --- | --- |
| 10 M documents | 10 KiB | 2.4 KiB | 0.6 KiB |
| 200 M documents | 191 KiB | 48 KiB | 12 KiB |

A block that is a power of two no larger than the smallest block window (4096 documents, see
`index.columnar.block_window_size`) lies inside one window, and chunks end on window starts, so a chunk none of whose
blocks are read is never decompressed. Larger blocks are allowed; they answer as correctly, but a block that spans
windows can keep a chunk from being skipped.

## Memory and lifecycle

Each segment's cache belongs to its doc values producer and is closed with it, when the last reader of the segment is
released. Memory is bounded three ways, none of which is the circuit breaker, which a segment's doc values cannot
reach: 128 entries a segment; 1 MiB a segment; and the setting `indices.columnar.predicate_cache.size` for every
segment of the node together. An entry is charged as the states plus an estimate of 256 bytes for the key and the map.
Entries are evicted least recently used first; a cache at the node ceiling gives up its own entries for room, and
refuses only when it has none. A query that is refused an entry runs as if there were no cache.

## Settings

Dynamic node settings, since a segment is opened by name, from its files alone, with nothing of the index:

- `indices.columnar.predicate_cache.enabled`, default `true`;
- `indices.columnar.predicate_cache.block_size`, documents a block, a power of two from 128 to 1048576, default 1024;
  it applies to segments opened after it is changed;
- `indices.columnar.predicate_cache.size`, the node ceiling, default `32mb`.

They reach the cache through process-wide values, so a JVM running several nodes has the settings of whichever set
them last.

## Stats

`BlockPredicateCache.stats()` returns a `BlockPredicateCacheStats` for the process: what is held (caches, entries,
bytes), lookups that hit, made or were refused an entry, evictions, queries read through an entry or left unwrapped, the
blocks recorded as `NONE`, `ALL` or `MIXED`, and the blocks a scan skipped, emitted, or read. They are counted once a
block or a query, never for a document. A block is counted for each visit, so the counts say how much work the cache did
and saved and are not a census of blocks.

## Measured

One segment of 1 M plain string values of 24 bytes, a term query, JMH (`ColumnarBlockPredicateCacheBenchmark`). The data
is synthetic, and what a real dataset gains depends on how its matches fall against the block size.

- **Matches in ten runs.** A warm run is 8 to 13 times faster than no cache. 128 to 1024 documents a block give about
  the same (1.6 to 2.7 ms against 21 ms); 4096 gives 25% to 50% less, and at 8192 a query led by a narrow window is
  slower than no cache.
- **Matches spread thin (0.1% at random).** Only small blocks find blocks to skip: about 2 times at 128, 1.7 at 256, 1.2
  at 1024, nothing at 4096.
- **Matches common (10% at random).** Nothing helps at any size, and the query is left unwrapped.
- **Cold runs** cost 1% to 4% over no cache on a scan of the segment, and about 12% on a cheap query that reads only a
  window of 1% of the segment, from recording each candidate.

## Not covered

- Numeric columns are not cached.
- A field read as an overlay of layers, as an updated field is, has no column and takes no entry.
- Plain term and any-of queries also have Bloom filters per chunk, which skip much of what `NONE` blocks skip for them;
  the cache adds `ALL` blocks, a finer unit than a chunk, and the queries a Bloom filter cannot answer.
- Memory is not charged to the circuit breaker.
