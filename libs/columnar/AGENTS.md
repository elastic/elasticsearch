# ColumNAR — contributor & agent guide

Read `README.md` for the architecture first, then this. It covers what is expensive to get wrong.

## Non-negotiable rules

1. **Binary only.** ColumNAR stores and serves fields at the `BINARY` surface (`addBinaryField` /
   `getBinary`); the typed shapes (`Numeric`/`SortedNumeric`/`Sorted`/`SortedSet`) throw. There is no
   delegate format — an unsupported type is an error, not a fallback.

2. **Type-tagged and open.** Every field carries a `ColumnarFieldType`, resolved by an injected
   `ColumnarFieldTypeSelector` at write time and re-read from the column metadata at read time.
   `LONG`/`DOUBLE` are the numeric column, `STRING` is the string column and `INDEXED` is a string column with an embedded
   inverted index (terms are the values, not analyzed, `DOCS` only); further types slot in by
   extending the write dispatch (consumer) and read dispatch (producer) — the field framing is generic.
   The type tag names the *logical* type only. How a column encodes within that type — a numeric
   pipeline, or the layout a string column picked — is internal to the column and lives in its own
   metadata; never widen the type enum to express an encoding choice.

3. **The integration chooses the encoding.** Encoding is a per-field decision driven by what the
   integration knows (type, sorted, metric role). Keep that seam open; don't hard-wire one pipeline.

4. **Insertion order is preserved.** No column sorts or deduplicates its values; a value address is
   assigned in written order and stays internal to the column.

5. **Never hold a column on the heap.** Read, write and merge stream one block at a time. Tables use
   the `DirectMonotonic` layout, written straight into their file by `MonotonicWriter` (no entry count
   up front, and several tables may share a file) and read off-heap from a mapped slice; presence uses
   `IndexedDISI`. Only bounded metadata and one decode block stay in memory. Note that "bounded" is not
   the same as "small enough": metadata is read for every field in every segment whether the field is
   queried or not, so anything resident scales with fields × segments. A per-field structure earns its
   place in the meta stream only if it is needed to open the column at all; everything else belongs in
   one of the content files, read on demand.

6. **No temporary files, except where a second pass needs one.** Each content file has one stream writing
   into it at a time while a column is written, so values and tables go into their files as they are
   produced. The dictionary layout's escapes are the exception: their stream has to be told its length
   before it starts, and how many values escape is known only once the pass is over, so they are staged in
   a temporary file — created on the first escape, so a column without one creates no file — and replayed.
   Its ordinals are not staged: they stream into the data as the values are walked, through
   `NumericColumnWriter.Stream`, with only the first two blocks held back until the trial that picks their
   shape has them. The Bloom skip region is staged too: its directory has to precede the filters, and a
   filter's size is known only when its entry ends, so both go to temporary files and are appended to the
   skip index at the end (or dropped). A new structure streams too; staging needs a reason.

   The indexed column's flush is the exception to rules 5 and 6: it inverts, so the terms, a term id per slot and a
   document per posting are on the heap until the column is written, as Lucene's own inversion holds them. Its merge does
   not: it streams the inputs' terms in order and holds one ordinal table per input.

7. **Metadata and content live in different files**, one of each per segment and shared by every field:

   | file | holds | read |
   | --- | --- | --- |
   | `.cnm` metadata | fixed-size per-column records | in full at open; the only part on the heap |
   | `.cnd` data | values: string chunks, numeric blocks, dictionary terms, ordinals, escapes | on demand |
   | `.cna` addressing | per document: presence, slot counts, numeric value addresses | on demand |
   | `.cnl` lengths | a plain column's per-slot length codes | on demand |
   | `.cnn` navigation | per block or per chunk: block offsets, the chunk index, slot bases, escape ranks, length-block starts | up front (index file) |
   | `.cns` skip index | per-interval min/max, a Bloom filter per plain chunk, or Bloom filters of a dictionary column's escapes | before the values |
   | `.cnt` terms | an indexed column's term states, in blocks decoded from their start; written only with one | on demand |

   An indexed column's doc lists are in the files of a Lucene postings writer, which the segment opens only for an
   indexed column. Each column writes its postings as one contiguous run and records where it starts and ends, so its disk
   usage is its own; a new postings codec is a new frozen id.

   A structure goes where its read pattern puts it. Navigation is opened as an index file and fetched
   whole by a cache that warms metadata files, so it must stay coarse — per block or per chunk, never per
   document or per value — and a small fraction of the columns. Anything per document goes in the
   addressing. `.cnm` must not grow with the data.

## Chunks

`ChunkedBytesWriter`/`ChunkedBytesReader` sit below the encoders: they store a column's byte stream as
chunks, each compressed whole by a `ChunkCodec` on a frozen `byte` id, and closed by whichever of its
`ChunkBounds` it reaches first — a byte target or a value count. A chunk is cut wherever the byte bound
falls, inside a value if need be, so a range the caller addresses may span two chunks and the reader
puts it back together. A caller calls `boundary()` ahead of the values it is about to append, so the
value bound counts them.

Two rules to keep: the byte bound is what sizes the compression unit, so the ratio does not move with
value width; and nothing the writer holds grows with the column — one chunk is buffered, and the chunk
index streams into the navigation as chunks are cut.

## Block windows

A segment's documents are split into block windows (`BlockWindows`, a power of two, set on the format).
Every per-column structure written in document order lines up on them: chunks, value blocks and skip
entries start where a window starts, so bulk reads, and the compute engine and caches above them, can
work, skip and cache one window at a time and touch only that window's data. A new structure keeps to it too. It is a writer-side rule: readers do
not depend on it, and a structure that cannot follow it exactly only makes a window cost more to read.

## Encoders

A block is encoded by a `NumericPipeline`: adaptive `BlockTransform`s (delta, offset, GCD — reversible
in-place transforms that fire only when they shrink the block) then one `BlockTerminal` (FOR
bit-packing) that serializes the residuals. The default pipeline runs all detection; a field can be
handed an explicit pipeline to skip it.

**Adding an encoder** — additive and backward-compatible:

1. Implement `BlockTransform` (adaptive, mutates the `long[]` in place) or `BlockTerminal` (serializes
   it) with a new, **frozen** `byte` id.
2. Register the id in `NumericPipeline.Registry`.
3. Add it to a pipeline — the default or a per-field one.

A column records its stage ids in metadata, so old data lists only old ids and a newer reader rebuilds
the exact pipeline and decodes it unchanged. Never reuse or renumber a shipped id. An unknown id
already fails loudly at first field access; a format bump is not required for id additions alone.

## Versioning

Each segment stamps a `FormatVersion` in both headers; `ColumnarCodecUtil.checkHeader` returns it
and threads it through `readFrom`. Three tiers: format version (header `int`), frozen column ids
(`byte`, per-column), encoding bitmask (`vint`, per-block). Bump `FormatVersion.CURRENT` on layout
changes — new fields in `readFrom`, different block framing, a different offset-table encoding. Those
parse silently and return wrong values on old readers; a header bump turns that into
`IndexFormatTooNewException` at segment open. Id additions do not require a bump. See `FormatVersion`
Javadoc for full policy.

## Benchmarks & tests

Ship every format change with round-trip and range/bulk correctness coverage. JMH benchmarks live
in the `:benchmarks` module (`org.elasticsearch.benchmark.index.codec.columnar`) and compare ColumNAR
against the TSDB codecs; no results are committed. See `docs/BENCHMARKS.md`.

## Build & verify

- `./gradlew :libs:columnar:spotlessApply` — format (no wildcard imports; don't reorder untouched lines).
- `./gradlew :libs:columnar:test` — tests.
- Dependencies stay minimal (`lucene-core`, `libs:simdvec`, `libs:zstd`, `libs:lucene-store`, `libs:core`)
  and need justification. Never depend on
  `server` — `server` will depend on this library.

The repo-wide top-level `AGENTS.md` governs formatting, logging, Javadoc, and license headers.
