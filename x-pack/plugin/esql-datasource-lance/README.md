# ES|QL Lance data source

This snapshot-build module scans scalar columns from a registered Lance table. The reader resolves one committed mainline manifest per query, then reads the selected columns from its fragments through the configured Elasticsearch storage provider. Its only additional runtime dependency is protobuf-java.

## Register and query a table

For a local data source, enable ES|QL data federation and include the table's parent directory in `path.repo` and `esql.external.local_allowed_paths`. The example uses a directory URI with a trailing slash.

```http
PUT /_query/data_source/lance_local
{
  "type": "local"
}

PUT /_query/dataset/embeddings
{
  "data_source": "lance_local",
  "resource": "file:///path/to/sample.lance/",
  "settings": { "format": "lance" }
}

POST /_query
{
  "query": "FROM embeddings | WHERE id >= 14 | KEEP model, id | SORT id"
}
```

Set the dataset setting `lance_version` to a positive integer to pin a version across queries. Omitting it selects the latest committed version at query planning time. The reader handles both regular and inverted mainline manifest names.

Only direct children of `_versions` participate in snapshot selection, including when a storage provider returns recursive listings. Nested backup manifests do not change the selected snapshot.

## Read coverage

- Lance storage 2.0, 2.1 and 2.2 have fixtures from official writers. Supported scalar types are Boolean, signed 32- and 64-bit integers, 32- and 64-bit floats, and UTF-8 strings. Both float types map to ES|QL `double`.
- Projection reads only the required columns. Tables may contain unselected vector columns. ES|QL evaluates scalar `WHERE` filters after decoding. A row-count-only scan uses the verified manifest's fragment row counts.
- Each live fragment is an independent ES|QL range split, addressed by its entry's byte range in the pinned manifest. A split opens only its selected fragment files and preserves snapshot-wide row positions even when splits execute out of order. Local datasets must be identically available at the same allowed path on every participating node.
- Physical encoding matters. The reader handles plain scalar pages and the tested flat and constant structural layouts (including inline scalar constants and external constant UTF-8 strings). Structural pages support inline FastLanes bit-packing for 32/64-bit scalar values, including zero-width blocks, signed values and padded final blocks. Definition levels support flat 16-bit values and out-of-line bit-packing with either raw or padded tails.
- Page-level scalar dictionaries support UTF-8 strings (plain 32-bit variable-width offsets or LZ4-wrapped) and 32/64-bit fixed-width numeric scalars (plain or LZ4-wrapped), with flat or bit-packed 32-bit indices. LZ4 uses the existing Elasticsearch pure Java decoder; no JNI or additional runtime dependency is added. Nulls come from definition levels, so empty strings remain distinct from nulls. Dense string dictionary batches emit `OrdinalBytesRefBlock` backed by a ref-counted `DirectBytesRefVector` wrapping the contiguous dictionary arena in place with zero per-row byte copies; constant/all-null pages emit `ConstantBlock`, non-null UTF-8 mini-blocks wrap or compact slices directly into `DirectBytesRefVector`, and small buffer slices referencing large raw reads compact eagerly so parent buffers do not linger. Retained page dictionaries and decoded mini-blocks are charged against the query circuit breaker and admitted lazily against a node-level `NodeByteBudget` (falling back losslessly to batch-scoped transient buffers when the node cache budget is full, without evicting footer caches) and released progressively as chunks and pages finish.
- A supported logical type may still use an unsupported physical encoding. FSST, Zstd, RLE, full-zip pages, nested compression combinations, Boolean dictionaries and 64-bit dictionary offsets remain unsupported. Individual column page reads and decompressed dictionaries are limited to 16 MiB (manifests up to 64 MiB); fixed-width decoded blocks are limited to 65,536 rows. Unsupported layouts and invalid sizes or indices fail explicitly.
- Deletion files, overlays, multiple data files in one fragment, external bases, unrecognized reader feature flags, nested or vector projections, and vector search are outside the supported subset. The scan fails explicitly for features that would change row visibility or value decoding.
- Parsed manifests are shared through the node-level `ParsedFooterCache` (keyed by storage identity, path, size and object version) and carried across sequential range splits on the same producer. Schema resolution (`metadataAsync`) and split discovery (`discoverSplitRangesAsync`) complete inline on warm cache hits with zero I/O or extra executor hops, and coalesce cold misses through `ParsedFooterCache#getOrLoadAsync` and `StorageObject#startReadBytesAsync` (parsing `<= 64 KiB` manifests in place from the tail buffer). Manifest and fragment opens coalesce tail metadata reads within a 64 KiB window, seed fragment objects with manifest-declared `file_size_bytes` to avoid redundant `HEAD` probes on object stores, and honor `StorageRetryCancellation` across manifest and fragment reads. Splitting currently stops at fragment boundaries; scheduling size estimates reflect manifest entry bytes rather than referenced column data, so size-based balancing does not represent actual read cost.
- Related fragment opens attach node-level storage telemetry (`ExternalSourceMetrics`), while the per-operator source profile's `bytes_read` counter covers the primary manifest object rather than related fragment files. Use scan row and split counts (or node storage metrics) to verify distribution.

## Tests

```sh
./gradlew :x-pack:plugin:esql-datasource-lance:test :x-pack:plugin:esql-datasource-lance:qa:javaRestTest
```

The tests use checked-in Lance datasets. The fixture generator records the writer versions and the values used for the Java assertions in `src/test/generate_fixtures.py`. Running the scan and tests requires no Lance native library.

`large22.lance` contains 8,192 rows from PyLance 15.0.0's default writer, including sequential IDs and 911 null dictionary strings. `packed22.lance` and `tail22.lance` cover 32/64-bit boundaries, zero-width blocks, nulls, empty strings, UTF-8 and both definition-level tail layouts. Regenerate only these two additional fixtures with PyLance 15.0.0:

```sh
python src/test/generate_fixtures.py --encodings
```

To compare every decoded value and null against the official reader, start a validation node with federation enabled and the fixture directory allowed for local reads, then run from this module directory:

```sh
python src/test/verify_encodings.py --url http://127.0.0.1:9200 --output build/encoding-rest-results.json
```

This optional validation requires PyLance 15.0.0. It registers the three fixture datasets and a pinned snapshot, checks projections and scalar filters, and records query results, checksums and the official reader's encoding metadata.

`multipage22.lance` contains three structural pages from PyLance 15.0.0. Its regression keeps the column reader alive while checking that a consumed page's decoded dictionary can be collected. Regenerate it with `python src/test/generate_fixtures.py --multipage-current`.

For a remote cluster, copy the fixtures to the same allowed directory on every node and pass its URI with `--resource-root file:///opt/esql-lance-test/fixtures`. The official reader still reads the local fixtures; the registered datasets use the supplied cluster path.

`fragmented22.lance` repartitions `large22.lance` into a 6-fragment, 6,144-row version 1 and an appended 8-fragment, 8,192-row version 2. The distributed verifier requires at least two eligible scan nodes. It compares fixed and latest snapshots with PyLance under `coordinator_only`, `round_robin`, and `adaptive`, and asserts that `round_robin` profiles contain completed scan work on multiple nodes:

```sh
python src/test/generate_fixtures.py --fragments
python src/test/verify_fragments.py --url http://127.0.0.1:9200 \
  --resource-root file:///opt/esql-lance-test/fixtures --output build/fragment-rest-results.json
```

The distribution override uses the existing experimental `external_distribution` pragma with `accept_pragma_risks: true`; it is used to test distributed correctness, not to select a production default.
