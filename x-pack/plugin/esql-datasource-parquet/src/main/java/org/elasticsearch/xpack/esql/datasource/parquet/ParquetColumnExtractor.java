/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.MessageType;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/**
 * Parquet implementation of {@link ColumnExtractor}.
 * <p>
 * The extractor owns the file's full {@link ParquetMetadata} and addresses rows by file-global
 * physical row index — the same identity the {@link OptimizedParquetColumnIterator} stamps into
 * the synthetic {@code _rowPosition} column during the forward scan. Address space is therefore
 * {@code [0, rowCount())} where {@code rowCount} is the sum of all row groups' row counts; the
 * mapping from a position to the (row group, in-row-group offset) pair comes from a binary
 * search over a precomputed prefix sum of row-group row counts. Identities are stable across
 * splits, so any extractor on the same file resolves any survivor's identity correctly,
 * regardless of which split first emitted it.
 * <p>
 * Algorithm per multi-column {@link #extract(String[], DataType[], long[], BlockFactory) extract} call (no
 * slow / sequential fallback path; the extractor is deliberately strict so a regression that
 * would silently fall back to whole-RG scanning fails loud instead):
 * <ol>
 *   <li><b>Bucket positions by row group, once.</b> A single linear scan over
 *       {@code localPositions} maps each request to its owning row group via binary search over
 *       the cumulative-row-count prefix sum. No global sort: ordering is needed only inside each
 *       bucket, and per-bucket sorting on a handful of positions is essentially free. Row groups
 *       with no surviving position are never opened. The bucket structure is column-agnostic, so
 *       it is reused across every requested column.</li>
 *   <li><b>Per-row-group async prefetch, admitted then dispatched in parallel.</b> One
 *       {@link ColumnChunkPrefetcher#prefetchAsync} call per visited row group, each carrying the
 *       projection of columns {@link ParquetFormatReader#resolveColumnInfo} resolved (readable
 *       columns only). Unresolved names are constant-null filled and never prefetched; if every
 *       requested name is unresolved the extractor returns those nulls without I/O.
 *       {@link CoalescedRangeReader} merges adjacent column-chunk ranges <em>within</em> the row
 *       group (column chunks in one row group are written contiguously, so the multi-column
 *       projection coalesces naturally, unless split by unprojected columns larger than the
 *       projected ones around them) and dispatches the merged ranges to
 *       {@link StorageObject#readBytesAsync}. Look-ahead buckets take a non-blocking
 *       {@link ParquetIoWatermark#tryAdmit} hold. A required bucket that cannot fit parks on
 *       {@link ParquetIoWatermark#admitAsync} inside {@code materialize}, so TopN extraction
 *       competes with scan look-ahead for {@code heap / 8} without charge-on-expiry.
 *       Within that cap, buckets still fan out before decode: the extractor does not wait on
 *       row group {@code k}'s bytes before issuing {@code k+1}'s GET. Per-request RTT/TTFB cost
 *       goes from
 *       {@code O(row groups × columns)} down to roughly {@code O(admitted row groups)}, and the
 *       wall-clock cost of the slowest in-flight GET is no longer additive across those
 *       groups.</li>
 *   <li><b>Pipelined decode in arrival order.</b> A small bounded queue receives each
 *       per-bucket prefetch as it completes. The decode loop drains buckets in arrival order,
 *       running flat ({@link PageColumnReader#readBatchSparse}) or list (skip/read driven by a
 *       {@link ColumnReader}) decode for every resolved column against that bucket's
 *       prefetched chunk map. Decoding bucket {@code i} therefore overlaps with the still
 *       in-flight S3 reads for the slower buckets — the synchronous barrier of
 *       <em>"wait for the slowest GET, then start any decode"</em> is removed.</li>
 *   <li><b>Stitch back to caller order.</b> Each bucket produces one per-(bucket, column) block
 *       sized to that bucket's unique positions; per-column blocks are concatenated in
 *       bucket-visit order (independent of decode arrival order). A gather permutation then
 *       routes each caller slot to its position in the concatenated block via
 *       {@link Block#filter(boolean, int...)}, replaying duplicate requests for the same row.</li>
 *   <li><b>Coerce to the target type — inside the decode, ahead of the stitch above.</b> {@link #extract} retypes
 *       the column view to the query's type for every pair {@link #coercionAdmissible} accepts, and the decode loops
 *       do the rest: a {@link DeclaredTypeCoercions#fusedInDecode} pair decodes straight to the target, and every
 *       other pair decodes at the file's own type and goes through {@link DeclaredTypeCoercions#castBlock}, which is
 *       the same decision, in the same place, as on the eager scan. Because it precedes the gather, a per-value
 *       coercion warning costs the budget once per decoded value, whatever number of caller slots replay that
 *       value. A pair {@code coercionAdmissible} rejects is never retyped and reads as all-null with a Warning,
 *       through {@link #nullFillUncoercible}.</li>
 * </ol>
 * <p>
 * I/O cost: one async coalesced fetch per visited row group, all dispatched in parallel up to
 * the per-query concurrency budget. For TopN with {@code limit = N} survivors against a file
 * with {@code G} row groups and a {@code C}-column deferred projection, at most {@code min(N, G)}
 * row groups are visited and roughly {@code min(N, G)} HTTP GETs fly concurrently rather than
 * {@code min(N, G) × C} sequentially. End-to-end latency is bounded below by
 * {@code max(slowest_RTT, fastest_RTT + total_decode_time)} instead of
 * {@code slowest_RTT + total_decode_time}.
 * <p>
 * Threading: a single driver thread owns an instance; callers must not invoke {@link #extract}
 * concurrently from different threads.
 */
final class ParquetColumnExtractor implements ColumnExtractor {

    private final StorageObject storageObject;
    /** {@link #storageObject}'s location as messages name it, without an HTTP query string or user info. */
    private final String messageLocation;
    private final ParquetFormatReader reader;
    private final ParquetMetadata ownedFooter;
    /** See {@link #castBlockWarnings()}. */
    private final ErrorPolicy errorPolicy;
    private final ParquetColumnDecoding.ListCorruptionHandler listCorruptionHandler;
    private final long rowCount;
    /**
     * Precomputed prefix sum of row counts over {@link #ownedFooter}'s blocks, with a leading
     * zero — i.e. {@code rowGroupOffsets[i]} is the file-global first row index of row group
     * {@code i}, and {@code rowGroupOffsets[ownedFooter.getBlocks().size()] == rowCount}. Used by
     * {@link #findRowGroup(long)} to map a file-global row identity to its owning block in
     * O(log G). Always derived from the full file footer (range-split iterators emit identities
     * in the file's address space; the extractor does not need or want a subset view).
     */
    private final long[] rowGroupOffsets;
    /**
     * Relay for read-time informational warnings, or {@code null} to fall back to emitting directly via
     * {@code HeaderWarning}. Production always supplies one: it is the budget-gated wrapper that caps the whole
     * source and ends in {@code DriverContext#addWarning}. Running on the driver thread is not enough to make the
     * fallback correct — when the scan runs on a node other than the coordinator that thread's response headers do
    * not reach the client — so the {@code null} case is for tests only.
     * See {@link #coercionWarnings()}.
     */
    @Nullable
    private final Consumer<String> warningSink;

    /**
     * Delegates to {@link #ParquetColumnExtractor(StorageObject, ParquetFormatReader, ParquetMetadata, ErrorPolicy, Consumer)}
     * with no warning sink, so coercion warnings emit directly via {@code HeaderWarning} (per-instance cap only, and
     * only visible when the scan happens to run on the coordinator). Tests only; production hands in a sink.
     */
    ParquetColumnExtractor(StorageObject storageObject, ParquetFormatReader reader, ParquetMetadata ownedFooter, ErrorPolicy errorPolicy) {
        this(storageObject, reader, ownedFooter, errorPolicy, null);
    }

    /**
     * @param storageObject the storage handle for the file (extractor borrows it; caller closes)
     * @param reader        a {@link ParquetFormatReader} to use for codec-factory access; the
     *                      extractor never opens iterators through it
     * @param ownedFooter   the {@link ParquetMetadata} for the file. Always the full footer —
     *                      iterators (full-file or range-split) emit file-global row identities,
     *                      so the extractor's address space matches the file rather than any
     *                      split slice.
     * @param errorPolicy   the read's error policy, inherited from the iterator that produced the
     *                      row identities so the deferred columns fail (or warn+null) exactly like
     *                      the eagerly scanned ones
     * @param warningSink   where read-time informational warnings are relayed (budget-gated, ending in the driver's
     *                      warning sink), or {@code null} for direct {@code HeaderWarning} emission
     */
    ParquetColumnExtractor(
        StorageObject storageObject,
        ParquetFormatReader reader,
        ParquetMetadata ownedFooter,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> warningSink
    ) {
        this.storageObject = Objects.requireNonNull(storageObject, "storageObject");
        this.messageLocation = storageObject.path().objectName();
        this.reader = Objects.requireNonNull(reader, "reader");
        this.ownedFooter = Objects.requireNonNull(ownedFooter, "ownedFooter");
        this.errorPolicy = Objects.requireNonNull(errorPolicy, "errorPolicy");
        this.warningSink = warningSink;
        // Deduplicate recoveries: consecutive extract calls re-walk the same row-group rows, so the
        // same malformed row would otherwise be charged to the error budget once per pass over it.
        this.listCorruptionHandler = new ParquetColumnDecoding.ListCorruptionHandler(
            errorPolicy,
            messageLocation,
            warningSink,
            /* deduplicateRecoveries = */ true
        );
        List<BlockMetaData> blocks = ownedFooter.getBlocks();
        this.rowGroupOffsets = new long[blocks.size() + 1];
        long acc = 0;
        for (int i = 0; i < blocks.size(); i++) {
            rowGroupOffsets[i] = acc;
            acc += blocks.get(i).getRowCount();
        }
        rowGroupOffsets[blocks.size()] = acc;
        this.rowCount = acc;
    }

    @Override
    public long rowCount() {
        return rowCount;
    }

    @Override
    public Block[] extract(String[] columnNames, @Nullable DataType[] targetTypes, long[] localPositions, BlockFactory blockFactory)
        throws IOException {
        Objects.requireNonNull(columnNames, "columnNames");
        Objects.requireNonNull(localPositions, "localPositions");
        Objects.requireNonNull(blockFactory, "blockFactory");
        for (String columnName : columnNames) {
            Objects.requireNonNull(columnName, "columnNames must not contain nulls");
            if (columnName.equals(ROW_POSITION_COLUMN)) {
                throw new IllegalArgumentException("cannot extract reserved column [" + ROW_POSITION_COLUMN + "]");
            }
            if (reader.isInExpandedList(columnName)) {
                throw new IllegalStateException("cannot extract [" + columnName + "]: it is read when its list is expanded");
            }
        }
        if (targetTypes != null && targetTypes.length != columnNames.length) {
            throw new IllegalArgumentException(
                "targetTypes length [" + targetTypes.length + "] must match columnNames length [" + columnNames.length + "]"
            );
        }

        int colCount = columnNames.length;
        int count = localPositions.length;
        if (count == 0) {
            Block[] empty = new Block[colCount];
            for (int c = 0; c < colCount; c++) {
                empty[c] = blockFactory.newConstantNullBlock(0);
            }
            return empty;
        }
        if (colCount == 0) {
            return new Block[0];
        }
        // The per-bucket {@link Bucket#sortAndDedup} packs each input slot index into the low
        // {@link #INDEX_BITS} of a long; if the input batch ever exceeds {@link #INDEX_RANGE},
        // packing collapses neighbouring slots into the same packed key and the sort silently
        // corrupts. The optimizer caps the deferred-extraction TopN limit well below this bound
        // today, but enforce the local invariant here so the contract surfaces if either side ever
        // moves.
        if (count > INDEX_RANGE) {
            throw new IllegalArgumentException(
                "extract requested for [" + count + "] positions exceeds packed-sort capacity [" + INDEX_RANGE + "]"
            );
        }

        validatePositions(localPositions, count);

        // Resolve every requested column to its {@link ColumnInfo} once so we have the descriptors
        // ready for the single coalesced fetch (we need their dotted paths to compute the byte
        // ranges) and for the per-column decode loop afterwards. A null info is not a caller error:
        // the name is absent from this file or maps to UNSUPPORTED, matching the eager scan which
        // constant-null-fills the slot. Keep the slot null and skip prefetch/decode/coerce for it.
        MessageType schema = ownedFooter.getFileMetaData().getSchema();
        ColumnInfo[] infos = new ColumnInfo[colCount];
        int resolved = 0;
        for (int c = 0; c < colCount; c++) {
            infos[c] = ParquetFormatReader.resolveColumnInfo(schema, columnNames[c]);
            if (infos[c] != null) {
                resolved++;
                // The decode loops own the fuse-or-cast decision: handed a target-typed view they decode a fused
                // pair in one step and defuse every other pair to the file's type plus castBlock, which is exactly
                // what the eager scan hands them. Retyping every admissible pair here puts this route on that one
                // decision instead of a second copy of it, and leaves nothing for the stitched block to coerce.
                DataType target = targetTypes == null ? null : targetTypes[c];
                if (target != null && target != infos[c].esqlType() && coercionAdmissible(infos[c].esqlType(), target, columnNames[c])) {
                    infos[c] = infos[c].targetTyped(target, reader.declaredDateFormatterFor(columnNames[c]));
                }
            }
        }
        if (resolved == 0) {
            // Empty projection has awkward prefetcher edge cases; with nothing to decode there is
            // also no reason to open row groups.
            Block[] nulls = new Block[colCount];
            try {
                for (int c = 0; c < colCount; c++) {
                    nulls[c] = blockFactory.newConstantNullBlock(count);
                }
                return nulls;
            } catch (Throwable e) {
                ParquetReadFailures.closePreservingCause(e, nulls);
                throw e;
            }
        }

        // Bucket positions by row group once. Per-column decode walks the same buckets, so paying
        // the bucketing cost once across the whole projection is significantly cheaper than
        // re-bucketing per column (the bucket structure is column-agnostic; the in-row-group
        // positions are the same regardless of which column we materialise).
        List<Bucket> buckets = bucketByRowGroup(localPositions, count);

        // Sort+dedup every bucket up-front (independent of decode order). This lets the
        // arrival-order decode loop call PageColumnReader.readBatchSparse without any
        // bucket-vs-bucket coordination.
        for (Bucket bucket : buckets) {
            bucket.sortAndDedup();
        }

        // Projection set keyed on each column descriptor's dotted path. For flat columns this is
        // just the column name; for LIST<primitive> it's e.g. "vals.list.element". This must match
        // ColumnChunkMetaData.getPath().toDotString(), which is what
        // ColumnChunkPrefetcher.computeColumnChunkRanges and PrefetchedRowGroupBuilder both key
        // off. The combined projection covers every *resolved* column for one row group (unresolved
        // names are omitted so the prefetcher never asks for a missing chunk);
        // CoalescedRangeReader merges physically-adjacent chunks (column chunks within one row
        // group are written contiguously in Parquet), so the per-bucket fetch typically resolves
        // to a single S3 GET per row group rather than one per (row group, column).
        Set<String> projection = new java.util.LinkedHashSet<>(resolved);
        for (ColumnInfo info : infos) {
            if (info != null) {
                projection.add(String.join(".", info.descriptor().getPath()));
            }
        }

        // Per-bucket async prefetch is admitted against the node watermark then dispatched.
        // Within the cap we do NOT block on any one fetch before kicking off the next: every
        // admitted bucket's GET is in flight before we touch the first byte. This is the
        // parallelism win — for N admitted row groups end-to-end latency drops from
        // (slowest GET) + (sum of decodes) towards max(slowest GET, fastest GET + sum of decodes),
        // bounded by heap/8 and the per-query concurrency budget inside readBytesAsync.
        @SuppressWarnings("unchecked")
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks>[] futures = (CompletableFuture<
            ColumnChunkPrefetcher.PrefetchedChunks>[]) new CompletableFuture<?>[buckets.size()];

        // result[c][b] = block for column c in bucket b (bucket-visit order). We populate this
        // out of order as buckets' prefetches arrive; the per-column concat happens once every
        // bucket has been decoded so the layout-vs-arrival distinction is local to this method.
        Block[][] perBucketBlocks = new Block[colCount][buckets.size()];
        Block[] result = new Block[colCount];
        try {
            decodeBucketsAsTheyArrive(buckets, infos, schema, columnNames, projection, futures, perBucketBlocks, blockFactory);
            for (int c = 0; c < colCount; c++) {
                if (infos[c] == null) {
                    result[c] = blockFactory.newConstantNullBlock(count);
                    continue;
                }
                // stitchAndGather releases its per-bucket blocks and nulls the array entries so
                // the outer defensive cleanup is a no-op for already-stitched columns.
                Block stitched = stitchAndGather(perBucketBlocks[c], buckets, count, blockFactory);
                result[c] = stitched;
                DataType target = targetTypes == null ? null : targetTypes[c];
                if (target != null && target != infos[c].esqlType()) {
                    // nullFillUncoercible consumes `stitched` (its finally closes it), so clear the
                    // slot first — a throw mid-report must not double-close via the outer
                    // defensive cleanup.
                    result[c] = null;
                    result[c] = nullFillUncoercible(stitched, infos[c].esqlType(), target, columnNames[c], count, blockFactory);
                }
            }
            return result;
        } catch (Throwable e) {
            // Defensive cleanup: anything left in perBucketBlocks (e.g. when decode partially
            // completed before failing, or stitchAndGather threw between two columns) needs
            // releasing. On success, resolved columns have their slots nulled by stitchAndGather;
            // unresolved columns never enter stitch, so those rows stay null by construction.
            // Either way this path is failure-only in practice.
            for (Block[] perBucket : perBucketBlocks) {
                for (Block b : perBucket) {
                    if (b != null) {
                        ParquetReadFailures.closePreservingCause(e, b);
                    }
                }
            }
            for (Block b : result) {
                if (b != null) {
                    ParquetReadFailures.closePreservingCause(e, b);
                }
            }
            throw e;
        }
    }

    /**
     * Admits and dispatches per-bucket prefetches against {@link ParquetIoWatermark}, then drains
     * them in arrival order, decoding every resolved column for each bucket as soon as its bytes
     * land. Later buckets are look-ahead: if the cap would be exceeded, dispatch waits until a
     * live group is decoded and its buffers released. Decode of bucket {@code i} still overlaps
     * with slower in-flight GETs that already admitted — the wall-clock cost of those GETs is no
     * longer additive with decode time.
     *
     * <p>If any prefetch fails, every other in-flight prefetch is cancelled (or its result
     * discarded once it lands) and the original failure is rethrown.
     */
    private void decodeBucketsAsTheyArrive(
        List<Bucket> buckets,
        ColumnInfo[] infos,
        MessageType schema,
        String[] columnNames,
        Set<String> projection,
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks>[] futures,
        Block[][] perBucketBlocks,
        BlockFactory blockFactory
    ) throws IOException {
        // Per-column projected schemas + single-column projection sets reused across every
        // bucket's decode. Building these once outside the drain loop keeps the per-bucket fast
        // path branch-free and avoids re-walking the message schema for each column-bucket pair.
        int colCount = columnNames.length;
        MessageType[] perColumnSchemas = new MessageType[colCount];
        @SuppressWarnings("unchecked")
        Set<String>[] perColumnProjections = (Set<String>[]) new Set<?>[colCount];
        for (int c = 0; c < colCount; c++) {
            if (infos[c] == null) {
                continue;
            }
            // Use the descriptor's first path segment as the top-level field name. For flat
            // columns and LIST<primitive> this equals columnNames[c]; for dotted struct-leaf
            // columns (e.g. "event.action") columnNames[c] is not a top-level schema field and
            // schema.getType(columnNames[c]) would throw.
            perColumnSchemas[c] = new MessageType(schema.getName(), schema.getType(infos[c].descriptor().getPath()[0]));
            perColumnProjections[c] = Set.of(String.join(".", infos[c].descriptor().getPath()));
        }
        String createdBy = ownedFooter.getFileMetaData().getCreatedBy();
        List<BlockMetaData> blocks = ownedFooter.getBlocks();

        Set<String> flatProjectedColumns = new java.util.HashSet<>();
        for (int c = 0; c < colCount; c++) {
            if (infos[c] != null && infos[c].maxRepLevel() == 0) {
                flatProjectedColumns.add(String.join(".", infos[c].descriptor().getPath()));
            }
        }
        RowRanges[] bucketRowRanges = new RowRanges[buckets.size()];
        Set<Integer> visitedRowGroups = new java.util.HashSet<>();
        for (int i = 0; i < buckets.size(); i++) {
            Bucket bucket = buckets.get(i);
            long rgRowCount = blocks.get(bucket.rowGroupIndex).getRowCount();
            RowRanges ranges = buildRowRanges(bucket, rgRowCount);
            bucketRowRanges[i] = ranges;
            if (ranges != null) {
                visitedRowGroups.add(bucket.rowGroupIndex);
            }
        }
        PreloadedRowGroupMetadata preloadedMetadata = PreloadedRowGroupMetadata.preloadOffsetIndexes(
            ownedFooter,
            visitedRowGroups,
            flatProjectedColumns,
            storageObject,
            blockFactory.breaker(),
            reader.ioWatermark(),
            reader.footerBytes()
        );

        // Use CompletableFuture.anyOf in a draining loop so we always pick the next-completed
        // future. Track which slots are still pending via a mutable view over the futures array
        // — completed slots get nulled out and skipped on subsequent iterations. Dispatch is
        // interleaved so a rejected look-ahead can retry after decode releases watermark bytes.
        int dispatched = 0;
        int pending = futures.length;
        RowGroupIo[] inflightLeases = new RowGroupIo[futures.length];
        try (PreloadedRowGroupMetadata metadataToClose = preloadedMetadata) {
            while (pending > 0) {
                dispatched = dispatchAdmittedPrefetches(
                    buckets,
                    blocks,
                    projection,
                    bucketRowRanges,
                    preloadedMetadata,
                    blockFactory,
                    futures,
                    inflightLeases,
                    dispatched
                );
                if (inFlightCount(futures) == 0) {
                    if (dispatched >= buckets.size()) {
                        throw new IllegalStateException("no in-flight prefetch but buckets remain");
                    }
                    futures[dispatched] = startBucketPrefetch(
                        buckets.get(dispatched).rowGroupIndex,
                        blocks.get(buckets.get(dispatched).rowGroupIndex),
                        projection,
                        bucketRowRanges[dispatched],
                        preloadedMetadata,
                        blockFactory,
                        false,
                        false,
                        inflightLeases,
                        dispatched
                    );
                    dispatched++;
                }
                int bucketIdx = waitForNextCompleted(futures);
                ColumnChunkPrefetcher.PrefetchedChunks prefetchedResult;
                try {
                    // waitForNextCompleted's fast path returns a completed slot without reading
                    // the ambient cancel signal. Taking the value through the helper still
                    // observes cancel, so look-ahead buckets that landed during decode of an
                    // earlier group do not keep the worker thread in materialize.
                    prefetchedResult = StorageRetryCancellation.getWithCancellationChecks(futures[bucketIdx]);
                } catch (CompletionException e) {
                    // Unwrap the helper's wrapper; the underlying cause is what callers expect
                    // (e.g. an IOException from S3) and what existing tests assert against.
                    Throwable cause = e.getCause();
                    if (cause instanceof IOException io) {
                        throw io;
                    }
                    if (cause instanceof RuntimeException re) {
                        throw re;
                    }
                    throw new IOException("prefetch failed for row group " + buckets.get(bucketIdx).rowGroupIndex, cause);
                }
                futures[bucketIdx] = null;
                pending--;

                Bucket bucket = buckets.get(bucketIdx);
                BlockMetaData block = blocks.get(bucket.rowGroupIndex);
                int rgRowCount = Math.toIntExact(block.getRowCount());

                try (
                    ParquetDecodeBudget decodeBudget = ParquetDecodeBudget.tracking(
                        reader.ioWatermark(),
                        ParquetDecodeWorkingSet.estimateBytes(block, projection)
                    )
                ) {
                    // Decode every resolved column from this bucket's prefetched chunk map. Each
                    // call passes a single-column projection so PrefetchedRowGroupBuilder only
                    // materialises that column's bytes despite the prefetched map carrying every
                    // projected column for this row group.
                    for (int c = 0; c < colCount; c++) {
                        if (infos[c] == null) {
                            continue;
                        }
                        perBucketBlocks[c][bucketIdx] = decodeBucket(
                            bucket,
                            block,
                            infos[c],
                            columnNames[c],
                            perColumnSchemas[c],
                            perColumnProjections[c],
                            bucketRowRanges[bucketIdx],
                            preloadedMetadata,
                            prefetchedResult.chunks(),
                            rgRowCount,
                            createdBy,
                            blockFactory,
                            decodeBudget
                        );
                    }
                } finally {
                    // Release this bucket's prefetched buffers as soon as the loop exits — the
                    // decoded values now live in perBucketBlocks and the raw bytes are no longer
                    // referenced. Decode extra is already closed; the hold drops with the chunks.
                    prefetchedResult.release().close();
                    finishExtractorLease(inflightLeases, bucketIdx);
                }
            }
        } catch (Throwable t) {
            // Release landed buffers before finish/clearOwner so a waiter cannot take a second
            // overshoot on bytes this bucket still holds.
            for (int i = 0; i < futures.length; i++) {
                CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> f = futures[i];
                if (f != null) {
                    FutureUtils.cancel(f);
                    ColumnChunkPrefetcher.PrefetchedChunks landed;
                    try {
                        landed = f.getNow(null);
                    } catch (Throwable ignored) {
                        landed = null;
                    }
                    if (landed != null) {
                        try {
                            landed.release().close();
                        } catch (Throwable releaseFailure) {
                            t.addSuppressed(releaseFailure);
                        }
                    }
                }
                finishExtractorLease(inflightLeases, i);
            }
            throw t;
        }
    }

    /**
     * Dispatches later buckets as look-ahead until {@link ParquetIoWatermark#tryAdmit} refuses.
     * A required bucket that cannot {@code tryAdmit} takes {@code admitAsync}; look-ahead stays
     * non-blocking {@code GROUP_HOLD}.
     */
    @Nullable
    private static RowRanges buildRowRanges(Bucket bucket, long rgRowCount) {
        int n = bucket.uniqueCount;
        if (n <= 0 || n >= rgRowCount) {
            return null;
        }
        List<long[]> runs = new ArrayList<>();
        int[] pos = bucket.uniquePositions;
        int runStart = pos[0];
        int runEnd = runStart + 1;
        for (int i = 1; i < n; i++) {
            int p = pos[i];
            if (p == runEnd) {
                runEnd++;
            } else {
                runs.add(new long[] { runStart, runEnd });
                runStart = p;
                runEnd = p + 1;
            }
        }
        runs.add(new long[] { runStart, runEnd });
        RowRanges ranges = RowRanges.fromUnsorted(runs, rgRowCount);
        return ranges.isAll() ? null : ranges;
    }

    private int dispatchAdmittedPrefetches(
        List<Bucket> buckets,
        List<BlockMetaData> blocks,
        Set<String> projection,
        RowRanges[] bucketRowRanges,
        @Nullable PreloadedRowGroupMetadata preloadedMetadata,
        BlockFactory blockFactory,
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks>[] futures,
        RowGroupIo[] inflightLeases,
        int dispatched
    ) {
        while (dispatched < buckets.size()) {
            boolean lookahead = inFlightCount(futures) > 0;
            CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = startBucketPrefetch(
                buckets.get(dispatched).rowGroupIndex,
                blocks.get(buckets.get(dispatched).rowGroupIndex),
                projection,
                bucketRowRanges[dispatched],
                preloadedMetadata,
                blockFactory,
                lookahead,
                true,
                inflightLeases,
                dispatched
            );
            if (future == null) {
                break;
            }
            futures[dispatched] = future;
            dispatched++;
        }
        return dispatched;
    }

    /**
     * Starts one bucket GET. Look-ahead uses non-blocking {@code tryAdmit}. A required bucket
     * that cannot {@code tryAdmit} takes {@code admitAsync} and starts the GET on grant, so
     * materialize waits on a ticket rather than a blocking byte wait.
     */
    @Nullable
    private CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> startBucketPrefetch(
        int rowGroupIndex,
        BlockMetaData block,
        Set<String> projection,
        @Nullable RowRanges bucketRowRanges,
        @Nullable PreloadedRowGroupMetadata preloadedMetadata,
        BlockFactory blockFactory,
        boolean lookahead,
        boolean requireHold,
        RowGroupIo[] inflightLeases,
        int bucketIdx
    ) {
        long prefetchBytes = ColumnChunkPrefetcher.computePrefetchBytes(block, projection);
        long admitBytes = ParquetDecodeWorkingSet.admitBytes(block, projection);
        ParquetIoWatermark watermark = reader.ioWatermark();
        ParquetIoWatermark.AdmitHold hold = null;
        if (admitBytes > 0L && watermark != null) {
            hold = watermark.tryAdmit(admitBytes);
            if (hold == null && lookahead && requireHold) {
                return null;
            }
        }
        RowGroupIo lease = leaseForExtractor(rowGroupIndex);
        inflightLeases[bucketIdx] = lease;
        if (hold == null && lookahead == false && admitBytes > 0L && watermark != null) {
            return startBucketTicket(
                rowGroupIndex,
                block,
                projection,
                bucketRowRanges,
                preloadedMetadata,
                blockFactory,
                lease,
                admitBytes,
                watermark
            );
        }
        return startBucketIo(rowGroupIndex, block, projection, bucketRowRanges, preloadedMetadata, blockFactory, lease, watermark, hold);
    }

    private CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> startBucketTicket(
        int rowGroupIndex,
        BlockMetaData block,
        Set<String> projection,
        @Nullable RowRanges bucketRowRanges,
        @Nullable PreloadedRowGroupMetadata preloadedMetadata,
        BlockFactory blockFactory,
        RowGroupIo lease,
        long prefetchBytes,
        ParquetIoWatermark watermark
    ) {
        BooleanSupplier ambient = StorageRetryCancellation.current();
        BooleanSupplier captured = ambient == null ? () -> false : ambient;
        AtomicBoolean abandoned = new AtomicBoolean();
        BooleanSupplier cancel = () -> abandoned.get() || captured.getAsBoolean() || lease.isCancelled();
        CompletableFuture<ParquetIoWatermark.AdmitHold> ticket = new CompletableFuture<>();
        // Fresh or rebound lease; affinity and GET start after grant. Holds no untracked bytes while waiting.
        watermark.admitAsync(prefetchBytes, lease, cancel, Runnable::run).addListener(ActionListener.wrap(hold -> {
            if (ticket.complete(hold) == false) {
                hold.drop();
            }
        }, ticket::completeExceptionally));
        AtomicReference<CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks>> inner = new AtomicReference<>();
        AtomicReference<CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks>> raw = new AtomicReference<>();
        AtomicReference<ParquetIoWatermark.AdmitHold> grantedHold = new AtomicReference<>();
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> composed = ticket.thenCompose(granted -> {
            grantedHold.set(granted);
            if (abandoned.get()) {
                granted.drop();
                return CompletableFuture.failedFuture(new CancellationException());
            }
            try {
                AtomicReference<CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks>> started = new AtomicReference<>();
                StorageRetryCancellation.runWithCancellation(
                    cancel,
                    () -> started.set(
                        startBucketIo(
                            rowGroupIndex,
                            block,
                            projection,
                            bucketRowRanges,
                            preloadedMetadata,
                            blockFactory,
                            lease,
                            watermark,
                            granted,
                            raw
                        )
                    )
                );
                inner.set(started.get());
                if (abandoned.get()) {
                    abandonStartedIo(started.get(), raw.get(), granted);
                }
                return started.get();
            } catch (Exception e) {
                granted.drop();
                return CompletableFuture.failedFuture(e);
            }
        });
        composed.whenComplete((ignored, error) -> {
            if (composed.isCancelled() == false || abandoned.compareAndSet(false, true) == false) {
                return;
            }
            FutureUtils.cancel(ticket);
            watermark.nodeByteBudget().wakeWaiters();
            abandonStartedIo(inner.get(), raw.get(), grantedHold.get());
        });
        return composed;
    }

    private static void abandonStartedIo(
        @Nullable CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> startedIo,
        @Nullable CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> raw,
        @Nullable ParquetIoWatermark.AdmitHold hold
    ) {
        if (startedIo != null) {
            FutureUtils.cancel(startedIo);
        }
        if (raw != null) {
            FutureUtils.cancel(raw);
            releasePrefetchIfLanded(raw);
        } else if (startedIo != null) {
            releasePrefetchIfLanded(startedIo);
        }
        if (hold != null) {
            hold.drop();
        }
    }

    private static void releasePrefetchIfLanded(CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future) {
        try {
            ColumnChunkPrefetcher.PrefetchedChunks landed = future.getNow(null);
            if (landed != null) {
                landed.release().close();
            }
        } catch (Exception ignored) {
            // cancelled or failed GET: hold.drop is on the error path
        }
    }

    private CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> startBucketIo(
        int rowGroupIndex,
        BlockMetaData block,
        Set<String> projection,
        @Nullable RowRanges bucketRowRanges,
        @Nullable PreloadedRowGroupMetadata preloadedMetadata,
        BlockFactory blockFactory,
        RowGroupIo lease,
        @Nullable ParquetIoWatermark watermark,
        @Nullable ParquetIoWatermark.AdmitHold hold
    ) {
        return startBucketIo(
            rowGroupIndex,
            block,
            projection,
            bucketRowRanges,
            preloadedMetadata,
            blockFactory,
            lease,
            watermark,
            hold,
            null
        );
    }

    private CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> startBucketIo(
        int rowGroupIndex,
        BlockMetaData block,
        Set<String> projection,
        @Nullable RowRanges bucketRowRanges,
        @Nullable PreloadedRowGroupMetadata preloadedMetadata,
        BlockFactory blockFactory,
        RowGroupIo lease,
        @Nullable ParquetIoWatermark watermark,
        @Nullable ParquetIoWatermark.AdmitHold hold,
        @Nullable AtomicReference<CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks>> rawHolder
    ) {
        ParquetIoWatermark.ByteGate byteGate = hold == null ? ParquetIoWatermark.ByteGate.UNGATED : ParquetIoWatermark.ByteGate.GROUP_HOLD;
        boolean reserved = hold != null;
        try {
            CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future;
            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, true)) {
                if (bucketRowRanges != null && preloadedMetadata != null && preloadedMetadata.hasOffsetIndexes()) {
                    future = ColumnChunkPrefetcher.prefetchAsync(
                        storageObject,
                        block,
                        projection,
                        bucketRowRanges,
                        preloadedMetadata,
                        rowGroupIndex,
                        block.getRowCount(),
                        blockFactory.breaker(),
                        watermark,
                        hold,
                        reader.footerBytes(),
                        byteGate
                    );
                } else {
                    future = ColumnChunkPrefetcher.prefetchAsync(
                        storageObject,
                        block,
                        projection,
                        blockFactory.breaker(),
                        watermark,
                        hold,
                        reader.footerBytes(),
                        byteGate
                    );
                }
            }
            if (hold != null) {
                long decodeBytes = ParquetDecodeWorkingSet.estimateBytes(block, projection);
                CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> raw = future;
                if (rawHolder != null) {
                    rawHolder.set(raw);
                }
                raw.whenComplete((chunks, error) -> {
                    if (error != null || chunks == null) {
                        hold.drop();
                    } else {
                        hold.dropIoRemainder(decodeBytes);
                    }
                });
                CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> wrapped = raw.thenApply(chunks -> {
                    if (chunks == null) {
                        return chunks;
                    }
                    return new ColumnChunkPrefetcher.PrefetchedChunks(chunks.chunks(), () -> {
                        try {
                            chunks.release().close();
                        } finally {
                            hold.drop();
                        }
                    });
                });
                wrapped.whenComplete((ignored, error) -> {
                    if (wrapped.isCancelled()) {
                        FutureUtils.cancel(raw);
                    }
                });
                future = wrapped;
                reserved = false;
            }
            return future;
        } finally {
            if (reserved) {
                hold.drop();
            }
        }
    }

    /** One lease per physical row-group index, created on first use and rebound after finish. */
    private RowGroupIo[] extractorLeases;

    private RowGroupIo leaseForExtractor(int rowGroupIndex) {
        if (extractorLeases == null) {
            extractorLeases = new RowGroupIo[ownedFooter.getBlocks().size()];
        }
        RowGroupIo lease = extractorLeases[rowGroupIndex];
        if (lease == null || lease.isFinished()) {
            lease = new RowGroupIo();
            extractorLeases[rowGroupIndex] = lease;
            if (storageObject != null) {
                storageObject.bindRowGroup(lease);
            }
        }
        return lease;
    }

    private void finishExtractorLease(RowGroupIo[] inflightLeases, int i) {
        RowGroupIo lease = inflightLeases[i];
        if (lease != null) {
            inflightLeases[i] = null;
            lease.finish();
            ParquetIoWatermark watermark = reader.ioWatermark();
            if (watermark != null) {
                watermark.clearOwner(lease);
            }
        }
    }

    private static int inFlightCount(CompletableFuture<?>[] futures) {
        int count = 0;
        for (CompletableFuture<?> future : futures) {
            if (future != null) {
                count++;
            }
        }
        return count;
    }

    /**
     * Polls the futures array for any completed slot, returning its index. Blocks on
     * {@link CompletableFuture#anyOf} until at least one new future completes, remaining
     * responsive to {@link StorageRetryCancellation}; subsequent scans are O(N) in the
     * per-call array length, which is bounded by the number of surviving row groups
     * (typically &lt; 32).
     */
    private static int waitForNextCompleted(CompletableFuture<?>[] futures) {
        // Fast path: a future from a previous round may already be done. Scan first.
        int idx = findCompleted(futures);
        if (idx >= 0) {
            return idx;
        }
        // Build a snapshot of still-pending futures and wait for one to complete.
        List<CompletableFuture<?>> pendingList = new ArrayList<>(futures.length);
        for (CompletableFuture<?> f : futures) {
            if (f != null) {
                pendingList.add(f);
            }
        }
        if (pendingList.isEmpty()) {
            throw new IllegalStateException("waitForNextCompleted called with no pending futures");
        }
        // anyOf blocks until any future completes (success or failure). We don't use anyOf's
        // result; we re-scan for the now-completed slot to recover the bucket index. That keeps
        // the index ↔ bucket binding without a parallel HashMap lookup. Cancelling the anyOf
        // composite does not cancel the prefetch futures; the caller's catch (Throwable) does.
        try {
            StorageRetryCancellation.getWithCancellationChecks(CompletableFuture.anyOf(pendingList.toArray(CompletableFuture[]::new)));
        } catch (CompletionException ignored) {
            // anyOf surfaces the first failure; ignore here — the caller's
            // getWithCancellationChecks on the failed future will rethrow the underlying
            // cause with proper unwrapping.
        }
        idx = findCompleted(futures);
        if (idx < 0) {
            // Defensive: if anyOf returned but the array shows no completed entry it means the
            // future we waited on was a stale reference. Re-loop on the caller side.
            throw new IllegalStateException("anyOf signalled completion but no future is done");
        }
        return idx;
    }

    private static int findCompleted(CompletableFuture<?>[] futures) {
        for (int i = 0; i < futures.length; i++) {
            CompletableFuture<?> f = futures[i];
            if (f != null && f.isDone()) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Concatenates per-bucket blocks for one column in bucket-visit order and applies the gather
     * permutation that maps caller slots to their position in the concatenated block. This is
     * the same logic the previous synchronous path used; we just feed it pre-decoded per-bucket
     * blocks instead of decoding inside the loop.
     */
    private Block stitchAndGather(Block[] perBucketBlocks, List<Bucket> buckets, int totalCount, BlockFactory blockFactory) {
        Block concatenated = null;
        try {
            if (perBucketBlocks.length == 0) {
                throw new IllegalStateException("no row groups visited for [" + messageLocation + "] (count=" + totalCount + ")");
            }
            for (int b = 0; b < perBucketBlocks.length; b++) {
                if (perBucketBlocks[b] == null) {
                    throw new IllegalStateException("missing decoded block for bucket [" + buckets.get(b).rowGroupIndex + "]");
                }
            }
            // Snapshot inputs before building the replacement so an allocation failure leaves
            // perBucketBlocks intact for the catch below; clear perBucketBlocks before releasing
            // inputs so a close failure never double-closes already-released buckets or joined.
            List<Block> bucketList = Arrays.asList(perBucketBlocks);
            Block[] consumed = perBucketBlocks.length > 1 ? perBucketBlocks.clone() : null;
            Block joined = BlockChunks.concatKeepInputs(bucketList, blockFactory);
            Arrays.fill(perBucketBlocks, null);
            if (consumed != null) {
                ParquetReadFailures.closeConsumedOrReleaseReplacement(joined, consumed);
            }
            concatenated = joined;
            int[] gather = buildGatherPermutation(buckets, totalCount);
            // mayContainDuplicates is true: the same bucket position may serve multiple caller
            // slots when localPositions repeats a row.
            Block filtered = concatenated.filter(true, gather);
            Block toClose = concatenated;
            concatenated = null;
            ParquetReadFailures.closeConsumedOrReleaseReplacement(filtered, toClose);
            return filtered;
        } catch (Throwable e) {
            ParquetReadFailures.closePreservingCause(e, concatenated);
            // Per-bucket blocks live until stitch completes; release any still-present slot here so
            // the caller doesn't have to track them. Null the slots out so the caller's defensive
            // cleanup doesn't double-close.
            for (int i = 0; i < perBucketBlocks.length; i++) {
                Block b = perBucketBlocks[i];
                if (b != null) {
                    ParquetReadFailures.closePreservingCause(e, b);
                    perBucketBlocks[i] = null;
                }
            }
            throw e;
        }
    }

    /**
     * Mirrors {@code validatePlannerTypesAgainstFile}: the narrowing {@link DeclaredTypeCoercions#supports} admits
     * is licensed only for a DECLARED column, so an inferred narrowing null-fills instead. {@code columnName} is
     * the physical name.
     */
    private boolean coercionAdmissible(DataType fileType, DataType target, String columnName) {
        return reader.supportsDeclaredCoercion(fileType, target)
            && (ParquetFormatReader.plannerTypeCompatibleWithFileDerivedType(target, fileType) || reader.isDeclaredTypeColumn(columnName));
    }

    /**
     * Null-fills a column this file cannot supply as the query's type at all, and reports it under the policy.
     * Every pair {@link #coercionAdmissible} accepts is retyped in {@link #extract} and coerced by the decode
     * loops, which leaves the stitched block already at its target; so a column reaching here is one whose pair
     * is inadmissible, and there is nothing to cast. Always consumes {@code physical}.
     */
    private Block nullFillUncoercible(
        Block physical,
        DataType fileType,
        DataType target,
        String columnName,
        int count,
        BlockFactory factory
    ) {
        try {
            // Inside the try: the caller has already cleared its slot, so an AssertionError thrown before the
            // finally below would leak `physical` and contradict this method's "always consumes" contract.
            assert coercionAdmissible(fileType, target, columnName) == false
                : "admissible pair ["
                    + fileType.typeName()
                    + " -> "
                    + target.typeName()
                    + "] on column ["
                    + columnName
                    + "] reached the null-fill sink; extract retypes every admissible pair, so the decode loops own it";
            if (reader.isDeclaredTypeColumn(columnName)) {
                // A declared column follows the policy, as on the eager scan; skip_row never defers extraction
                // for a declared read, so a live sink here means null_field.
                DeclaredTypeCoercions.onUncoercibleColumn(
                    columnName,
                    messageLocation,
                    fileType,
                    target,
                    castBlockWarnings() == null ? null : uncoercibleColumnWarnings()
                );
            } else {
                // Once per column: every deferred batch rediscovers the same file-level mismatch.
                uncoercibleColumnWarnings().addOnce(DeclaredTypeCoercions.uncoercibleColumnDetail(columnName, fileType, target));
            }
            return factory.newConstantNullBlock(count);
        } finally {
            physical.close();
        }
    }

    /**
     * Lazily-created sink for per-value declared-coercion failures (capped response Warning
     * headers + nulled cells); shared by every column and {@link #extract} call of this extractor
     * so the per-instance cap is per deferred-extraction pass, mirroring the per-iterator sink the
     * eager scan paths keep ({@code ParquetColumnIterator#coercionWarnings()}). Emitted messages go
     * to {@link #warningSink} when supplied (the budget-gated driver-thread relay that caps the whole
     * source) or directly via {@code HeaderWarning} otherwise. Single driver thread owns the instance
     * (see the class Javadoc threading note).
     */
    private SkipWarnings coercionWarnings;

    private SkipWarnings coercionWarnings() {
        if (coercionWarnings == null) {
            String prefix = "Some values in [" + messageLocation + "] cannot be read as the column type; ";
            coercionWarnings = new SkipWarnings(
                prefix + "returning null",
                prefix + SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME,
                warningSink
            );
        }
        return coercionWarnings;
    }

    private SkipWarnings uncoercibleColumnWarnings;

    /**
     * The sink for a column this file cannot supply as the query's type at all ({@link #nullFillUncoercible}), under the
     * summary the eager per-file validation uses, so a column reads under one message whichever path decodes it.
     * Lazily created and shared by every {@link #extract} call, so {@link SkipWarnings#addOnce} reports a column once.
     */
    private SkipWarnings uncoercibleColumnWarnings() {
        if (uncoercibleColumnWarnings == null) {
            uncoercibleColumnWarnings = new SkipWarnings(DeclaredTypeCoercions.uncoercibleColumnsNullSummary(messageLocation), warningSink);
        }
        return uncoercibleColumnWarnings;
    }

    /** See {@link #nullListElementWarnings()}. */
    private SkipWarnings nullListElementWarnings;

    /**
     * The sink for the notice that a LIST column returned fewer values than the file holds, because its lists carry
     * null elements an ES|QL multivalue cannot represent. Lazily created and shared by every column and
     * {@link #extract} call of this extractor, so {@link SkipWarnings#addOnce} deduplicates one column's notice
     * across every sparse run the deferred pass decodes.
     * <p>
     * Like {@link #coercionWarnings()} — and unlike {@link #castBlockWarnings()} — this is always live: the drop is
     * forced by the Block representation, so it happens under every {@code error_mode} and must be announced under
     * every {@code error_mode}. This keeps the deferred pass agreeing with the eager scan of the same file, which is
     * the invariant the whole extractor is built around — with one honest asymmetry: the notice caveats the rows this
     * pass actually returned, and {@link ParquetColumnDecoding#skipListValues} walks past the others without inspecting
     * their definition levels, so a file whose null elements all sit in rows a TopN discarded warns on the eager scan
     * and not here.
     */
    private SkipWarnings nullListElementWarnings() {
        if (nullListElementWarnings == null) {
            nullListElementWarnings = new SkipWarnings(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, warningSink);
        }
        return nullListElementWarnings;
    }

    /**
     * The per-value coercion-failure sink handed to {@code castBlock}, or {@code null} under
     * {@code fail_fast} so the failure propagates — identical to the eager iterators'
     * policy-aware {@code coercionWarnings()}. Its being {@code null} also fails a declared column the
     * file cannot supply at all ({@link #nullFillUncoercible}) under {@code fail_fast}, exactly as the eager
     * per-file validation does; otherwise that column, and the same fallback for an inferred column
     * (which widens or nulls under every policy), report on {@link #uncoercibleColumnWarnings()}.
     */
    @Nullable
    private SkipWarnings castBlockWarnings() {
        return errorPolicy.isStrict() ? null : coercionWarnings();
    }

    private void validatePositions(long[] localPositions, int count) {
        long min = localPositions[0];
        long max = localPositions[0];
        for (int i = 1; i < count; i++) {
            long p = localPositions[i];
            if (p < min) min = p;
            if (p > max) max = p;
        }
        if (min < 0 || max >= rowCount) {
            throw new IllegalArgumentException("row position out of range [0, " + rowCount + "): min=" + min + ", max=" + max);
        }
    }

    /**
     * Group every requested position into a per-row-group {@link Bucket}. Each bucket stores the
     * caller slot ({@code originalIndex}) and the in-row-group position for every entry; the
     * order of insertion is the order positions appear in {@code localPositions}, so the
     * concatenated output later in {@link #stitchAndGather} preserves that ordering and the
     * gather permutation we build inline maps caller slot directly into concatenated space.
     */
    private List<Bucket> bucketByRowGroup(long[] localPositions, int count) {
        Map<Integer, Bucket> byRg = new HashMap<>();
        List<Bucket> ordered = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            long pos = localPositions[i];
            int rgIndex = findRowGroup(pos);
            Bucket b = byRg.get(rgIndex);
            if (b == null) {
                b = new Bucket(rgIndex);
                byRg.put(rgIndex, b);
                ordered.add(b);
            }
            int inGroup = Math.toIntExact(pos - rowGroupOffsets[rgIndex]);
            b.add(i, inGroup);
        }
        return ordered;
    }

    /**
     * Builds the permutation {@code gather} where {@code gather[callerSlot]} is the position in
     * the concatenated unique-position block (whose layout is {@code bucket0 ++ bucket1 ++ …} in
     * visit order) holding the value for that caller slot. Combines the per-bucket concatenation
     * offset with each entry's {@code runToBucketSlot} index to produce every gather index in one
     * pass.
     */
    private static int[] buildGatherPermutation(List<Bucket> buckets, int totalCount) {
        int[] gather = new int[totalCount];
        int offset = 0;
        for (Bucket b : buckets) {
            int n = b.size;
            for (int i = 0; i < n; i++) {
                int callerSlot = b.originalIndex[i];
                int posInBucket = b.runToBucketSlot[i];
                gather[callerSlot] = offset + posInBucket;
            }
            offset += b.uniqueCount;
        }
        return gather;
    }

    /**
     * Decodes the surviving rows for one row group, dispatching to the flat (rep-level 0) or
     * list (rep-level &gt; 0) sparse-read path. Returns a block with {@code bucket.uniqueCount}
     * positions ordered by ascending in-row-group position; the caller stitches per-bucket blocks
     * into the concatenated output and uses the gather permutation to route caller slots and replay
     * duplicates.
     */
    private Block decodeBucket(
        Bucket bucket,
        BlockMetaData block,
        ColumnInfo info,
        String columnName,
        MessageType projectedSchema,
        Set<String> projection,
        @Nullable RowRanges bucketRowRanges,
        @Nullable PreloadedRowGroupMetadata preloadedMetadata,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> prefetched,
        int rgRowCount,
        String createdBy,
        BlockFactory blockFactory,
        ParquetDecodeBudget decodeBudget
    ) throws IOException {
        String colPath = String.join(".", info.descriptor().getPath());
        boolean hasOffsetIndex = info.maxRepLevel() == 0
            && bucketRowRanges != null
            && preloadedMetadata != null
            && preloadedMetadata.getOffsetIndex(bucket.rowGroupIndex, colPath) != null;
        RowRanges builderRanges = hasOffsetIndex ? bucketRowRanges : null;
        PrefetchedPageReadStore store;
        try {
            store = PrefetchedRowGroupBuilder.build(
                block,
                bucket.rowGroupIndex,
                projectedSchema,
                projection,
                builderRanges,
                preloadedMetadata,
                prefetched,
                reader.codecFactory(),
                blockFactory.breaker(),
                decodeBudget
            );
        } catch (IllegalArgumentException e) {
            throw ParquetReadFailures.wrap(e, "Failed to read Parquet column [" + columnName + "] in file [" + messageLocation + "]");
        }
        try (store) {
            if (info.maxRepLevel() == 0) {
                RowRanges readerRanges = hasOffsetIndex ? bucketRowRanges : RowRanges.all(rgRowCount);
                return decodeFlat(bucket, info, store, rgRowCount, readerRanges, blockFactory);
            }
            return decodeList(bucket, info, columnName, store, projectedSchema, rgRowCount, createdBy, blockFactory);
        } catch (Exception e) {
            throw ParquetReadFailures.wrap(
                e,
                "Failed to read Parquet column ["
                    + columnName
                    + "] (type "
                    + info.esqlType()
                    + ") at row group ["
                    + (bucket.rowGroupIndex + 1)
                    + "] in file ["
                    + messageLocation
                    + "]"
            );
        }
    }

    /**
     * Flat-column sparse decode via {@link PageColumnReader#readBatchSparse}. The reader walks
     * the row-group rows in source order, alternating skips and reads to produce exactly the
     * surviving rows.
     */
    private Block decodeFlat(
        Bucket bucket,
        ColumnInfo info,
        PrefetchedPageReadStore store,
        int rgRowCount,
        RowRanges readerRanges,
        BlockFactory blockFactory
    ) {
        PageReader pr = store.getPageReader(info.descriptor());
        try (
            PageColumnReader pageReader = new PageColumnReader(
                pr,
                info.descriptor(),
                info,
                readerRanges,
                // A retyped view decodes a coercion in this loop, so the warning sink follows the policy as the
                // eager scan's does; the eager scan additionally carries a failed-position sink, which this path
                // does not -- see decodeList. Unused for a column decoded at its own type, which coerces nothing.
                castBlockWarnings(),
                warningSink
            )
        ) {
            return pageReader.readBatchSparse(rgRowCount, blockFactory, bucket.uniquePositions, bucket.uniqueCount);
        }
    }

    /**
     * List-column sparse decode. parquet-mr's {@link ColumnReader} is repetition-aware so we
     * walk the row-group rows in source order via {@link ParquetColumnDecoding#skipListValues} and
     * {@link ParquetColumnDecoding#readListColumn}, alternating skip/read runs in lock-step
     * with the unique survivor positions. Same in-memory chunks as the flat path; we only swap
     * the decoder.
     */
    private Block decodeList(
        Bucket bucket,
        ColumnInfo info,
        String columnName,
        PrefetchedPageReadStore store,
        MessageType projectedSchema,
        int rgRowCount,
        String createdBy,
        BlockFactory blockFactory
    ) {
        ColumnReadStoreImpl crs = new ColumnReadStoreImpl(
            store,
            new ParquetColumnDecoding.NoOpGroupConverter(projectedSchema),
            projectedSchema,
            createdBy != null ? createdBy : ""
        );
        ColumnReader cr = crs.getColumnReader(info.descriptor());
        ParquetColumnDecoding.ListColumnReader listReader = ParquetColumnDecoding.ListColumnReader.bind(
            cr,
            info,
            listCorruptionHandler,
            columnName,
            messageLocation,
            bucket.rowGroupIndex,
            rowGroupOffsets[bucket.rowGroupIndex]
        );

        int unique = bucket.uniqueCount;
        int[] positions = bucket.uniquePositions;
        // Decompose into contiguous runs the same way PageColumnReader does for the flat path;
        // each run yields one readListColumn call against ColumnReader, and gaps between runs
        // are handled by skipListValues. List-read is unavoidably row-by-row at the rep-level
        // boundary, so the runs help amortise the per-row builder begin/endPositionEntry cost.
        List<Block> chunks = new ArrayList<>();
        int cursor = 0;
        int runStart = 0;
        try {
            while (runStart < unique) {
                int p = positions[runStart];
                int gap = p - cursor;
                if (gap > 0) {
                    ParquetColumnDecoding.skipListValues(listReader, gap);
                    cursor += gap;
                }
                int runEnd = runStart + 1;
                while (runEnd < unique && positions[runEnd] == positions[runEnd - 1] + 1) {
                    runEnd++;
                }
                int runLength = runEnd - runStart;
                // A retyped view decodes a coercion in this loop, so the sink follows the policy. No failed-position
                // sink: skip_row defers nothing once any column is declared, which covers every declared read. An
                // inferred pair can still be partial -- commonType(long, unsigned_long) is unsigned_long and a
                // negative long fails it -- so with no declared column under skip_row the cell nulls here where the
                // eager scan drops the row, a divergence older than this change. The dropped-null-element notice is
                // unconditional.
                chunks.add(
                    ParquetColumnDecoding.readListColumn(
                        listReader,
                        info,
                        runLength,
                        blockFactory,
                        columnName,
                        castBlockWarnings(),
                        null,
                        warningSink,
                        nullListElementWarnings()
                    )
                );
                cursor += runLength;
                runStart = runEnd;
            }
            // No need to drain trailing rows: ColumnReader is bounded by the row group's chunk
            // and we discard it at end of try-with-resources without consuming further values.
            if (chunks.size() == 1) {
                Block only = chunks.get(0);
                chunks.clear();
                return only;
            }
            return PageColumnReader.concatAndRelease(chunks, blockFactory);
        } catch (RuntimeException | Error e) {
            for (Block c : chunks) {
                ParquetReadFailures.closePreservingCause(e, c);
            }
            throw e;
        }
    }

    @Override
    public void close() {
        // The StorageObject is owned by the caller (source factory). The extractor borrows it; the
        // caller closes it when the driver finishes. The cached footer is just metadata — no
        // resources to release.
    }

    /**
     * Binary-searches {@link #rowGroupOffsets} for the row group that owns {@code position}.
     * Returns an index into {@code ownedFooter.getBlocks()}.
     */
    private int findRowGroup(long position) {
        // rowGroupOffsets[i] is the first row of block i; blocks span [offsets[i], offsets[i+1]).
        // binarySearch on a strictly-increasing prefix sum: when found, position is the first row
        // of the block with that offset; otherwise the negative insertion point identifies the
        // first offset > position, and the owning block is one before that.
        int idx = Arrays.binarySearch(rowGroupOffsets, 0, rowGroupOffsets.length - 1, position);
        if (idx >= 0) {
            return idx;
        }
        return (-idx - 1) - 1;
    }

    /**
     * Per-row-group accumulator. Holds the caller slots and in-row-group positions for every
     * request that lands in this bucket, in input order. After {@link #sortAndDedup} the bucket
     * also exposes {@link #uniquePositions} (strictly-ascending) and {@link #runToBucketSlot}
     * (per-input-slot index into the per-bucket output block).
     */
    private static final class Bucket {
        final int rowGroupIndex;
        int[] originalIndex = new int[4];
        int[] inGroupPositions = new int[4];
        int size = 0;

        // Populated by sortAndDedup:
        int[] uniquePositions;
        int uniqueCount;
        /**
         * For sorted input slot {@code i}, the index in the per-bucket unique-position output
         * block holding the value for that input. When the bucket has no duplicates this is the
         * identity {@code [0, uniqueCount)}; with duplicates it routes each duplicate to its
         * single decoded value.
         */
        int[] runToBucketSlot;

        Bucket(int rowGroupIndex) {
            this.rowGroupIndex = rowGroupIndex;
        }

        void add(int callerSlot, int inGroupPos) {
            if (size == originalIndex.length) {
                int newCap = originalIndex.length * 2;
                originalIndex = Arrays.copyOf(originalIndex, newCap);
                inGroupPositions = Arrays.copyOf(inGroupPositions, newCap);
            }
            originalIndex[size] = callerSlot;
            inGroupPositions[size] = inGroupPos;
            size++;
        }

        /**
         * Sorts (inGroupPosition, callerSlot) pairs ascending by position, then deduplicates
         * adjacent equal positions. After this call:
         * <ul>
         *   <li>{@link #uniquePositions}/{@link #uniqueCount} satisfy
         *       {@code PageColumnReader.readBatchSparse}'s strictly-ascending contract.</li>
         *   <li>{@link #runToBucketSlot} maps each (now-sorted) entry to its slot in the
         *       per-bucket output block produced by the per-RG decode.</li>
         *   <li>{@link #originalIndex} is reordered in lockstep with the sort so the gather
         *       step in {@link ParquetColumnExtractor#buildGatherPermutation} maps caller slots
         *       to {@code runToBucketSlot} positions correctly.</li>
         * </ul>
         */
        void sortAndDedup() {
            // Pack (position, callerSlot) into a single long to drive a primitive sort. {@link #size}
            // is bounded by the input {@code localPositions.length} which {@link #extract} caps at
            // {@link #INDEX_RANGE} on entry, so the slot half of every packed long fits in
            // {@link #INDEX_BITS} unambiguously.
            assert size <= INDEX_RANGE : "bucket size [" + size + "] exceeds packed-sort capacity [" + INDEX_RANGE + "]";
            long[] packed = new long[size];
            for (int i = 0; i < size; i++) {
                // inGroupPositions are non-negative ints, so the high 49 bits hold the position
                // unsigned and Arrays.sort gives ascending position order.
                packed[i] = ((long) inGroupPositions[i] << INDEX_BITS) | (originalIndex[i] & INDEX_MASK);
            }
            Arrays.sort(packed);
            int[] sortedOriginal = new int[size];
            int[] sortedPositions = new int[size];
            for (int i = 0; i < size; i++) {
                sortedPositions[i] = (int) (packed[i] >>> INDEX_BITS);
                sortedOriginal[i] = (int) (packed[i] & INDEX_MASK);
            }
            originalIndex = sortedOriginal;
            inGroupPositions = sortedPositions;

            uniquePositions = new int[size];
            runToBucketSlot = new int[size];
            int u = 0;
            int prev = -1;
            for (int i = 0; i < size; i++) {
                int p = sortedPositions[i];
                if (i == 0 || p != prev) {
                    uniquePositions[u++] = p;
                    prev = p;
                }
                runToBucketSlot[i] = u - 1;
            }
            uniqueCount = u;
        }
    }

    /**
     * Bit budget for the packed (position, slot) sort: {@link #INDEX_BITS} for the slot,
     * {@code 64 - INDEX_BITS} for the position. The slot half must fit every input slot index, so
     * {@link #extract} caps {@code localPositions.length} at {@link #INDEX_RANGE} on entry — that
     * upper bound (16_384) is the local invariant of this packed-sort scheme and is independent of
     * any caller-side TopN limit. The remaining 49 bits address Parquet files up to roughly 500
     * trillion rows, well past anything realistic.
     */
    private static final int INDEX_BITS = 14;
    private static final int INDEX_RANGE = 1 << INDEX_BITS;
    private static final long INDEX_MASK = INDEX_RANGE - 1L;
}
