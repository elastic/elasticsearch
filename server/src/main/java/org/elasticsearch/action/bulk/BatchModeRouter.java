/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.document.column.LongTupleCursor;
import org.apache.lucene.document.column.ObjectTupleCursor;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.DataStream;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.escf.EscfArrayColumns;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.escf.EscfBatchScatterer;
import org.elasticsearch.escf.EscfColumn;
import org.elasticsearch.escf.EscfColumnCursor;
import org.elasticsearch.escf.EscfColumnKind;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceSchema;
import org.elasticsearch.sourcebatch.SourceValueType;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

/**
 * Router of the items of a bulk that are in one batch: decides each item's destination shard and builds the
 * per-shard {@link SourceBatch}es. A bulk has one for each pre-built batch it carries, and {@link BatchRouterSet}
 * holds them. Provided-batch mode maps pre-built {@link EscfBatch} rows to shards and scatters; x-content mode
 * delegates encoding and routing to {@link BulkBatchEncoders} (TODO: temporary — goes away once all
 * producers build ESCF at the index-abstraction level). In x-content mode only indices with
 * {@code index.batch_indexing} enabled are encoded; items of other indices keep their inline source.
 */
final class BatchModeRouter implements Releasable {

    /**
     * One concrete backing index plus its routing and its global partition base.
     * {@code partitionBase + localShardId} is the global partition id for a row going to this target.
     */
    private record IndexTarget(Index index, IndexRouting routing, int shardCount, int partitionBase) {}

    /** The name of the index abstraction targeted by the items whose rows are in this router's batch; null in x-content mode. */
    @Nullable
    final String indexAbstractionName;
    @Nullable
    private final EscfBatch source;
    /**
     * Global partition id for each row. Initialized to {@code -1} (unclaimed / discard).
     * {@link #buildGrouping} overwrites entries for successfully routed rows with their real partition
     * ids; any remaining {@code -1} entries identify rows without an item, which go to the discard partition.
     */
    @Nullable
    private final int[] partitionIds;
    @Nullable
    private final BulkItemRequest[] items;
    @Nullable
    private IndexTarget[] targets;
    private int targetCount;
    /** Sum of all {@link IndexTarget#shardCount()} values; also the next available partitionBase. */
    private int totalPartitions;

    /**
     * Target index (into {@link #targets}) for each row. Allocated lazily on the first second-target
     * sighting; stays null while {@code targetCount <= 1}. Zero-filled allocation is safe because all
     * rows recorded before the second target belongs to target 0 (the default zero value is correct).
     */
    @Nullable
    private int[] rowTargets;

    private int lastRow = -1;
    private int routedCount;
    private boolean scattered;
    private boolean routingFailed;
    private boolean groupingBuilt;
    private boolean closed;

    private final Recycler<BytesRef> recycler;

    // x-content mode state (null in provided-batch mode)
    @Nullable
    private final BulkBatchEncoders encoders;
    /** Per-bulk cache of the {@code index.batch_indexing} decision per concrete index (x-content mode only). */
    private final Map<Index, Boolean> batchEnabledByIndex = new HashMap<>();

    BatchModeRouter(String indexAbstractionName, EscfBatch source, Recycler<BytesRef> recycler) {
        this.indexAbstractionName = indexAbstractionName;
        this.source = source;
        this.partitionIds = new int[source.docCount()];
        Arrays.fill(this.partitionIds, -1);
        this.items = new BulkItemRequest[source.docCount()];
        this.recycler = recycler;
        this.encoders = null;
    }

    private BatchModeRouter(BulkBatchEncoders encoders, Recycler<BytesRef> recycler) {
        this.indexAbstractionName = null;
        this.source = null;
        this.partitionIds = null;
        this.items = null;
        this.recycler = recycler;
        this.encoders = encoders;
    }

    /**
     * Returns the x-content mode router for this bulk, or {@code null} when batch indexing does not apply.
     * Bulks carrying pre-built batches are handled by {@link BatchRouterSet#create}.
     */
    @Nullable
    static BatchModeRouter createForXContent(BulkRequest bulkRequest, boolean batchIndexingSupported, Recycler<BytesRef> recycler) {
        return createForXContent(bulkRequest, batchIndexingSupported, EscfArrayColumns.LEGACY, recycler);
    }

    /**
     * As {@link #createForXContent(BulkRequest, boolean, Recycler)}, where {@code arrayColumns} is passed to the
     * {@link BulkBatchEncoders}.
     */
    @Nullable
    static BatchModeRouter createForXContent(
        BulkRequest bulkRequest,
        boolean batchIndexingSupported,
        EscfArrayColumns arrayColumns,
        Recycler<BytesRef> recycler
    ) {
        if (batchIndexingSupported == false || bulkRequest.isSimulated() || bulkRequest.requests().isEmpty()) {
            return null;
        }
        for (DocWriteRequest<?> request : bulkRequest.requests()) {
            if ((request instanceof IndexRequest indexRequest && BulkBatchEncoders.isItemBatchEligible(indexRequest)) == false) {
                return null;
            }
        }
        return new BatchModeRouter(new BulkBatchEncoders(recycler, arrayColumns), recycler);
    }

    /** The batch this router routes the rows of; {@code null} in x-content mode. */
    @Nullable
    EscfBatch source() {
        return source;
    }

    /**
     * Whether {@link #preResolveTimestamps} has anything to do for this router: its batch is for a TSDB data stream,
     * the only kind of target that selects the backing index of each document by its timestamp.
     */
    boolean resolvesTimestamps(ProjectMetadata project) {
        if (encoders != null || source == null) {
            return false;
        }
        IndexAbstraction ia = project.getIndicesLookup().get(indexAbstractionName);
        if (ia == null) {
            return false;
        }
        DataStream dataStream = DataStream.resolveDataStream(ia, project);
        return dataStream != null && IndexMode.isTsdb(dataStream.getIndexMode());
    }

    /**
     * Resolves {@code @timestamp} from the ESCF columns and caches it on each item's
     * {@link IndexRequest} via {@link IndexRequest#setTimeSeriesTimestamp}. Must be called before the
     * per-item routing loop (before {@link #route}) so that
     * {@link DataStream#getWriteIndex(IndexRequest, ProjectMetadata)} finds the memoized value and can
     * select the correct backing index.
     *
     * <p>No-op in x-content mode (items have inline source) and for non-TSDB data streams.
     *
     * <p>All-or-none: if every request already has a timestamp set (producer supplied it out-of-band),
     * returns immediately. A mixed batch (some set, some not) throws.
     *
     * @param requests the items whose rows this router's batch holds; each row-bearing {@link IndexRequest}'s
     *                 row index is used to map it to the batch column
     * @throws IllegalArgumentException if {@code @timestamp} is missing, an unsupported kind,
     *                                  or a row has no value for it
     */
    void preResolveTimestamps(ProjectMetadata project, List<DocWriteRequest<?>> requests) {
        if (resolvesTimestamps(project) == false) {
            return;
        }

        // Build a row→IndexRequest map so we can set timestamps by row index.
        // Rows arrive in ascending order per the bulk invariant; any non-row-bearing request is skipped.
        IndexRequest[] byRow = new IndexRequest[source.docCount()];
        boolean anyHasTimestamp = false;
        boolean anyLacksTimestamp = false;
        for (DocWriteRequest<?> req : requests) {
            if (req instanceof IndexRequest ir && ir.indexSource().hasSourceRow()) {
                int rowIndex = ir.indexSource().rowIndex();
                if (rowIndex >= 0 && rowIndex < byRow.length) {
                    byRow[rowIndex] = ir;
                    if (ir.getTimeSeriesTimestamp() != null) {
                        anyHasTimestamp = true;
                    } else {
                        anyLacksTimestamp = true;
                    }
                }
            }
        }

        if (anyHasTimestamp && anyLacksTimestamp) {
            throw new IllegalArgumentException(
                "pre-built batch for ["
                    + indexAbstractionName
                    + "] has a mix of requests with and without a pre-set timestamp;"
                    + " either all requests must supply a timestamp (producer-side) or none"
            );
        }
        if (anyHasTimestamp) {
            // All timestamps pre-supplied by the producer — nothing to resolve.
            return;
        }

        // Find the @timestamp column index.
        SourceSchema schema = source.schema();
        int leaf = schema.findLeaf(DataStream.TIMESTAMP_FIELD_NAME, 0);
        if (leaf < 0) {
            throw new IllegalArgumentException(
                "pre-built batch for ["
                    + indexAbstractionName
                    + "] targets a TSDB data stream but the batch has no ["
                    + DataStream.TIMESTAMP_FIELD_NAME
                    + "] column; the batch producer must include a timestamp column"
            );
        }

        EscfColumn col = source.column(leaf);
        byte kind = col.kind();

        switch (kind) {
            case EscfColumnKind.LONG -> resolveTimestampsFromLong(col, byRow);
            case EscfColumnKind.STRING -> resolveTimestampsFromString(col, byRow);
            case EscfColumnKind.UNION -> resolveTimestampsFromUnion(col, byRow);
            default -> throw new UnsupportedOperationException(
                "pre-built batch for ["
                    + indexAbstractionName
                    + "] has a ["
                    + DataStream.TIMESTAMP_FIELD_NAME
                    + "] column of unsupported kind ["
                    + EscfColumnKind.name(kind)
                    + "]; the batch producer must encode the timestamp as a LONG (epoch millis), STRING (ISO-8601), or UNION column"
            );
        }
    }

    /**
     * Resolves {@code @timestamp} from a LONG (epoch-millis) column and caches on each row's
     * {@link IndexRequest}. An absent row throws because TSDB requires every document to have a timestamp.
     */
    private void resolveTimestampsFromLong(EscfColumn col, IndexRequest[] byRow) {
        int docCount = source.docCount();
        boolean[] seen = new boolean[docCount];
        LongTupleCursor cursor = col.longCursor();
        int r;
        while ((r = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
            setTimestampOnRequest(byRow, r, Instant.ofEpochMilli(cursor.longValue()));
            seen[r] = true;
        }
        checkAllRowsHaveTimestamp(seen, byRow, indexAbstractionName);
    }

    /**
     * Resolves {@code @timestamp} from a STRING (ISO-8601 or epoch-millis) column and caches on each
     * row's {@link IndexRequest}.
     */
    private void resolveTimestampsFromString(EscfColumn col, IndexRequest[] byRow) {
        int docCount = source.docCount();
        boolean[] seen = new boolean[docCount];
        ObjectTupleCursor<BytesRef> cursor = col.bytesRefCursor(false);
        int r;
        while ((r = cursor.nextDoc()) != DocIdSetIterator.NO_MORE_DOCS) {
            BytesRef bytes = cursor.value();
            String text = bytes.utf8ToString();
            Instant ts = DataStream.getTimestampFromRawValue(text);
            setTimestampOnRequest(byRow, r, ts);
            seen[r] = true;
        }
        checkAllRowsHaveTimestamp(seen, byRow, indexAbstractionName);
    }

    /**
     * Resolves {@code @timestamp} from a UNION column (dispatching on the per-row type byte) and
     * caches on each row's {@link IndexRequest}.
     */
    private void resolveTimestampsFromUnion(EscfColumn col, IndexRequest[] byRow) {
        int docCount = source.docCount();
        boolean[] seen = new boolean[docCount];
        EscfColumnCursor cursor = col.cursor();
        BytesRef scratch = new BytesRef();
        while (cursor.nextPresent()) {
            int r = cursor.row();
            byte typeByte = cursor.typeByte();
            Instant ts;
            if (typeByte == SourceValueType.LONG) {
                ts = DataStream.getTimestampFromRawValue(cursor.longValue());
            } else if (typeByte == SourceValueType.INT) {
                ts = DataStream.getTimestampFromRawValue(cursor.intValue());
            } else if (typeByte == SourceValueType.STRING) {
                BytesRef bytes = cursor.binaryValue(scratch);
                ts = DataStream.getTimestampFromRawValue(bytes.utf8ToString());
            } else {
                throw new UnsupportedOperationException(
                    "pre-built batch for ["
                        + indexAbstractionName
                        + "] row "
                        + r
                        + " has a UNION ["
                        + DataStream.TIMESTAMP_FIELD_NAME
                        + "] value of unsupported type ["
                        + SourceValueType.name(typeByte)
                        + "]; expected LONG or STRING"
                );
            }
            setTimestampOnRequest(byRow, r, ts);
            seen[r] = true;
        }
        checkAllRowsHaveTimestamp(seen, byRow, indexAbstractionName);
    }

    private static void checkAllRowsHaveTimestamp(boolean[] seen, IndexRequest[] byRow, String indexAbstractionName) {
        for (int row = 0; row < seen.length; row++) {
            if (seen[row] == false && byRow[row] != null) {
                throw new IllegalArgumentException(
                    "pre-built batch for ["
                        + indexAbstractionName
                        + "] row "
                        + row
                        + " has no ["
                        + DataStream.TIMESTAMP_FIELD_NAME
                        + "] value; every TSDB document must have a timestamp"
                );
            }
        }
    }

    private void setTimestampOnRequest(IndexRequest[] byRow, int row, Instant rawTimestamp) {
        Instant ts = DataStream.getCanonicalTimestampBound(rawTimestamp);
        IndexRequest ir = byRow[row];
        if (ir != null) {
            ir.setTimeSeriesTimestamp(ts);
        }
    }

    /**
     * Records one item for routing. For the provided-batch mode the actual shard assignment is
     * deferred until {@link #buildGrouping}; for x-content the item is encoded and routed immediately.
     *
     * @param requestsByShard the grouping map to fill; both modes write into it
     */
    void route(
        BulkItemRequest bulkItem,
        DocWriteRequest<?> request,
        Index concreteIndex,
        IndexRouting routing,
        ProjectMetadata project,
        Map<ShardId, List<BulkItemRequest>> requestsByShard
    ) {
        if (encoders != null) {
            request.preRoutingProcess(routing);
            int shardId = BulkBatchEncoders.NOT_BATCHABLE;
            if (isBatchEnabledFor(concreteIndex, project)) {
                shardId = encoders.tryEncodeAndRoute((IndexRequest) request, concreteIndex, routing, project);
            }
            if (shardId == BulkBatchEncoders.NOT_BATCHABLE) {
                shardId = request.route(routing);
            }
            request.postRoutingProcess(routing);
            requestsByShard.computeIfAbsent(new ShardId(concreteIndex, shardId), k -> new ArrayList<>()).add(bulkItem);
        } else {
            IndexRequest batchItem = (IndexRequest) request;
            int targetIdx = prepareRouting(batchItem, concreteIndex, routing, project);
            recordDeferredItem(bulkItem, batchItem.indexSource().rowIndex(), targetIdx);
        }
    }

    /**
     * Whether {@code index.batch_indexing} is on for the index. Items of a disabled index keep their inline
     * source without abandoning batching for the other indices of the bulk. The setting is {@code Final}, so
     * the decision is cached for the lifetime of this router.
     */
    private boolean isBatchEnabledFor(Index concreteIndex, ProjectMetadata project) {
        return batchEnabledByIndex.computeIfAbsent(concreteIndex, idx -> {
            // An index missing from the project is not batchable; leave it on the inline-source path instead of failing the bulk.
            IndexMetadata indexMetadata = project.index(idx);
            return indexMetadata != null && IndexSettings.isBatchIndexingEnabled(indexMetadata.getSettings());
        });
    }

    /**
     * Validates the request, resolves (or registers) the concrete-index target, and returns the target
     * index into {@link #targets}.
     */
    private int prepareRouting(IndexRequest request, Index concreteIndex, IndexRouting routing, ProjectMetadata project) {
        // Linear scan over targets (typically 1–2 entries at a TSDB rollover boundary; no Map needed).
        for (int i = 0; i < targetCount; i++) {
            Index t = targets[i].index();
            // == short-circuit: same object is the common case within one backing-index generation.
            if (t == concreteIndex || t.equals(concreteIndex)) {
                return i;
            }
        }

        // New concrete index — validate routing strategy and register the target.
        if (routing instanceof IndexRouting.ExtractFromSource) {
            if (routing instanceof IndexRouting.ExtractFromSource.ForIndexDimensions == false) {
                throw new IllegalArgumentException(
                    "index ["
                        + concreteIndex.getName()
                        + "] routes by extracting fields from _source, but this bulk supplies a pre-built source batch"
                        + " with no inline source; supply a pre-computed _tsid or use an index whose routing depends"
                        + " only on _id/_routing"
                );
            }
        }
        int shardCount = project.getIndexSafe(concreteIndex).getNumberOfShards();
        int partitionBase = totalPartitions;
        totalPartitions += shardCount;

        IndexTarget newTarget = new IndexTarget(concreteIndex, routing, shardCount, partitionBase);
        if (targets == null) {
            targets = new IndexTarget[2];
        } else if (targetCount == targets.length) {
            targets = Arrays.copyOf(targets, targetCount * 2);
        }
        targets[targetCount] = newTarget;
        int newTargetIdx = targetCount;
        targetCount++;

        // Allocate rowTargets exactly once, on the transition from 1→2 targets. == 2 (not >= 2)
        // ensures later targets don't re-allocate and discard already-written assignments. Zero fill
        // is correct: every row recorded before this call belongs to target 0.
        if (targetCount == 2) {
            rowTargets = new int[source.docCount()];
        }

        return newTargetIdx;
    }

    private void recordDeferredItem(BulkItemRequest bulkItem, int rowIndex, int targetIdx) {
        int docCount = source.docCount();
        if (rowIndex < 0 || rowIndex >= docCount) {
            throw new IllegalArgumentException(
                "rowIndex " + rowIndex + " is out of range [0, " + docCount + ") for pre-built batch [" + indexAbstractionName + "]"
            );
        }
        if (rowIndex <= lastRow) {
            throw new IllegalArgumentException(
                "rowIndex "
                    + rowIndex
                    + " is not strictly greater than the previous row "
                    + lastRow
                    + " of pre-built batch ["
                    + indexAbstractionName
                    + "]; rows must arrive in ascending order"
            );
        }
        lastRow = rowIndex;
        items[rowIndex] = bulkItem;
        if (rowTargets != null) {
            rowTargets[rowIndex] = targetIdx;
        }
        routedCount++;
    }

    /**
     * Completes routing for provided-batch mode: computes the shard assignment for each deferred
     * item and adds it to {@code requestsByShard}, then returns that map. In x-content mode the
     * items were already routed in {@link #route}, so this is a no-op that returns the map as-is.
     * Must be called exactly once per bulk; {@link #shardBatches()} scatters the source data to
     * match the grouping produced here.
     *
     * <p>Rows with no corresponding item, because the item was dropped before it was routed (a closed
     * index, a validation failure), are left with {@code partitionIds == -1}; the scatter step remaps
     * them to a discard partition that is released and never mapped to a shard.
     */
    Map<ShardId, List<BulkItemRequest>> buildGrouping(
        Map<ShardId, List<BulkItemRequest>> requestsByShard,
        BiConsumer<BulkItemRequest, Exception> onItemFailure
    ) {
        assert groupingBuilt == false : "buildGrouping called more than once";
        groupingBuilt = true;
        if (encoders != null) {
            return requestsByShard;
        }
        if (routedCount == 0) {
            return requestsByShard;
        }
        try {
            if (targetCount == 1) {
                routeSingleTarget(requestsByShard);
            } else {
                routeMultipleTargets(requestsByShard);
            }
        } catch (Exception e) {
            // The trio does not give us a row index, so we cannot isolate which row(s) caused the
            // problem. Fail every deferred item with the same exception.
            routingFailed = true; // no valid grouping exists, so shardBatches() must not attempt a scatter
            for (int i = 0; i < source.docCount(); i++) {
                if (items[i] != null) {
                    onItemFailure.accept(items[i], e);
                }
            }
        }
        return requestsByShard;
    }

    /**
     * Fast path for a single concrete index. Collects claimed rows (skipping any orphans), routes
     * them, and fills partitionIds for claimed rows only; orphan rows retain their {@code -1}.
     */
    private void routeSingleTarget(Map<ShardId, List<BulkItemRequest>> requestsByShard) {
        IndexTarget target = targets[0];
        int n = source.docCount();

        // When no item was dropped, every row is claimed and the claimed row i is row i, so no row mapping is needed: passing null
        // keeps the dense routing path, which avoids building the mapping here and its inverse in the tsid calculation.
        // Otherwise collect the claimed rows: those of items that were dropped before route() have no item.
        boolean dense = routedCount == n;
        int[] claimedRows = dense ? null : new int[routedCount];
        IndexRequest[] requests = new IndexRequest[routedCount];
        int k = 0;
        for (int row = 0; row < n; row++) {
            if (items[row] != null) {
                if (dense == false) {
                    claimedRows[k] = row;
                }
                requests[k] = (IndexRequest) items[row].request();
                k++;
            }
        }

        target.routing().preProcess(requests);
        int[] shards = target.routing().indexShard(requests, source, claimedRows);
        target.routing().postProcess(requests);
        for (int i = 0; i < k; i++) {
            int row = dense ? i : claimedRows[i];
            int shardId = shards[i];
            partitionIds[row] = shardId; // partitionBase is 0 for target 0
            requestsByShard.computeIfAbsent(new ShardId(target.index(), shardId), ignored -> new ArrayList<>()).add(items[row]);
        }
    }

    /**
     * Routes multiple targets. Builds per-target row-index arrays, calls the routing trio once per
     * target (rollover-safe: each target has its own dimension predicate), then fills
     * {@link #partitionIds} and {@code requestsByShard} atomically.
     *
     * <p>All target routing completes before {@code requestsByShard} is modified, so a failure on any
     * target leaves {@code requestsByShard} untouched. Orphan rows (null items) are skipped.
     */
    private void routeMultipleTargets(Map<ShardId, List<BulkItemRequest>> requestsByShard) {
        int n = source.docCount();
        // Count rows per target to size the per-target arrays.
        int[] targetRowCounts = new int[targetCount];
        for (int row = 0; row < n; row++) {
            if (items[row] != null) {
                targetRowCounts[rowTargets[row]]++;
            }
        }

        // Build per-target row-index arrays (in ascending order) and IndexRequest arrays.
        int[][] rowsByTarget = new int[targetCount][];
        IndexRequest[][] requestsByTarget = new IndexRequest[targetCount][];
        for (int t = 0; t < targetCount; t++) {
            rowsByTarget[t] = new int[targetRowCounts[t]];
            requestsByTarget[t] = new IndexRequest[targetRowCounts[t]];
        }
        int[] fill = new int[targetCount];
        for (int row = 0; row < n; row++) {
            if (items[row] != null) {
                int t = rowTargets[row];
                int slot = fill[t]++;
                rowsByTarget[t][slot] = row;
                requestsByTarget[t][slot] = (IndexRequest) items[row].request();
            }
        }

        // Route each target. Collect shard ids before touching requestsByShard so a failure on a
        // later target leaves earlier targets' items out of the map (all-or-none).
        // No try/finally around postProcess: indexShard() clears batchHashes at entry (before it
        // can throw), so the routing object is already clean on failure. Calling postProcess() in
        // a finally would itself throw (batchHashes == null) and mask the real exception.
        // The failed items are never re-routed, so the preProcess side-effect (auto-generated id)
        // on partially-processed requests is harmless.
        int[][] shardsByTarget = new int[targetCount][];
        for (int t = 0; t < targetCount; t++) {
            IndexTarget target = targets[t];
            target.routing().preProcess(requestsByTarget[t]);
            shardsByTarget[t] = target.routing().indexShard(requestsByTarget[t], source, rowsByTarget[t]);
            target.routing().postProcess(requestsByTarget[t]);
        }

        // All routing succeeded — commit to partitionIds and requestsByShard.
        for (int t = 0; t < targetCount; t++) {
            IndexTarget target = targets[t];
            int[] rows = rowsByTarget[t];
            int[] shards = shardsByTarget[t];
            for (int k = 0; k < rows.length; k++) {
                int row = rows[k];
                int globalPartition = target.partitionBase() + shards[k];
                partitionIds[row] = globalPartition;
                requestsByShard.computeIfAbsent(new ShardId(target.index(), shards[k]), key -> new ArrayList<>()).add(items[row]);
            }
        }
    }

    /**
     * Returns the per-shard batches. The caller owns every returned batch. Building them hands the
     * underlying buffers to the returned batches, so this may be called at most once per bulk. The failure-store redirect pass must not
     * call it: redirected items are new requests carrying inline source.
     *
     * <p>In provided-batch mode, returns empty if {@link #buildGrouping} failed to route, since no
     * valid grouping exists to scatter.
     *
     * @throws IllegalStateException if called more than once
     */
    Map<ShardId, SourceBatch> shardBatches() {
        if (encoders != null) {
            return encoders.finalizeBatches();
        }
        if (routingFailed) {
            return Map.of();
        }
        if (scattered) {
            throw new IllegalStateException("shard batches were already built for this bulk");
        }
        scattered = true;
        if (routedCount == 0) {
            return Map.of();
        }
        return scatter();
    }

    private Map<ShardId, SourceBatch> scatter() {
        int n = source.docCount();
        boolean hasOrphans = routedCount != n;
        int discardPartition = totalPartitions; // only meaningful when hasOrphans
        int totalPartitionsForScatter = hasOrphans ? totalPartitions + 1 : totalPartitions;

        // Remap unclaimed rows (partitionIds == -1) to the discard partition.
        if (hasOrphans) {
            for (int row = 0; row < n; row++) {
                if (partitionIds[row] < 0) {
                    partitionIds[row] = discardPartition;
                }
            }
        }

        EscfBatch[] parts;
        try (EscfBatchScatterer scatterer = new EscfBatchScatterer(recycler)) {
            parts = scatterer.scatter(source, partitionIds, totalPartitionsForScatter);
        }
        boolean success = false;
        try {
            // Immediately release the discard partition — it is the only copy of orphan rows and must
            // not be mapped to any shard.
            if (hasOrphans && parts[discardPartition] != null) {
                parts[discardPartition].close();
                parts[discardPartition] = null;
            }

            Map<ShardId, SourceBatch> result = new HashMap<>();
            int[] nextRow = new int[totalPartitions];
            for (int row = 0; row < n; row++) {
                int globalPartition = partitionIds[row];
                EscfBatch part = parts[globalPartition];
                if (part == null) {
                    // Only the discard partition, released above, has no batch: it holds the rows without an item.
                    assert globalPartition == discardPartition : "null partition " + globalPartition + " for row " + row;
                    continue;
                }

                // Recover the ShardId from the global partition: find which target owns this partition.
                IndexTarget target = targetForPartition(globalPartition);
                int localShardId = globalPartition - target.partitionBase();
                result.putIfAbsent(new ShardId(target.index(), localShardId), part);

                IndexRequest req = (IndexRequest) items[row].request();
                req.indexSource().setSourceRow(part, nextRow[globalPartition]++, req.indexSource().contentType());
            }
            success = true;
            return result;
        } finally {
            if (success == false) {
                Releasables.close(parts);
            }
        }
    }

    /** Returns the target that owns the given global partition id. Linear scan; N is typically 1–2. */
    private IndexTarget targetForPartition(int globalPartition) {
        for (int t = 0; t < targetCount; t++) {
            IndexTarget target = targets[t];
            if (globalPartition >= target.partitionBase() && globalPartition < target.partitionBase() + target.shardCount()) {
                return target;
            }
        }
        throw new AssertionError("no target found for global partition " + globalPartition);
    }

    /**
     * Verifies 1:1 alignment between shard items and their batch rows. The wire format rebuilds row
     * numbers from item ordinal, so misalignment would silently index the wrong source.
     */
    static void validateBatchAlignment(Map<ShardId, List<BulkItemRequest>> requestsByShard, Map<ShardId, SourceBatch> shardBatches) {
        for (Map.Entry<ShardId, List<BulkItemRequest>> entry : requestsByShard.entrySet()) {
            List<BulkItemRequest> items = entry.getValue();
            SourceBatch shardBatch = shardBatches.get(entry.getKey());
            if (shardBatch == null) {
                for (BulkItemRequest item : items) {
                    if (item.request() instanceof IndexRequest indexRequest && indexRequest.indexSource().hasSourceRow()) {
                        throw new IllegalStateException(
                            "item ["
                                + item.id()
                                + "] of shard ["
                                + entry.getKey()
                                + "] holds a source-row reference but its shard request has no batch attached;"
                                + " it would be indexed with an empty source"
                        );
                    }
                }
            } else if (BulkShardBatch.rowsAlignWithItems(shardBatch, items) == false) {
                throw new IllegalStateException(
                    "batch for shard ["
                        + entry.getKey()
                        + "] does not align with its items (batch rows: "
                        + shardBatch.docCount()
                        + ", items: "
                        + items.size()
                        + "); this indicates a bug in the scatter logic"
                );
            }
        }
    }

    /** Releases the encoders and the provided batch. Safe to call more than once. */
    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        Releasables.close(encoders, source);
    }
}
