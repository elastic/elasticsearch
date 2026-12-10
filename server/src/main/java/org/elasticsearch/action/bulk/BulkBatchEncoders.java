/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MappingMetadata;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.cluster.routing.RoutingExtractor;
import org.elasticsearch.common.cache.Cache;
import org.elasticsearch.common.cache.CacheBuilder;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.Strings;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.mapper.Mapper;
import org.elasticsearch.index.mapper.vectors.DenseVectorFieldMapper;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.simdjson.JsonParsingException;
import org.elasticsearch.sourcebatch.LeafSink;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.sourcebatch.SourceBatchEncoder;
import org.elasticsearch.xcontent.XContentType;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

/**
 * Per-bulk helper that performs single-pass {@code XContent → ESCF} encoding while shard routing is
 * being computed, accumulating one row per item directly into the destination shard's row partition
 * inside an {@link EscfEncoder}. There is one encoder per concrete write index encountered in the
 * bulk; each encoder fans rows out to many partitions (one per destination shard).
 *
 * <p>Lifecycle: created at the start of a {@link BulkOperation#doRun() bulk run} only when
 * {@link #isBulkBatchEligible} returns true (i.e. every item in the bulk is structurally eligible
 * for batch encoding), used inside the initial-pass shard grouping, finalized via
 * {@link #finalizeBatches} just before per-shard {@code BulkShardRequest}s are constructed, and
 * {@link #close closed} when the bulk operation tears down.
 *
 * <p>Routing parity with the source-parser-based path is preserved by feeding the routing strategy's
 * {@link RoutingExtractor} (when one is available) data sourced from the encoder's parse pass.
 * Routing strategies without an extractor (Unpartitioned / Partitioned / IdAndRoutingOnly) fall
 * through to {@link IndexRouting#indexShard(IndexRequest)} since they don't need source parsing.
 * If the extractor throws (e.g. an array at a matched routing column), the helper catches it,
 * disables itself for the remainder of the bulk, and every item routes through the inline-source
 * path.
 *
 * <p>Bulk-wide all-or-nothing: the decision to use batch encoding is made once for the whole bulk by
 * the pre-scan in {@link BulkOperation#doRun()}. If a runtime encoder failure happens mid-grouping
 * — typically because the source bytes that already passed {@code BulkRequestParser} validation
 * fail the encoder's full parse — {@link #tryEncodeAndRoute} signals that via {@link #disabled()}
 * and the rest of the bulk goes through the inline-source path. {@link #finalizeBatches} returns an
 * empty map when disabled, so previously-committed rows are simply discarded and items keep their
 * inline source.
 */
final class BulkBatchEncoders implements Releasable {

    private static final Logger logger = LogManager.getLogger(BulkBatchEncoders.class);

    /** Sentinel returned from {@link #tryEncodeAndRoute} when the item cannot be batch-encoded. */
    static final int NOT_BATCHABLE = -1;

    /**
     * {@link DenseVectorFieldMapper#floatElementPaths} per mapping, keyed by the mapping's hash. Indices that share a mapping,
     * such as the backing indices of a data stream, share an entry, and an updated mapping gets a new one. Reading the paths
     * means decompressing and parsing the mapping, which this saves on every bulk.
     */
    private static final Cache<String, Set<String>> FLOAT_ELEMENT_PATHS = CacheBuilder.<String, Set<String>>builder()
        .setMaximumWeight(1024)
        .build();

    private static final class IndexState {
        final SourceBatchEncoder encoder;
        final RoutingExtractor extractor;
        final Map<ShardId, List<PendingAttachment>> pendingByShard = new HashMap<>();

        IndexState(SourceBatchEncoder encoder, RoutingExtractor extractor) {
            this.encoder = encoder;
            this.extractor = extractor;
        }
    }

    private record PendingAttachment(IndexRequest indexRequest, int rowIndex) {}

    /**
     * The transport version from which a node reads ESCF batches whose ARRAY columns have a 4-byte
     * {@link org.elasticsearch.escf.EscfColumnKind#FLOAT} child. Until every node in the cluster is on it, the encoders keep
     * float vector elements in 8-byte {@code DOUBLE} children, which every node reads.
     */
    static final TransportVersion ESCF_FLOAT_ARRAY_COLUMN = TransportVersion.fromName("escf_float_array_column");

    private final Recycler<BytesRef> recycler;
    /** Whether the encoders keep the elements of float vectors in 4-byte children, see {@link #ESCF_FLOAT_ARRAY_COLUMN}. */
    private final boolean floatArrayColumns;
    private final Map<Index, IndexState> indexStates = new HashMap<>();
    private boolean disabled;
    private boolean finalized;
    private boolean closed;

    /** Creates encoders that take their pages from {@code recycler}. */
    BulkBatchEncoders(Recycler<BytesRef> recycler) {
        this(recycler, false);
    }

    /**
     * Creates encoders that take their pages from {@code recycler}, keeping the elements of float vectors in 4-byte children
     * when {@code floatArrayColumns} is set, which it may be only when every node in the cluster supports
     * {@link #ESCF_FLOAT_ARRAY_COLUMN}.
     */
    BulkBatchEncoders(Recycler<BytesRef> recycler, boolean floatArrayColumns) {
        this.recycler = recycler;
        this.floatArrayColumns = floatArrayColumns;
    }

    /** Whether every node in the cluster of {@code state} reads ESCF batches with 4-byte float array children. */
    static boolean supportsFloatArrayColumns(ClusterState state) {
        return state.getMinTransportVersion().supports(ESCF_FLOAT_ARRAY_COLUMN);
    }

    /**
     * Returns true if every item in {@code bulkRequest} is structurally eligible to be batch-encoded:
     * an {@link IndexRequest} with inline source bytes, a known content type, and no pre-attached
     * batch row. If false, the bulk goes through the inline-source path end-to-end and no encoder
     * helper is created.
     */
    static boolean isBulkBatchEligible(BulkRequest bulkRequest) {
        if (bulkRequest.isSimulated()) {
            return false;
        }
        for (DocWriteRequest<?> request : bulkRequest.requests) {
            if (request instanceof IndexRequest indexRequest) {
                if (isItemBatchEligible(indexRequest) == false) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return bulkRequest.requests.isEmpty() == false;
    }

    /**
     * Per-item batch eligibility. Used by {@link #isBulkBatchEligible}; exposed for tests so the
     * pre-scan logic can be exercised in isolation.
     */
    static boolean isItemBatchEligible(IndexRequest request) {
        return request.indexSource().hasSource() && request.getContentType() != null && request.indexSource().hasSourceRow() == false;
    }

    /**
     * True after {@link #tryEncodeAndRoute} has hit a runtime encoder failure. Once disabled, the
     * helper still returns shard ids (so grouping can continue normally) but no batches are produced
     * by {@link #finalizeBatches} — every item ends up routed via the inline-source path.
     */
    boolean disabled() {
        return disabled;
    }

    /**
     * Encode {@code request} into the per-(concrete-index) encoder, compute its shard id (via the
     * routing strategy's extractor when applicable, falling back to
     * {@link IndexRouting#indexShard(IndexRequest)} otherwise), commit the staged row to the
     * destination shard's partition, and return the shard id.
     *
     * @return the destination shard id within {@code concreteIndex}, or {@link #NOT_BATCHABLE} if
     *         the encoder failed for this item — in which case the entire bulk's batch is
     *         abandoned ({@link #disabled()} becomes true) and the caller must route the item via
     *         {@link IndexRouting#indexShard(IndexRequest)} on the inline source.
     */
    int tryEncodeAndRoute(IndexRequest request, Index concreteIndex, IndexRouting indexRouting, ProjectMetadata project) {
        if (disabled) {
            return NOT_BATCHABLE;
        }
        IndexState state = indexStates.computeIfAbsent(
            concreteIndex,
            idx -> new IndexState(
                new EscfEncoder(recycler, true, floatElementPaths(project.index(idx)), floatArrayColumns),
                indexRouting.newRoutingExtractor()
            )
        );
        if (state.extractor != null) {
            state.extractor.reset();
        }
        LeafSink sink = state.extractor != null ? state.extractor : LeafSink.NO_OP;
        XContentType contentType = request.getContentType();
        try {
            state.encoder.parseToScratch(request.indexSource().bytes(), contentType, sink);
        } catch (Exception e) {
            // Either the source bytes failed the encoder's parse (rare — they already passed
            // BulkRequestParser validation), or the extractor threw because it can't handle the
            // input (e.g. an array at a matched routing column). Either way, abandon the entire
            // bulk's batch: items already committed are discarded by finalizeBatches returning
            // empty, and subsequent items skip encoding (see the disabled check above). The
            // encoder's scratch will be reset at the start of the next parseToScratch call, so we
            // don't need to clean up here.
            logger.debug("batch encoding / routing extraction failed; abandoning batch for the rest of this bulk", e);
            disabled = true;
            return NOT_BATCHABLE;
        }
        int shardIdInt = state.extractor != null ? state.extractor.computeShardId(request) : indexRouting.indexShard(request);
        ShardId destShardId = new ShardId(concreteIndex, shardIdInt);
        try {
            int rowIndex = state.encoder.commitScratchTo(shardIdInt);
            state.pendingByShard.computeIfAbsent(destShardId, k -> new ArrayList<>()).add(new PendingAttachment(request, rowIndex));
        } catch (JsonParsingException e) {
            // A string value the encoder staged without reading turned out malformed when it was copied. The encoder discarded
            // the row, so this is a failed parse, handled like a parseToScratch failure.
            logger.debug("batch encoding failed on commit; abandoning batch for the rest of this bulk", e);
            disabled = true;
            return NOT_BATCHABLE;
        } catch (Exception e) {
            // commitScratchTo failure indicates internal-state corruption (IO error on the
            // underlying stream). Surface it; the per-item catch in groupRequestsByShards turns it
            // into a per-item failure response.
            throw new IllegalStateException("Failed to commit batch row for item to shard " + destShardId, e);
        }
        return shardIdInt;
    }

    /**
     * The paths whose array elements the encoder for {@code indexMetadata} parses as floats: the {@code float} and
     * {@code bfloat16} {@code dense_vector}s its mapping already has. A vector mapped only once the shard parses this bulk is
     * missing here and is encoded as doubles, as are all vectors when the mapping cannot be read, which the shard then narrows.
     * None are parsed as floats for an index whose {@code _source} may keep the text of its vectors
     * ({@link DenseVectorFieldMapper#sourceMayKeepVectorText}), nor are vectors whose text {@code synthetic_source_keep} keeps.
     */
    static Set<String> floatElementPaths(@Nullable IndexMetadata indexMetadata) {
        final MappingMetadata mapping = indexMetadata == null ? null : indexMetadata.mapping();
        if (mapping == null || DenseVectorFieldMapper.sourceMayKeepVectorText(indexMetadata.getSettings())) {
            return Set.of();
        }
        try {
            final Mapper.SourceKeepMode indexKeepMode = Mapper.SYNTHETIC_SOURCE_KEEP_INDEX_SETTING.get(indexMetadata.getSettings());
            return FLOAT_ELEMENT_PATHS.computeIfAbsent(
                mapping.getSha256() + "/" + indexKeepMode,
                key -> Set.copyOf(DenseVectorFieldMapper.floatElementPaths(mapping.sourceAsMap(), indexKeepMode))
            );
        } catch (ExecutionException | RuntimeException e) {
            logger.debug(() -> Strings.format("cannot read the dense_vector paths of the mapping of [%s]", indexMetadata.getIndex()), e);
            return Set.of();
        }
    }

    /**
     * Build the batch for every shard that received committed rows, set the batch row reference
     * on each item routed there (replacing inline source bytes with a row reference), and return
     * the resulting batches keyed by ShardId. Returns an empty map when {@link #disabled()} is true.
     * The caller owns every returned batch.
     *
     * <p>Building a partition hands its buffers to the returned batch, so this may be called at most
     * once per bulk. The failure-store redirect pass must not call it: redirected items are new
     * requests that were never batch-encoded.
     *
     * @throws IllegalStateException if called more than once
     */
    Map<ShardId, SourceBatch> finalizeBatches() {
        if (finalized) {
            throw new IllegalStateException("batches were already finalized for this bulk");
        }
        finalized = true;
        if (disabled) {
            return Map.of();
        }
        Map<ShardId, SourceBatch> batchesByShard = new HashMap<>();
        boolean success = false;
        try {
            for (IndexState state : indexStates.values()) {
                for (Map.Entry<ShardId, List<PendingAttachment>> entry : state.pendingByShard.entrySet()) {
                    List<PendingAttachment> pending = entry.getValue();
                    if (pending.isEmpty()) {
                        continue;
                    }
                    ShardId shardId = entry.getKey();
                    SourceBatch batch = state.encoder.buildPartition(shardId.getId());
                    batchesByShard.put(shardId, batch);
                    for (PendingAttachment attachment : pending) {
                        attachment.indexRequest.indexSource().setSourceRow(batch, attachment.rowIndex);
                    }
                }
            }
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(batchesByShard.values());
            }
        }
        return batchesByShard;
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        for (IndexState state : indexStates.values()) {
            state.encoder.close();
        }
        indexStates.clear();
    }
}
