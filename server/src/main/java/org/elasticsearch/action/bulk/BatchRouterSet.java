/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.escf.EscfBatch;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.sourcebatch.SourceBatch;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

/**
 * Coordinator for the {@link BatchModeRouter}s of one bulk. A bulk may carry pre-built {@link EscfBatch}es for
 * several index abstractions (data streams, plain indices, or aliases); each item is dispatched to the router
 * holding the batch of its abstraction, found by the name of the abstraction. A bulk without pre-built
 * batches is handled by a single x-content mode router, which this set passes every item to.
 *
 * <p>When the bulk has exactly one router, the common case, this class delegates to it directly and skips the
 * key lookup.
 */
final class BatchRouterSet implements Releasable {

    /** The only router of the bulk; non-null when the bulk has exactly one, or in x-content mode. */
    @Nullable
    private final BatchModeRouter sole;

    /** Whether {@link #sole} is an x-content mode router, which takes every item without a batch lookup. */
    private final boolean xContent;

    /** The routers by {@link BatchModeRouter#indexAbstractionName}; non-null only when the bulk has two or more pre-built batches. */
    @Nullable
    private final Map<String, BatchModeRouter> routers;

    /**
     * The router that routes to each concrete index, to reject a bulk with batches for two abstractions that write
     * to the same index, as an alias and the index it points to. Non-null only together with {@link #routers}.
     */
    @Nullable
    private final Map<Index, BatchModeRouter> routersByIndex;

    /**
     * The router of each pre-built batch, found by the batch itself, which is what an item's row points to, and not by
     * a name. It compares batches by identity: the question is which batch an item's row is in. Null in x-content mode.
     */
    @Nullable
    private final Map<SourceBatch, BatchModeRouter> routersByBatch;

    private BatchRouterSet(BatchModeRouter sole, boolean xContent, @Nullable Map<SourceBatch, BatchModeRouter> routersByBatch) {
        this.sole = sole;
        this.xContent = xContent;
        this.routers = null;
        this.routersByIndex = null;
        this.routersByBatch = routersByBatch;
    }

    private BatchRouterSet(Map<String, BatchModeRouter> routers, Map<SourceBatch, BatchModeRouter> routersByBatch) {
        this.sole = null;
        this.xContent = false;
        this.routers = routers;
        this.routersByIndex = new HashMap<>();
        this.routersByBatch = routersByBatch;
    }

    /**
     * Returns the router set for this bulk, or {@code null} when batch indexing does not apply. When the bulk
     * carries pre-built batches, the set owns them, taken from the request; if this throws, they are released.
     *
     * @throws IllegalStateException    if pre-built batches are present but batch indexing is not supported on this node
     * @throws IllegalArgumentException if any item is not an {@link IndexRequest} carrying a source-row reference, if
     *                                  any batch is not an {@link EscfBatch}, if one batch is supplied under several
     *                                  keys, if an item holds a row of a batch that was not supplied, if two items
     *                                  hold the same row of a batch, or if a row of a batch is held by no item, beyond
     *                                  one row for each item that had already failed and is {@code null} in the bulk
     */
    @Nullable
    static BatchRouterSet create(BulkRequest bulkRequest, boolean batchIndexingSupported, Recycler<BytesRef> recycler) {
        return create(bulkRequest, batchIndexingSupported, false, recycler);
    }

    /**
     * As {@link #create(BulkRequest, boolean, Recycler)}, where {@code floatArrayColumns} says whether the encoders of x-content
     * items may keep float vector elements in 4-byte children (see {@link BulkBatchEncoders#ESCF_FLOAT_ARRAY_COLUMN}).
     */
    @Nullable
    static BatchRouterSet create(
        BulkRequest bulkRequest,
        boolean batchIndexingSupported,
        boolean floatArrayColumns,
        Recycler<BytesRef> recycler
    ) {
        if (bulkRequest.hasPreBuiltBatches() == false) {
            BatchModeRouter xContentRouter = BatchModeRouter.createForXContent(
                bulkRequest,
                batchIndexingSupported,
                floatArrayColumns,
                recycler
            );
            return xContentRouter == null ? null : new BatchRouterSet(xContentRouter, true, null);
        }
        if (batchIndexingSupported == false) {
            throw new IllegalStateException(
                "pre-built source batch submitted but batch indexing is not supported"
                    + " (setting disabled, feature flag off, or mixed-version cluster)"
            );
        }
        Map<String, SourceBatch> provided = bulkRequest.takePreBuiltBatches();
        boolean success = false;
        try {
            for (DocWriteRequest<?> request : bulkRequest.requests()) {
                if (request == null) {
                    // an item that already failed, when the index it needed could not be created or rolled over
                    continue;
                }
                if (request instanceof IndexRequest indexRequest) {
                    if (indexRequest.indexSource().hasSourceRow() == false) {
                        throw new IllegalArgumentException(
                            "item targeting index ["
                                + request.index()
                                + "] must carry a source-row reference when a pre-built batch is attached"
                        );
                    }
                } else {
                    throw new IllegalArgumentException(
                        "["
                            + request.opType()
                            + "] operation on index ["
                            + request.index()
                            + "] cannot be mixed with pre-built source batches; every item of such a bulk must be an index"
                            + " request carrying a source-row reference"
                    );
                }
            }
            BatchRouterSet set = forBatches(provided, recycler);
            // If this throws the set is not closed: the batches are released below, once each, which is all it would do.
            validateItemRows(bulkRequest.requests(), set);
            success = true;
            return set;
        } finally {
            if (success == false) {
                // The same batch may have been supplied under several keys, and must be released once.
                Set<SourceBatch> distinct = Collections.newSetFromMap(new IdentityHashMap<>());
                distinct.addAll(provided.values());
                Releasables.close(distinct);
            }
        }
    }

    /**
     * Creates a router set from pre-built batches, each keyed by the name of the index abstraction the items that
     * hold its rows target. On success the set owns the batches; if this throws, the caller still owns all of them.
     *
     * @throws IllegalArgumentException if any batch is not an {@link EscfBatch}, or if one is supplied under several keys
     */
    private static BatchRouterSet forBatches(Map<String, SourceBatch> batches, Recycler<BytesRef> recycler) {
        for (Map.Entry<String, SourceBatch> entry : batches.entrySet()) {
            if (entry.getValue() instanceof EscfBatch == false) {
                throw new IllegalArgumentException(
                    "pre-built batch for index ["
                        + entry.getKey()
                        + "] must be an EscfBatch but was ["
                        + entry.getValue().getClass().getName()
                        + "]"
                );
            }
        }
        Map<String, BatchModeRouter> routers = new HashMap<>(batches.size() * 2);
        Map<SourceBatch, BatchModeRouter> routersByBatch = new IdentityHashMap<>();
        for (Map.Entry<String, SourceBatch> entry : batches.entrySet()) {
            BatchModeRouter router = new BatchModeRouter(entry.getKey(), (EscfBatch) entry.getValue(), recycler);
            BatchModeRouter other = routersByBatch.put(entry.getValue(), router);
            if (other != null) {
                throw new IllegalArgumentException(
                    "the same pre-built batch was supplied for both ["
                        + other.indexAbstractionName
                        + "] and ["
                        + entry.getKey()
                        + "]; each index abstraction needs a batch of its own"
                );
            }
            routers.put(entry.getKey(), router);
        }
        if (routers.size() == 1) {
            return new BatchRouterSet(routers.values().iterator().next(), false, routersByBatch);
        }
        return new BatchRouterSet(routers, routersByBatch);
    }

    /**
     * Checks the rows that the items hold: each is in one of the batches supplied, no row is held by two items, and every
     * row of every batch is held by an item. A row is the document of one item, so each of these would be a mistake of the
     * producer, which would otherwise show up later as one item losing its timestamp to another, being rejected when it is
     * routed, or, for a row without an item, as the row being discarded without any item failing.
     *
     * <p>The last of these can only be checked here, before any item is dropped: once the bulk is being routed, the rows
     * that no item holds are indistinguishable from the rows of the items that were dropped, which are discarded on purpose.
     * The bitsets that record the rows held are needed for the check of duplicates anyway, so it costs a comparison of their
     * cardinality with the row count of each batch.
     *
     * <p>A row that is out of range is left to be rejected when it is routed. The batch it is in is not checked for rows without
     * an item, as the rows that the item was meant to hold are likely among them, which is reported when it is routed; the
     * other batches are.
     *
     * <p>The rows of a batch must also come in ascending order. Everything that reads the rows of a bulk's items before they
     * are routed, such as a failure-store redirect of an item that fails to resolve its index, walks each batch forward once.
     *
     * @param requests the items of the bulk, each an {@link IndexRequest} with a source row
     * @throws IllegalArgumentException if an item holds a row of a batch that was not supplied, if two items hold the
     *                                  same row of a batch, if the rows of a batch do not come in ascending order, or if a row
     *                                  of a batch is held by no item
     */
    private static void validateItemRows(List<DocWriteRequest<?>> requests, BatchRouterSet set) {
        Map<BatchModeRouter, BitSet> rowsTaken = new HashMap<>();
        Map<BatchModeRouter, Integer> lastRows = new HashMap<>();
        Set<BatchModeRouter> routersWithRowOutOfRange = null;
        int itemsThatAlreadyFailed = 0;
        for (DocWriteRequest<?> request : requests) {
            if (request == null) {
                itemsThatAlreadyFailed++;
                continue;
            }
            final var indexSource = ((IndexRequest) request).indexSource();
            final var router = set.routersByBatch.get(indexSource.sourceBatch());
            if (router == null) {
                throw new IllegalArgumentException(
                    "item targeting index [" + request.index() + "] holds a row of a batch that was not supplied for the bulk"
                );
            }
            final int row = indexSource.rowIndex();
            if (row < router.source().docCount()) {
                BitSet taken = rowsTaken.computeIfAbsent(router, r -> new BitSet(r.source().docCount()));
                if (taken.get(row)) {
                    throw new IllegalArgumentException(
                        "two items hold row " + row + " of the pre-built batch for [" + router.indexAbstractionName + "]"
                    );
                }
                taken.set(row);
                final Integer lastRow = lastRows.put(router, row);
                if (lastRow != null && row < lastRow) {
                    throw new IllegalArgumentException(
                        "item holds row "
                            + row
                            + " after row "
                            + lastRow
                            + " of the pre-built batch for ["
                            + router.indexAbstractionName
                            + "]; rows must arrive in ascending order"
                    );
                }
            } else {
                if (routersWithRowOutOfRange == null) {
                    routersWithRowOutOfRange = Collections.newSetFromMap(new IdentityHashMap<>());
                }
                routersWithRowOutOfRange.add(router);
            }
        }
        checkEveryRowIsHeld(rowsTaken, routersWithRowOutOfRange, itemsThatAlreadyFailed, set);
    }

    /**
     * Checks that every row of every batch of {@code set} is held by an item, given the rows {@code rowsTaken} by the items.
     * A batch in {@code routersWithRowOutOfRange}, which an item holds an out of range row of, is left out: a row of that item
     * is not a row without an item, but a mistake that is reported when the item is routed.
     *
     * <p>An item that failed before the bulk got here, because the index it needed could not be created or rolled over, has
     * been taken out of the bulk, and the row it held is one without an item on purpose. Which row that was is no longer
     * known, nor which batch it was a row of, so {@code itemsThatAlreadyFailed} of the rows of all the batches together may be
     * without an item. That is weaker than the check of a bulk that lost no item: a row that the producer left without an item
     * goes unnoticed when an item of the bulk has failed and its own row is not counted, as that of a batch that is left out.
     *
     * @throws IllegalArgumentException if a row of a batch is held by no item, beyond one for each item that already failed
     */
    private static void checkEveryRowIsHeld(
        Map<BatchModeRouter, BitSet> rowsTaken,
        @Nullable Set<BatchModeRouter> routersWithRowOutOfRange,
        int itemsThatAlreadyFailed,
        BatchRouterSet set
    ) {
        int rowsWithoutAnItem = 0;
        for (BatchModeRouter router : set.routersByBatch.values()) {
            if (routersWithRowOutOfRange != null && routersWithRowOutOfRange.contains(router)) {
                continue;
            }
            BitSet taken = rowsTaken.get(router);
            int held = taken == null ? 0 : taken.cardinality();
            int rows = router.source().docCount();
            rowsWithoutAnItem += rows - held;
            if (itemsThatAlreadyFailed == 0 && held != rows) {
                throw new IllegalArgumentException(
                    "the pre-built batch for ["
                        + router.indexAbstractionName
                        + "] has "
                        + rows
                        + " rows but items hold only "
                        + held
                        + " of them; every row of a pre-built batch needs an item, and the first without one is row "
                        + (taken == null ? 0 : taken.nextClearBit(0))
                );
            }
        }
        if (rowsWithoutAnItem > itemsThatAlreadyFailed) {
            // which of the rows are those of the items that failed is not known, so no batch or row can be named
            throw new IllegalArgumentException(
                "the pre-built batches of the bulk have "
                    + rowsWithoutAnItem
                    + " rows that no item holds, but only "
                    + itemsThatAlreadyFailed
                    + " of its items failed before it was routed; every other row of a pre-built batch needs an item"
            );
        }
    }

    /**
     * Resolves {@code @timestamp} from the ESCF columns of each router that needs it and caches it on its items'
     * {@link IndexRequest}s. Must be called before {@link #route}.
     *
     * <p>With several routers the rows of their batches overlap, so the requests are first sorted out by the batch
     * their row is in, in one pass over the bulk and only when some router needs timestamps. This does not go through
     * the names the items target, which {@link #route} resolves, as dates in them for one.
     */
    void preResolveTimestamps(ProjectMetadata project, List<DocWriteRequest<?>> requests) {
        if (sole != null) {
            sole.preResolveTimestamps(project, requests);
            return;
        }
        Map<BatchModeRouter, List<DocWriteRequest<?>>> requestsByRouter = null;
        for (BatchModeRouter router : routers.values()) {
            if (router.resolvesTimestamps(project)) {
                if (requestsByRouter == null) {
                    requestsByRouter = new HashMap<>();
                }
                requestsByRouter.put(router, new ArrayList<>());
            }
        }
        if (requestsByRouter == null) {
            return;
        }
        for (DocWriteRequest<?> request : requests) {
            if (request instanceof IndexRequest indexRequest && indexRequest.indexSource().hasSourceRow()) {
                BatchModeRouter router = routersByBatch.get(indexRequest.indexSource().sourceBatch());
                List<DocWriteRequest<?>> routerRequests = router == null ? null : requestsByRouter.get(router);
                if (routerRequests != null) {
                    routerRequests.add(request);
                }
            }
        }
        for (Map.Entry<BatchModeRouter, List<DocWriteRequest<?>>> entry : requestsByRouter.entrySet()) {
            entry.getKey().preResolveTimestamps(project, entry.getValue());
        }
    }

    /**
     * Records one item for routing, with the router that holds the batch of the item's index abstraction.
     *
     * @throws IllegalArgumentException if no batch was supplied for the item's index abstraction, if the row of the
     *                                  item is in another batch than that one, or if another batch of the bulk also
     *                                  writes to the concrete index the item is routed to
     */
    void route(
        BulkItemRequest bulkItem,
        DocWriteRequest<?> request,
        IndexAbstraction abstraction,
        Index concreteIndex,
        IndexRouting routing,
        ProjectMetadata project,
        Map<ShardId, List<BulkItemRequest>> requestsByShard
    ) {
        BatchModeRouter router = xContent ? sole : findRouter(abstraction);
        if (router == null) {
            throw new IllegalArgumentException(
                "item targeting index ["
                    + request.index()
                    + "] carries a source-row reference but no pre-built batch was supplied for ["
                    + abstraction.getName()
                    + "]; a batch must be keyed by the name of the index, alias, or data stream its items resolve to"
            );
        }
        if (xContent == false && ((IndexRequest) request).indexSource().sourceBatch() != router.source()) {
            throw new IllegalArgumentException(
                "item targeting index ["
                    + request.index()
                    + "] holds a row of a batch other than the pre-built batch supplied for ["
                    + router.indexAbstractionName
                    + "]; the rows of an item must be in the batch registered under the name the item targets"
            );
        }
        if (routersByIndex != null) {
            BatchModeRouter owner = routersByIndex.get(concreteIndex);
            if (owner != null && owner != router) {
                throw new IllegalArgumentException(
                    "item targeting index ["
                        + request.index()
                        + "] writes to index ["
                        + concreteIndex.getName()
                        + "], which the pre-built batch for ["
                        + owner.indexAbstractionName
                        + "] of this bulk also writes to; a bulk must carry a single batch for each index it writes to"
                );
            }
        }
        router.route(bulkItem, request, concreteIndex, routing, project, requestsByShard);
        if (routersByIndex != null) {
            // Only once the router has accepted the item: one it rejects does not write to the index.
            routersByIndex.putIfAbsent(concreteIndex, router);
        }
    }

    /** Completes routing for every router and populates {@code requestsByShard}. Must be called once per bulk. */
    Map<ShardId, List<BulkItemRequest>> buildGrouping(
        Map<ShardId, List<BulkItemRequest>> requestsByShard,
        BiConsumer<BulkItemRequest, Exception> onItemFailure
    ) {
        if (sole != null) {
            sole.buildGrouping(requestsByShard, onItemFailure);
        } else {
            for (BatchModeRouter router : routers.values()) {
                router.buildGrouping(requestsByShard, onItemFailure);
            }
        }
        return requestsByShard;
    }

    /**
     * Returns the per-shard batches of every router. The caller owns every returned batch. May be called at most
     * once per bulk: the failure-store redirect pass must not call it, since redirected items are new requests
     * carrying inline source.
     *
     * @throws IllegalStateException if called more than once
     */
    Map<ShardId, SourceBatch> shardBatches() {
        if (sole != null) {
            return sole.shardBatches();
        }
        Map<ShardId, SourceBatch> result = new HashMap<>();
        boolean success = false;
        try {
            for (BatchModeRouter router : routers.values()) {
                for (final var entry : router.shardBatches().entrySet()) {
                    final var previous = result.put(entry.getKey(), entry.getValue());
                    assert previous == null : "routers of one bulk produced batches for the same shard [" + entry.getKey() + "]";
                }
            }
            success = true;
        } finally {
            if (success == false) {
                Releasables.close(result.values());
            }
        }
        return result;
    }

    /** Releases every router's source batch. Batches returned from {@link #shardBatches()} stay valid. */
    @Override
    public void close() {
        if (sole != null) {
            sole.close();
        } else {
            Releasables.close(routers.values());
        }
    }

    /**
     * Returns the router for the abstraction's name, or {@code null} if no batch was supplied for it. The sole router
     * still has its key compared, to catch an item that targets a different abstraction than the one batch the bulk
     * carries.
     */
    @Nullable
    private BatchModeRouter findRouter(IndexAbstraction abstraction) {
        String name = abstraction.getName();
        if (sole != null) {
            return name.equals(sole.indexAbstractionName) ? sole : null;
        }
        return routers.get(name);
    }
}
