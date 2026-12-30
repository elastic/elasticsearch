/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.util.SetOnce;
import org.elasticsearch.compute.querydsl.query.QueryWarnings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.index.search.stats.ShardSearchStats;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.search.internal.SearchContext;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders.DefaultShardContext;
import org.elasticsearch.xpack.esql.planner.EsPhysicalOperationProviders.ShardContext;

import java.util.Objects;
import java.util.Set;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.BooleanSupplier;
import java.util.function.LongSupplier;

/**
 * Search and shard context used as entries in {@link org.elasticsearch.compute.lucene.IndexedByShardId}. These are shared by both the data
 * and node-reduce drivers, such that each data driver will have its own (disjoint) set of contexts, but the node-reduce driver will have
 * access to all contexts created for the data drivers.
 * <p>
 * Closing this will only close the underlying search context, and doing so <i>directly</i> is generally only done during error handling. In
 * happy-path execution, this class will be closed when the reference count in the {@link ShardContext} returned by
 * {@link #shardContext(QueryWarnings, Set, boolean)} reaches 0.
 */
class ComputeSearchContext implements Releasable {
    private final int index;
    @Nullable
    private final SearchContext searchContext;
    private final SetOnce<ShardContext> shardContext = new SetOnce<>();
    /** The rows the sources emitted from the shard, shared by the contexts of the shard in a request. */
    @Nullable
    private final LongAdder rowsEmitted;

    ComputeSearchContext(int index, SearchContext searchContext, LongAdder rowsEmitted) {
        this.index = index;
        this.searchContext = Objects.requireNonNull(searchContext);
        this.rowsEmitted = Objects.requireNonNull(rowsEmitted);
    }

    private ComputeSearchContext(int index) {
        this.index = index;
        this.searchContext = null;
        this.rowsEmitted = null;
    }

    /** Tombstone with no {@link SearchContext}, so the closed search context can be GC'd. */
    ComputeSearchContext tombstone() {
        return new ComputeSearchContext(index);
    }

    private void ensureNotTombstone() {
        if (searchContext == null) {
            assert false : "ComputeSearchContext for index [" + index + "] was already closed";
            throw new AlreadyClosedException("ComputeSearchContext for index [" + index + "] was already closed");
        }
    }

    public int index() {
        return index;
    }

    /**
     * @param unmappedFieldNames the fields the plan reads that some shards may not map, which this shard resolves to what it holds
     * @param flattenedKeys whether a name under a {@code flattened} field is a field, the key of that name
     */
    ShardContext shardContext(QueryWarnings queryWarnings, Set<String> unmappedFieldNames, boolean flattenedKeys) {
        if (shardContext.get() == null) {
            shardContext.set(createShardContext(queryWarnings, unmappedFieldNames, flattenedKeys));
        }
        return shardContext.get();
    }

    public SearchContext searchContext() {
        ensureNotTombstone();
        return searchContext;
    }

    /**
     * Whether a slice of the shard is not read yet by this compute.
     */
    BooleanSupplier hasUnfinishedSlices() {
        ShardContext context = shardContext.get();
        return context == null ? () -> false : context.hasUnfinishedSlices();
    }

    /**
     * The windows of the shard with a slice not read yet by this compute.
     */
    LongSupplier windowsWithUnfinishedSlices() {
        ShardContext context = shardContext.get();
        return context == null ? () -> ShardSearchStats.ALL_WINDOWS : context.windowsWithUnfinishedSlices();
    }

    /**
     * The shard this context searches, or {@code null} if this context was already closed.
     */
    @Nullable
    IndexShard indexShard() {
        return searchContext == null ? null : searchContext.indexShard();
    }

    private ShardContext createShardContext(QueryWarnings queryWarnings, Set<String> unmappedFieldNames, boolean flattenedKeys) {
        ensureNotTombstone();
        EsqlSearchExecutionContext searchExecutionContext = new EsqlSearchExecutionContext(
            searchContext.getSearchExecutionContext(),
            queryWarnings,
            unmappedFieldNames,
            flattenedKeys
        );
        searchContext.addReleasable(searchExecutionContext::releaseQueryConstructionMemory);
        return new DefaultShardContext(index, this, searchExecutionContext, searchContext.request().getAliasFilter(), rowsEmitted);
    }

    @Override
    public void close() {
        Releasables.close(searchContext);
    }
}
