/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.reshard;

import org.apache.lucene.codecs.StoredFieldsReader;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.FilterDirectoryReader;
import org.apache.lucene.index.FloatVectorValues;
import org.apache.lucene.index.LeafReader;
import org.apache.lucene.search.Query;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.DataAccessHint;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.Bits;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.action.support.replication.StaleRequestException;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingState;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.cluster.routing.RoutingFunction;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.common.lucene.index.SequentialStoredFieldsLeafReader;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.engine.Engine.Searcher;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardSplittingQuery;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.lucene.util.MatchAllBitSet;

import java.io.Closeable;
import java.io.IOException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.function.Supplier;

/**
 * Applies search-time directory reader filters during index resharding (split) so shards only expose owned documents.
 * Owns a node-scoped {@link ReshardUnownedBitsetCache} for bitset reuse across reader wraps.
 */
public final class ReshardSearchFilters implements Closeable {

    private static final Logger logger = LogManager.getLogger(ReshardSearchFilters.class);

    private final ReshardUnownedBitsetCache unownedBitsetCache;

    public ReshardSearchFilters(Settings settings) {
        this(new ReshardUnownedBitsetCache(settings));
    }

    // visible for testing
    ReshardSearchFilters(ReshardUnownedBitsetCache unownedBitsetCache) {
        this.unownedBitsetCache = unownedBitsetCache;
    }

    @Override
    public void close() {
        IOUtils.closeWhileHandlingException(unownedBitsetCache);
    }

    // visible for testing
    ReshardUnownedBitsetCache unownedBitsetCache() {
        return unownedBitsetCache;
    }

    public DirectoryReader maybeWrapDirectoryReaderForPitRelocation(
        DirectoryReader reader,
        ShardId shardId,
        IndexMetadata currentIndexMetadata,
        MapperService mapperService,
        IndexReshardingMetadata relocatedReshardingMetadata,
        SplitShardCountSummary relocatedSplitShardCountSummary
    ) throws IOException {
        if (relocatedReshardingMetadata == null) {
            // This is a common case.
            // There was no resharding in progress when this PIT was opened and no additional logic is necessary.
            return reader;
        }
        // Number of shards could change due to another resharding operation that was executed while this PIT was open.
        // Resharding metadata will very likely not exist or differ for the same reason.
        // But this PIT is only using the shards that existed when it was opened so we should route accordingly.
        // This number of shards is equal to the "after" number of shards in the resharding metadata
        // since the metadata is added in the same cluster state update as the number of shards is changed.
        int numberOfShardsUsedInPIT = relocatedReshardingMetadata.shardCountAfter();

        if (shouldFilter(shardId, relocatedSplitShardCountSummary, numberOfShardsUsedInPIT, relocatedReshardingMetadata) == false) {
            return reader;
        }

        if (IndexRouting.shouldUseShardCountModRouting(currentIndexMetadata.getCreationVersion()) == false) {
            assert false : "Resharding is not supported for indices that use legacy routing";
            throw new IllegalStateException("Resharding is not supported for indices that use legacy routing");
        }
        RoutingFunction routingFunction = RoutingFunction.moduloNumberOfShards(numberOfShardsUsedInPIT);
        IndexRouting customRouting = IndexRouting.reshardingCustom(currentIndexMetadata, routingFunction, relocatedReshardingMetadata);

        boolean routingRequired = currentIndexMetadata.isRoutingRequired();
        var shardSplittingQuery = new ShardSplittingQuery(
            currentIndexMetadata.getIndex(),
            shardId.id(),
            numberOfShardsUsedInPIT,
            customRouting,
            currentIndexMetadata.getCreationVersion(),
            currentIndexMetadata.isRoutingPartitionedIndex(),
            routingRequired,
            mapperService.hasNested()
        );

        return wrapReader(reader, shardSplittingQuery);
    }

    /**
     * Wraps the provided {@link DirectoryReader} to filter out documents that do not belong to a shard,
     * if the shard has been split but not yet cleaned up, and the coordinating node's summary indicates
     * that it is aware that a split shard is available for search.
     * For source shards, if the target is available but the coordinating node was not aware then this
     * reader will continue to supply the target's documents.
     * Target shards generally filter out documents belonging to the source, because it is assumed that
     * a request that includes the target must also include the source. But we do still want to turn off
     * filtering if the target has already moved to DONE state, because at that point it no longer contains
     * unowned documents and the filtering isn't free.
     * @param reader the reader to wrap
     * @param shardId the shard ID of the shard the reader belongs to
     * @param summary the view of the shard routing table provided by the coordinating node
     * @param indexMetadata the index metadata to check for resharding state
     * @param mapperService the mapper service to check for nested documents
     * @return a wrapped directory reader, or the original reader if no filtering is needed
     * @throws IOException if there is an error constructing the wrapped reader
     */
    public DirectoryReader maybeWrapDirectoryReader(
        DirectoryReader reader,
        ShardId shardId,
        SplitShardCountSummary summary,
        IndexMetadata indexMetadata,
        MapperService mapperService
    ) throws IOException {
        if (shouldFilter(shardId, summary, indexMetadata.getNumberOfShards(), indexMetadata.getReshardingMetadata()) == false) {
            return reader;
        }

        // this query returns the documents that are not owned by the given shard ID
        final var query = new ShardSplittingQuery(indexMetadata, shardId.id(), mapperService.hasNested());

        // and this filter returns the documents that do not match the query, i.e. the documents that are owned by the shard
        return wrapReader(reader, query);
    }

    private DirectoryReader wrapReader(DirectoryReader reader, ShardSplittingQuery query) throws IOException {
        return new QueryFilterDirectoryReader(reader, query, unownedBitsetCache);
    }

    /**
     * Schedules warming of the current reader's unowned-document bitsets if this shard may contain unowned documents. The searcher
     * supplier is invoked on {@code warmerExecutor} only when warming is required, and the supplied searcher is closed after warming.
     */
    public void warmReaderCacheAfterResharding(
        ShardId shardId,
        IndexMetadata indexMetadata,
        MapperService mapperService,
        Executor warmerExecutor,
        Supplier<Searcher> searcherSupplier
    ) {
        var reshardingMetadata = indexMetadata.getReshardingMetadata();
        if (reshardingMetadata != null && reshardingMetadata.isSplit()) {
            var split = reshardingMetadata.getSplit();
            var shard = shardId.id();
            // Target shards start with unowned files, until they get to the DONE state
            var unownedFilesOnTarget = split.isTargetShard(shard)
                && split.targetStateAtLeast(shard, IndexReshardingState.Split.TargetShardState.DONE) == false;
            // We're trying to balance the cost of cache misses with the overhead of prewarming on each refresh, since the
            // ShardSplittingQuery is expensive.
            // The source shard should not receive any query involving unowned documents until the target has reached the SPLIT state, so
            // we avoid prewarming the source whilst the target is in CLONE, which can last 10s of minutes. This of course presumes
            // perfect global knowledge of the cluster state, so it trades off more optimal prewarming in the happy path with additional
            // cache misses if a coordinator has more recent knowledge of the cluster state than this node. We hedge our bets slightly by
            // waiting for the target to be in HANDOFF instead, since HANDOFF --> SPLIT should happen fairly quickly.
            // Note that correctness isn't compromised in any case: even if we fail to prewarm, the cache read-through mechanism guarantees
            // that unowned docs will be filtered. Even if new documents get written that ultimately belong to the target, the cache is
            // keyed by segment.
            var unownedFilesOnSource = split.isSourceShard(shard)
                && split.sourceStateAtLeast(shard, IndexReshardingState.Split.SourceShardState.DONE) == false
                && split.targetStateAtLeast(split.targetShard(shard), IndexReshardingState.Split.TargetShardState.HANDOFF);
            if (unownedFilesOnTarget || unownedFilesOnSource) {
                warmerExecutor.execute(() -> {
                    try (Searcher searcher = searcherSupplier.get()) {
                        var query = new ShardSplittingQuery(indexMetadata, shardId.id(), mapperService.hasNested());
                        for (var leaf : searcher.getDirectoryReader().leaves()) {
                            unownedBitsetCache.getBitSet(query, leaf);
                        }
                    } catch (ExecutionException e) {
                        logger.debug(() -> Strings.format("failed to warm resharding unowned-document bitsets for shard [%s]", shardId), e);
                    } catch (AlreadyClosedException e) {
                        logger.debug(
                            () -> Strings.format(
                                "engine closed before warming resharding unowned-document bitsets for shard [%s]",
                                shardId
                            ),
                            e
                        );
                    }
                });
            }
        }
    }

    // visible for testing
    static boolean shouldFilter(
        ShardId shardId,
        SplitShardCountSummary summary,
        int numberOfShards,
        IndexReshardingMetadata reshardingMetadata
    ) {
        if (summary.equals(SplitShardCountSummary.UNSET)) {
            /// See ES-13108 to track injecting the summary at each call site that must provide it.
            /// In the meantime we default to not filtering if the summary is not provided. This
            /// isn't always correct, hence the ticket. The end state should be to remove this check.
            return false;
        }

        if (summary.equals(SplitShardCountSummary.IRRELEVANT)) {
            // We were explicitly told that this operation won't be impacted by split, so we trust that decision and don't apply filters.
            return false;
        }

        var decision = summary.check(numberOfShards, reshardingMetadata);
        return switch (decision) {
            /// If the provided summary is older, then the request was only sent to the source shard
            /// and therefore should not be filtered.
            /// However, the request can be so stale that we would not have enough data to serve it after cleaning up
            /// unowned data. In that case we have to fail the request.
            case OLDER -> {
                assert reshardingMetadata != null;
                assert reshardingMetadata.isSplit();

                IndexReshardingState.Split split = reshardingMetadata.getSplit();

                // Having a non-current summary means not routing to the target shard so this is unexpected.
                assert split.isTargetShard(shardId.id()) == false : "Received a search request with stale summary on the search shard";

                if (split.sourceStateAtLeast(shardId.id(), IndexReshardingState.Split.SourceShardState.READY_FOR_CLEANUP)) {
                    /// The grace period to drain queued search requests has passed but we still received this stale search request.
                    /// We have to reject it since we are about to delete unowned data which
                    /// would make such requests impossible to fulfill (we simply won't have the data).
                    throw new StaleRequestException(shardId, summary);
                }

                /// Otherwise we are in the middle of a split and received a request that was not routed to the target shard.
                /// We should return the entirety of the source shard data.
                yield false;
            }
            case CURRENT -> {
                /// But if the summary is current, that only means that we *may* have to filter.
                /// * When no resharding is in progress, the summary should usually match, but we have no need to filter.
                /// * We do not need to filter shards that have moved to DONE, since they have already removed unowned documents.
                if (reshardingMetadata == null) {
                    // This is a common case - the summary is current and there is no ongoing split, nothing to do.
                    yield false;
                }

                assert reshardingMetadata.isSplit();
                IndexReshardingState.Split split = reshardingMetadata.getSplit();

                if (split.isTargetShard(shardId.id())) {
                    /// We ensure that the search shards have seen the commit with the unowned data deleted before the target shard
                    /// moves to DONE. So at this point we know that there is no unowned data and we can skip filters as an optimization.
                    yield split.targetStateAtLeast(shardId.id(), IndexReshardingState.Split.TargetShardState.DONE) == false;
                } else {
                    /// Similarly the search shards have seen the commit with the unowned data deleted before the source shard moves
                    /// to DONE, so we can skip filtering if the shard is DONE as an optimization.
                    yield split.sourceStateAtLeast(shardId.id(), IndexReshardingState.Split.SourceShardState.DONE) == false;
                }
            }
            case INVALID -> throw new StaleRequestException(shardId, summary);
        };
    }

    /**
     * A {@link FilterDirectoryReader} that filters out documents that match a provided query
     */
    static class QueryFilterDirectoryReader extends FilterDirectoryReader {
        private final Query query;
        private final ReshardUnownedBitsetCache unownedBitsetCache;

        QueryFilterDirectoryReader(DirectoryReader in, Query query, ReshardUnownedBitsetCache unownedBitsetCache) throws IOException {
            super(in, new SubReaderWrapper() {
                @Override
                public LeafReader wrap(LeafReader reader) {
                    return new QueryFilterLeafReader(reader, query, unownedBitsetCache);
                }
            });
            this.query = query;
            this.unownedBitsetCache = unownedBitsetCache;
        }

        @Override
        protected DirectoryReader doWrapDirectoryReader(DirectoryReader in) throws IOException {
            return new QueryFilterDirectoryReader(in, query, unownedBitsetCache);
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            return in.getReaderCacheHelper();
        }
    }

    private static class QueryFilterLeafReader extends SequentialStoredFieldsLeafReader {
        private final Query query;
        private final ReshardUnownedBitsetCache unownedBitsetCache;

        private int numDocs = -1;
        private BitSet filteredDocs;

        protected QueryFilterLeafReader(LeafReader in, Query query, ReshardUnownedBitsetCache unownedBitsetCache) {
            super(in);
            this.query = query;
            this.unownedBitsetCache = unownedBitsetCache;
        }

        /**
         * Returns all documents that are not deleted and are owned by the current shard.
         * We need to recalculate this every time because `in.getLiveDocs()` can change when deletes are performed.
         */
        @Override
        public Bits getLiveDocs() {
            ensureFilteredDocumentsPresent();
            Bits actualLiveDocs = in.getLiveDocs();

            if (filteredDocs == null) {
                return actualLiveDocs;
            }

            if (filteredDocs instanceof MatchAllBitSet) {
                return new Bits.MatchNoBits(in.maxDoc());
            }

            var liveDocsBitsWithAllLiveCheck = actualLiveDocs == null ? new MatchAllBitSet(in.maxDoc()) : actualLiveDocs;
            return new FilterBits(liveDocsBitsWithAllLiveCheck, filteredDocs);
        }

        @Override
        public int numDocs() {
            ensureFilteredDocumentsPresent();
            return numDocs;
        }

        @Override
        public boolean hasDeletions() {
            // It is possible that there are unowned docs which we are going to present as deletes.
            return true;
        }

        @Override
        protected StoredFieldsReader doGetSequentialStoredFieldsReader(StoredFieldsReader reader) {
            return reader;
        }

        @Override
        public FloatVectorValues getFloatVectorValues(String field, DataAccessHint access) throws IOException {
            return in.getFloatVectorValues(field, access);
        }

        @Override
        public CacheHelper getCoreCacheHelper() {
            return in.getCoreCacheHelper();
        }

        @Override
        public CacheHelper getReaderCacheHelper() {
            // Not delegated since we change live docs.
            return null;
        }

        private void ensureFilteredDocumentsPresent() {
            if (numDocs == -1) {
                synchronized (this) {
                    if (numDocs == -1) {
                        try {
                            filteredDocs = unownedBitsetCache.getBitSet(query, in.getContext());
                            numDocs = calculateNumDocs(in, filteredDocs);
                        } catch (ExecutionException e) {
                            Throwable cause = e.getCause();
                            throw new ElasticsearchException("Failed to execute filtered documents query", cause != null ? cause : e);
                        }
                    }
                }
            }
        }

        private static int calculateNumDocs(LeafReader reader, BitSet unownedDocs) {
            if (unownedDocs == null) {
                return reader.numDocs();
            }

            final Bits liveDocs = reader.getLiveDocs();

            // No deleted documents are present, therefore number of documents is total minus unowned.
            if (liveDocs == null) {
                return reader.numDocs() - unownedDocs.cardinality();
            }

            if (unownedDocs instanceof MatchAllBitSet) {
                return 0;
            }

            int numDocs = 0;
            for (int i = 0; i < liveDocs.length(); i++) {
                if (liveDocs.get(i) && unownedDocs.get(i) == false) {
                    numDocs++;
                }
            }
            return numDocs;
        }
    }

    static class FilterBits implements Bits {
        private final Bits original;
        private final Bits filteredOut;

        FilterBits(Bits original, BitSet filteredOut) {
            this.original = original;
            this.filteredOut = filteredOut;
        }

        @Override
        public boolean get(int index) {
            return original.get(index) && (filteredOut.get(index) == false);
        }

        @Override
        public int length() {
            return original.length();
        }
    }
}
