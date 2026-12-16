/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.indices;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.IndexReader;
import org.apache.lucene.index.IndexReaderContext;
import org.apache.lucene.index.LeafReaderContext;
import org.apache.lucene.index.ReaderUtil;
import org.apache.lucene.search.Explanation;
import org.apache.lucene.search.FilterWeight;
import org.apache.lucene.search.LRUQueryCache;
import org.apache.lucene.search.Query;
import org.apache.lucene.search.QueryCache;
import org.apache.lucene.search.QueryCachingPolicy;
import org.apache.lucene.search.ScorerSupplier;
import org.apache.lucene.search.Weight;
import org.elasticsearch.common.lucene.ShardCoreKeyMap;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Predicates;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.cache.query.QueryCacheStats;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.lucene.search.cost.QueryCacheEntryCostEstimator;

import java.io.Closeable;
import java.io.IOException;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Predicate;
import java.util.function.Supplier;

public class IndicesQueryCache implements QueryCache, Closeable {

    private static final Logger logger = LogManager.getLogger(IndicesQueryCache.class);

    public static final Setting<ByteSizeValue> INDICES_CACHE_QUERY_SIZE_SETTING = Setting.memorySizeSetting(
        "indices.queries.cache.size",
        "10%",
        Property.NodeScope
    );
    // mostly a way to prevent queries from being the main source of memory usage
    // of the cache
    public static final Setting<Integer> INDICES_CACHE_QUERY_COUNT_SETTING = Setting.intSetting(
        "indices.queries.cache.count",
        10_000,
        1,
        Property.NodeScope
    );
    // enables caching on all segments instead of only the larger ones, for testing only
    public static final Setting<Boolean> INDICES_QUERIES_CACHE_ALL_SEGMENTS_SETTING = Setting.boolSetting(
        "indices.queries.cache.all_segments",
        false,
        Property.NodeScope
    );

    /**
     * Lucene splits the entry count and memory budget evenly across partitions and keeps all entries of a query in one partition, so
     * with more partitions a query can only use a fraction of the cache. Its worst-case size check also runs against that fraction, so a
     * filter on a large shard can be rejected even when the whole cache has room for it. One partition gives every query the whole cache.
     */
    private static final int NUMBER_OF_PARTITIONS = 1;
    // Lucene's defaults, as in LRUQueryCache(int, long)
    private static final float SKIP_CACHE_FACTOR = 10f;
    private static final int MIN_CACHED_SEGMENT_SIZE = 10_000;

    private final ElasticsearchLRUQueryCache cache;
    private final ShardCoreKeyMap shardKeyMap = new ShardCoreKeyMap();
    private final Map<ShardId, Stats> shardStats = new ConcurrentHashMap<>();
    private final AtomicLong sharedRamBytesUsed = new AtomicLong();

    /**
     * Calculates a map of {@link ShardId} to {@link Long} which contains the calculated share of the {@link IndicesQueryCache} shared ram
     * size for a given shard (that is, the sum of all the longs is the size of the indices query cache). Since many shards will not
     * participate in the cache, shards whose calculated share is zero will not be contained in the map at all. As a consequence, the
     * correct pattern for using the returned map will be via {@link Map#getOrDefault(Object, Object)} with a {@code defaultValue} of
     * {@code 0L}.
     *
     * @return an unmodifiable map from {@link ShardId} to the calculated share of the query cache's shared RAM size for each shard,
     * omitting shards with a zero share
     */
    public static Map<ShardId, Long> getSharedRamSizeForAllShards(IndicesService indicesService) {
        Map<ShardId, Long> shardIdToSharedRam = new HashMap<>();
        IndicesQueryCache.CacheTotals cacheTotals = IndicesQueryCache.getCacheTotalsForAllShards(indicesService);
        for (IndexService indexService : indicesService) {
            for (IndexShard indexShard : indexService) {
                final var queryCache = indicesService.getIndicesQueryCache();
                long sharedRam = (queryCache == null) ? 0L : queryCache.getSharedRamSizeForShard(indexShard.shardId(), cacheTotals);
                // as a size optimization, only store non-zero values in the map
                if (sharedRam > 0L) {
                    shardIdToSharedRam.put(indexShard.shardId(), sharedRam);
                }
            }
        }
        return Collections.unmodifiableMap(shardIdToSharedRam);
    }

    public long getCacheSizeForShard(ShardId shardId) {
        Stats stats = shardStats.get(shardId);
        return stats != null ? stats.cacheSize.get() : 0L;
    }

    public long getSharedRamBytesUsed() {
        return sharedRamBytesUsed.get();
    }

    // This is a hack for the fact that the close listener for the
    // ShardCoreKeyMap will be called before onDocIdSetEviction
    // See onDocIdSetEviction for more info
    private final Map<Object, StatsAndCount> stats2 = Collections.synchronizedMap(new IdentityHashMap<>());

    public IndicesQueryCache(Settings settings) {
        final ByteSizeValue size = INDICES_CACHE_QUERY_SIZE_SETTING.get(settings);
        final int count = INDICES_CACHE_QUERY_COUNT_SETTING.get(settings);
        logger.debug("using [node] query cache with size [{}] max filter count [{}]", size, count);
        final Predicate<LeafReaderContext> leavesToCache = INDICES_QUERIES_CACHE_ALL_SEGMENTS_SETTING.get(settings)
            ? Predicates.always()
            : IndicesQueryCache::isLargeSegment;
        cache = new ElasticsearchLRUQueryCache(count, size.getBytes(), leavesToCache);
    }

    /**
     * Whether to cache entries of this segment. Copied from Lucene's {@code LRUQueryCache.MinSegmentSizePredicate}, which isn't public.
     * TODO: remove once Lucene lets us choose the number of partitions without passing a predicate.
     */
    static boolean isLargeSegment(LeafReaderContext context) {
        final int maxDoc = context.reader().maxDoc();
        if (maxDoc < MIN_CACHED_SEGMENT_SIZE) {
            return false;
        }
        final IndexReaderContext topLevelContext = ReaderUtil.getTopLevelContext(context);
        final int averageTotalDocs = topLevelContext.reader().maxDoc() / topLevelContext.leaves().size();
        return maxDoc * 2 > averageTotalDocs;
    }

    // Visible for testing:
    LRUQueryCache getCache() {
        return cache;
    }

    /**
     * The number of cache populations running right now, across all threads. Visible for testing.
     */
    int inFlightPopulationCount() {
        return cache.inFlightPopulations.size();
    }

    private static QueryCacheStats toQueryCacheStatsSafe(@Nullable Stats stats) {
        return stats == null ? new QueryCacheStats() : stats.toQueryCacheStats();
    }

    /**
     * Computes the total cache size in bytes, and the total shard count in the cache for all shards.
     *
     * @param indicesService the IndicesService instance to retrieve cache information from
     * @return A CacheTotals object containing the computed total number of items in the cache and the number of shards seen in the cache
     */
    public static CacheTotals getCacheTotalsForAllShards(IndicesService indicesService) {
        IndicesQueryCache queryCache = indicesService.getIndicesQueryCache();
        boolean hasQueryCache = queryCache != null;
        long totalItemsInCache = 0L;
        int shardCount = 0;
        for (final IndexService indexService : indicesService) {
            for (final IndexShard indexShard : indexService) {
                final var shardId = indexShard.shardId();
                long cacheSize = hasQueryCache ? queryCache.getCacheSizeForShard(shardId) : 0L;
                shardCount++;
                assert cacheSize >= 0 : "Unexpected cache size of " + cacheSize + " for shard " + shardId;
                totalItemsInCache += cacheSize;
            }
        }
        return new CacheTotals(totalItemsInCache, shardCount);
    }

    /**
     * This method computes the shared RAM size in bytes for the given indexShard.
     *
     * @param shardId     The shard to compute the shared RAM size for.
     * @param cacheTotals Shard totals computed in {@link #getCacheTotalsForAllShards(IndicesService)}.
     * @return the shared RAM size in bytes allocated to the given shard, or 0 if unavailable
     */
    public long getSharedRamSizeForShard(ShardId shardId, CacheTotals cacheTotals) {
        long sharedRamBytesUsed = getSharedRamBytesUsed();
        if (sharedRamBytesUsed == 0L) {
            return 0L;
        }

        int shardCount = cacheTotals.shardCount();
        if (shardCount == 0) {
            // Sometimes it's not possible to do this when there are no shard entries at all, which can happen as the shared ram usage can
            // extend beyond the closing of all shards.
            return 0L;
        }
        /*
         * We have some shared ram usage that we try to distribute proportionally to the number of segment-requests in the cache for each
         * shard.
         */
        long totalItemsInCache = cacheTotals.totalItemsInCache();
        long itemsInCacheForShard = getCacheSizeForShard(shardId);
        final long additionalRamBytesUsed;
        if (totalItemsInCache == 0) {
            // all shards have zero cache footprint, so we apportion the size of the shared bytes equally across all shards
            additionalRamBytesUsed = Math.round((double) sharedRamBytesUsed / shardCount);
        } else {
            /*
             * Some shards have nonzero cache footprint, so we apportion the size of the shared bytes proportionally to the number of
             * segment-requests in the cache for this shard (the number and size of documents associated with those requests is irrelevant
             * for this calculation).
             * Note that this was a somewhat arbitrary decision. Calculating it by number of documents might have been better. Calculating
             * it by number of documents weighted by size would also be good, but possibly more expensive. But the decision to attribute
             * memory proportionally to the number of segment-requests was made a long time ago, and we're sticking with that here for the
             * sake of consistency and backwards compatibility.
             */
            additionalRamBytesUsed = Math.round((double) sharedRamBytesUsed * itemsInCacheForShard / totalItemsInCache);
        }
        assert additionalRamBytesUsed >= 0L : additionalRamBytesUsed;
        return additionalRamBytesUsed;
    }

    public record CacheTotals(long totalItemsInCache, int shardCount) {}

    /**
     * Identifies one cache entry being built: the segment cache key plus the query.
     */
    private static final class SegmentQueryKey {
        private final Object segmentKey;
        private final Query query;
        // Query#hashCode can be expensive and this key is hashed on both add and remove
        private final int hash;

        SegmentQueryKey(Object segmentKey, Query query) {
            this.segmentKey = segmentKey;
            this.query = query;
            this.hash = Objects.hash(segmentKey, query);
        }

        @Override
        public boolean equals(Object o) {
            return o instanceof SegmentQueryKey other
                && hash == other.hash
                && segmentKey.equals(other.segmentKey)
                && query.equals(other.query);
        }

        @Override
        public int hashCode() {
            return hash;
        }
    }

    /**
     * Get usage statistics for the given shard.
     */
    public QueryCacheStats getStats(ShardId shard, Supplier<Long> precomputedSharedRamBytesUsed) {
        final QueryCacheStats queryCacheStats = toQueryCacheStatsSafe(shardStats.get(shard));
        queryCacheStats.addRamBytesUsed(precomputedSharedRamBytesUsed.get());
        return queryCacheStats;
    }

    @Override
    public Weight doCache(Weight weight, QueryCachingPolicy policy) {
        // A query may hand its child's already cached weight back to the searcher, which then caches it again (ConstantScoreQuery
        // does this when scores are not needed). The accounting wrapper the searcher adds around such a weight is redundant: the
        // one inside the cached weight is kept, like the unwrapping below and in LRUQueryCache keeps a single cache layer.
        if (weight instanceof CachePopulationAccountingWeight accounting && accounting.wrapped() instanceof CachingWeightWrapper) {
            weight = accounting.wrapped();
        }
        while (weight instanceof CachingWeightWrapper) {
            weight = ((CachingWeightWrapper) weight).in;
        }
        final Weight in = cache.doCache(weight, policy);
        // We wrap the weight to track the readers it sees and map them with
        // the shards they belong to
        return new CachingWeightWrapper(in);
    }

    private class CachingWeightWrapper extends Weight {

        private final Weight in;

        protected CachingWeightWrapper(Weight in) {
            super(in.getQuery());
            this.in = in;
        }

        @Override
        public Explanation explain(LeafReaderContext context, int doc) throws IOException {
            shardKeyMap.add(context.reader());
            return in.explain(context, doc);
        }

        @Override
        public int count(LeafReaderContext context) throws IOException {
            shardKeyMap.add(context.reader());
            return in.count(context);
        }

        @Override
        public ScorerSupplier scorerSupplier(LeafReaderContext context) throws IOException {
            shardKeyMap.add(context.reader());
            return in.scorerSupplier(context);
        }

        @Override
        public boolean isCacheable(LeafReaderContext ctx) {
            return in.isCacheable(ctx);
        }
    }

    /**
     * Clear all entries that belong to the given index.
     */
    public void clearIndex(String index) {
        final Set<IndexReader.CacheKey> coreCacheKeys = shardKeyMap.getCoreKeysForIndex(index);
        for (IndexReader.CacheKey coreKey : coreCacheKeys) {
            cache.clearCoreCacheKey(coreKey);
        }
        // clearCoreCacheKey only marks the keys. cleanUp() removes their entries and the queries no longer used.
        cache.cleanUp();
    }

    /**
     * Removes the entries of closed segments. Lucene only marks them when a segment closes, so they keep their heap and count in the
     * stats until this runs. {@link IndicesService} calls it every {@code indices.cache.cleanup_interval}.
     */
    public void cleanUp() {
        cache.cleanUp();
    }

    @Override
    public void close() {
        assert shardKeyMap.size() == 0 : shardKeyMap.size();
        assert cache.inFlightPopulations.isEmpty() : cache.inFlightPopulations;
        // all shards are closed, so this removes every entry
        cache.cleanUp();
        assert shardStats.isEmpty() : shardStats.keySet();
        assert stats2.isEmpty() : stats2;
    }

    private static class Stats implements Cloneable {

        final ShardId shardId;
        // Updated by callbacks on many threads. The sizes use AtomicLong, since a LongAdder sum of a value that goes down can be negative.
        final AtomicLong ramBytesUsed = new AtomicLong();
        final AtomicLong cacheSize = new AtomicLong();
        final LongAdder hitCount = new LongAdder();
        final LongAdder missCount = new LongAdder();
        final LongAdder cacheCount = new LongAdder();

        Stats(ShardId shardId) {
            this.shardId = shardId;
        }

        QueryCacheStats toQueryCacheStats() {
            return new QueryCacheStats(ramBytesUsed.get(), hitCount.sum(), missCount.sum(), cacheCount.sum(), cacheSize.get());
        }

        @Override
        public String toString() {
            return "{shardId="
                + shardId
                + ", ramBytesUsed="
                + ramBytesUsed
                + ", hitCount="
                + hitCount
                + ", missCount="
                + missCount
                + ", cacheCount="
                + cacheCount
                + ", cacheSize="
                + cacheSize
                + "}";
        }
    }

    private static class StatsAndCount {
        // Only changed inside the compute calls on stats2, so that a count and its removal at zero are atomic
        int count;
        final Stats stats;

        StatsAndCount(Stats stats) {
            this.stats = stats;
            this.count = 0;
        }

        @Override
        public String toString() {
            return "{stats=" + stats + " ,count=" + count + "}";
        }
    }

    public void onClose(ShardId shardId) {
        // The shard's entries can still be in the cache until the next cleanUp(), so its stats may not be empty yet. Their evictions
        // update stats2 after this, which close() checks.
        shardStats.remove(shardId);
    }

    private class ElasticsearchLRUQueryCache extends LRUQueryCache {

        /**
         * The cache populations running right now, so that concurrent searches do not each build their own copy of the same entry. An
         * entry is added when {@link #tryPopulateCache} starts building a doc id set and removed when it returns, so the set never holds
         * more entries than there are threads populating the cache, and is empty on an idle node.
         */
        private final Set<SegmentQueryKey> inFlightPopulations = ConcurrentCollections.newConcurrentSet();

        ElasticsearchLRUQueryCache(int maxSize, long maxRamBytesUsed, Predicate<LeafReaderContext> leavesToCache) {
            // no cleanup parameters, since Elasticsearch decides when to call cleanUp() instead of a Lucene scheduler
            super(maxSize, maxRamBytesUsed, leavesToCache, SKIP_CACHE_FACTOR, NUMBER_OF_PARTITIONS, null);
        }

        private Stats getStats(Object coreKey) {
            final ShardId shardId = shardKeyMap.getShardId(coreKey);
            if (shardId == null) {
                return null;
            }
            return shardStats.get(shardId);
        }

        private Stats getOrCreateStats(Object coreKey) {
            final ShardId shardId = shardKeyMap.getShardId(coreKey);
            if (shardId == null) {
                return null;
            }
            return shardStats.computeIfAbsent(shardId, Stats::new);
        }

        // LRUQueryCache calls the cache and eviction callbacks under the write lock of one partition, and onHit and onMiss under its
        // read lock, so callbacks run at the same time and the state they update must be thread-safe.
        // TODO: LUCENE11 (https://github.com/elastic/elasticsearch/issues/163523):
        // these hooks now fire per (segment, query); shard QueryCacheStats and sharedRam
        // can over/undercount.
        @Override
        protected void onQueryCache(Query filter, long ramBytesUsed) {
            super.onQueryCache(filter, ramBytesUsed);
            sharedRamBytesUsed.addAndGet(ramBytesUsed);
        }

        @Override
        protected void onQueryEviction(Query filter, long ramBytesUsed) {
            super.onQueryEviction(filter, ramBytesUsed);
            sharedRamBytesUsed.addAndGet(-ramBytesUsed);
        }

        @Override
        protected void onDocIdSetCache(Object readerCoreKey, long ramBytesUsed) {
            super.onDocIdSetCache(readerCoreKey, ramBytesUsed);
            final Stats shardStats = getOrCreateStats(readerCoreKey);
            if (shardStats == null) {
                return;
            }
            shardStats.cacheSize.incrementAndGet();
            shardStats.cacheCount.increment();
            shardStats.ramBytesUsed.addAndGet(ramBytesUsed);

            stats2.compute(readerCoreKey, (key, statsAndCount) -> {
                if (statsAndCount == null) {
                    statsAndCount = new StatsAndCount(shardStats);
                }
                statsAndCount.count += 1;
                return statsAndCount;
            });
        }

        @Override
        protected void onDocIdSetEviction(Object readerCoreKey, int numEntries, long sumRamBytesUsed) {
            super.onDocIdSetEviction(readerCoreKey, numEntries, sumRamBytesUsed);
            // onDocIdSetEviction might sometimes be called with a number
            // of entries equal to zero if the cache for the given segment
            // was already empty when the close listener was called
            if (numEntries > 0) {
                // We can't use ShardCoreKeyMap here because its core closed
                // listener is called before the listener of the cache which
                // triggers this eviction. So instead we use stats2 that
                // we only evict when nothing is cached anymore on the segment
                // instead of relying on close listeners
                stats2.computeIfPresent(readerCoreKey, (key, statsAndCount) -> {
                    final Stats shardStats = statsAndCount.stats;
                    shardStats.cacheSize.addAndGet(-numEntries);
                    shardStats.ramBytesUsed.addAndGet(-sumRamBytesUsed);
                    statsAndCount.count -= numEntries;
                    return statsAndCount.count == 0 ? null : statsAndCount;
                });
            }
        }

        @Override
        protected void onHit(Object readerCoreKey, Query filter) {
            super.onHit(readerCoreKey, filter);
            final Stats shardStats = getStats(readerCoreKey);
            if (shardStats != null) {
                shardStats.hitCount.increment();
            }
        }

        @Override
        protected void onMiss(Object readerCoreKey, Query filter) {
            super.onMiss(readerCoreKey, filter);
            final Stats shardStats = getOrCreateStats(readerCoreKey);
            if (shardStats != null) {
                shardStats.missCount.increment();
            }
        }

        /**
         * Populates the cache unless another thread is already building the same entry, or the search's circuit breaker refuses the
         * heap the entry takes to build, in which case this returns {@code null} and the caller runs the query uncached for this
         * leaf, as {@link LRUQueryCache} does whenever population is skipped. An {@link OptionalCachingWeight} additionally decides
         * which of the threads running the same search populates the cache, but only once no other search is building the entry.
         */
        @Override
        protected CacheAndCount tryPopulateCache(
            IndexReader.CacheHelper cacheKey,
            Weight weight,
            ScorerSupplier scorerSupplier,
            LeafReaderContext context
        ) throws IOException {
            // Only let one thread build a cache entry for the same query at a time.
            // The loser does not wait for the winner: a blocked search thread holds a search pool slot, the winner may be
            // cancelled or fail.
            final SegmentQueryKey populationKey = new SegmentQueryKey(cacheKey.getKey(), weight.getQuery());
            if (inFlightPopulations.add(populationKey) == false) {
                return null;
            }
            try {
                // An OptionalCachingWeight is only asked once the entry is ours to build: a search that loses to another one
                // leaves its own gate untouched, so its other threads neither wait for it nor give up populating the leaf.
                if (weight instanceof OptionalCachingWeight cachingWeight) {
                    try (Releasable onComplete = cachingWeight.startCaching(context)) {
                        if (onComplete == null) {
                            return null;
                        }
                        return chargeAndPopulate(cacheKey, cachingWeight.wrapped(), weight, scorerSupplier, context);
                    }
                }
                return chargeAndPopulate(cacheKey, weight, weight, scorerSupplier, context);
            } finally {
                inFlightPopulations.remove(populationKey);
            }
        }

        /**
         * Builds the entry for {@code weight}, after reserving its heap on the search's circuit breaker if {@code accountingCandidate}
         * is a {@link CachePopulationAccountingWeight}. If the breaker refuses, returns {@code null} so the leaf runs uncached.
         */
        private CacheAndCount chargeAndPopulate(
            IndexReader.CacheHelper cacheKey,
            Weight accountingCandidate,
            Weight weight,
            ScorerSupplier scorerSupplier,
            LeafReaderContext context
        ) throws IOException {
            if (accountingCandidate instanceof CachePopulationAccountingWeight accounting) {
                final long bytes = new QueryCacheEntryCostEstimator(scorerSupplier.cost(), context.reader().maxDoc()).estimate();
                if (accounting.chargeCachePopulation(context, bytes) == false) {
                    logger.trace("skipping population of [{}] bytes for query [{}]: circuit breaker refused", bytes, weight.getQuery());
                    return null;
                }
            }
            return super.tryPopulateCache(cacheKey, weight, scorerSupplier, context);
        }
    }

    /**
     * A {@link Weight} that controls whether cache population should proceed for a given leaf.
     * This is useful when multiple threads query different ranges of the same segment concurrently;
     * ideally only one thread populates the cache while others fall back to uncached iteration
     * or wait for caching to complete and then use the cached result.
     * The cache only asks this weight once no other search is building the same entry; if one is, the
     * leaf runs uncached without calling {@link #startCaching}.
     */
    public abstract static class OptionalCachingWeight extends FilterWeight {
        protected OptionalCachingWeight(Weight weight) {
            super(weight);
        }

        /**
         * Attempts to claim the right to populate the cache for the given leaf.
         * Returns a {@link Releasable} that must be closed once caching is complete,
         * or {@code null} if another thread is already caching this segment.
         */
        protected abstract Releasable startCaching(LeafReaderContext leaf);

        /**
         * The weight this one wraps.
         */
        public final Weight wrapped() {
            return in;
        }
    }

    /**
     * A {@link Weight} through which the cache can reserve, on the circuit breaker of the search that is populating it, the heap
     * that building an entry allocates. Lucene's {@link QueryCache#doCache} carries no request context, so the searcher puts
     * one of these inside the weight it hands to {@link #doCache}; the cache finds it again as the weight it is asked to
     * populate from. Populating a dense entry allocates a {@code FixedBitSet} of {@code maxDoc / 8} bytes that is otherwise
     * invisible to any breaker, and a search holds it for the whole leaf even if the cache evicts it right away.
     */
    public abstract static class CachePopulationAccountingWeight extends FilterWeight {
        protected CachePopulationAccountingWeight(Weight in) {
            super(in);
        }

        /**
         * Reserves {@code bytes} for the cache entry about to be built for {@code leaf}.
         *
         * @return {@code true} if the bytes were reserved, {@code false} if the breaker refused them, in which case the cache
         *         does not build the entry and the leaf runs uncached
         */
        public abstract boolean chargeCachePopulation(LeafReaderContext leaf, long bytes);

        /**
         * The weight this one wraps.
         */
        public final Weight wrapped() {
            return in;
        }
    }
}
