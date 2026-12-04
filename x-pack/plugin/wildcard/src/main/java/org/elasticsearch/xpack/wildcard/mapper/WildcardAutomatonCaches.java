/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexModule;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.shard.IndexEventListener;
import org.elasticsearch.indices.cluster.IndexRemovalReason;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.Scheduler;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.wildcard.mapper.WildcardAutomatonCache.Limits;

import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.function.UnaryOperator;

/**
 * The {@link WildcardAutomatonCache}s of a node, one per index, so that indices never share entries or evict each other's. The cache
 * of an index belongs to the index's {@link IndexService}: it is created and dropped with the service, so temporary index services
 * never get one and a query that still runs on a removed index gets none. Its limits come from the index settings, capped by
 * {@code wildcard.automaton_cache.max_bytes_limit}, which allows no cache until an operator sets it.
 */
public final class WildcardAutomatonCaches {
    private static final Logger logger = LogManager.getLogger(WildcardAutomatonCaches.class);
    private static final TimeValue STATS_LOG_INTERVAL = TimeValue.timeValueSeconds(60);

    private final long maxBytesLimit;
    private final ConcurrentMap<Index, WildcardAutomatonCache> caches = new ConcurrentHashMap<>();

    WildcardAutomatonCaches(long maxBytesLimit) {
        this.maxBytesLimit = maxBytesLimit;
    }

    public static WildcardAutomatonCaches create(Settings nodeSettings) {
        long limit = WildcardAutomatonCache.NODE_MAX_BYTES_LIMIT.get(nodeSettings).getBytes();
        long max = WildcardAutomatonCache.NODE_MAX_BYTES.get(nodeSettings).getBytes();
        if (limit > 0) {
            logger.info(
                "wildcard automaton cache allowed, one per index: max_bytes_limit [{}], defaults max_bytes [{}] max_entry_bytes [{}] "
                    + "expire_after_access [{}]",
                limit,
                max,
                WildcardAutomatonCache.NODE_MAX_ENTRY_BYTES.get(nodeSettings),
                WildcardAutomatonCache.NODE_EXPIRE_AFTER_ACCESS.get(nodeSettings)
            );
        } else if (max > 0) {
            logger.warn(
                "[{}] is set but [{}] is not, so the wildcard automaton cache stays off",
                WildcardAutomatonCache.NODE_MAX_BYTES.getKey(),
                WildcardAutomatonCache.NODE_MAX_BYTES_LIMIT.getKey()
            );
        }
        return new WildcardAutomatonCaches(limit);
    }

    /** Gives the index service that the module builds a cache, which the index settings configure while the service lives. */
    public void register(IndexModule indexModule) {
        IndexCache indexCache = newIndexCache(indexModule.getIndex(), indexModule.getSettings());
        indexModule.addIndexEventListener(indexCache);
        indexModule.addSettingsUpdateConsumer(WildcardAutomatonCache.MAX_BYTES, indexCache::setMaxBytes);
        indexModule.addSettingsUpdateConsumer(WildcardAutomatonCache.MAX_ENTRY_BYTES, indexCache::setMaxEntryBytes);
        indexModule.addSettingsUpdateConsumer(WildcardAutomatonCache.EXPIRE_AFTER_ACCESS, indexCache::setExpireAfterAccess);
    }

    IndexCache newIndexCache(Index index, Settings indexSettings) {
        return new IndexCache(index, Limits.of(indexSettings, maxBytesLimit));
    }

    /**
     * Returns the cache of the index, or {@link WildcardAutomatonCache#NOOP} if the node holds no service of the index, or for queries
     * that are built without an index.
     */
    public WildcardAutomatonCache forIndex(@Nullable IndexSettings indexSettings) {
        if (indexSettings == null) {
            return WildcardAutomatonCache.NOOP;
        }
        return caches.getOrDefault(indexSettings.getIndex(), WildcardAutomatonCache.NOOP);
    }

    /** Logs the stats of the cache of every index that has one on, at DEBUG level periodically. */
    public Scheduler.Cancellable scheduleStatsLogging(ThreadPool threadPool) {
        return threadPool.scheduleWithFixedDelay(
            () -> caches.forEach((index, cache) -> cache.logStats(index)),
            STATS_LOG_INTERVAL,
            threadPool.generic()
        );
    }

    public int size() {
        return caches.size();
    }

    /** The cache of one index service, configured by the index settings while the service lives. */
    final class IndexCache implements IndexEventListener {
        private final Index index;
        private Limits limits;
        @Nullable // until the service is created, and always for temporary services
        private WildcardAutomatonCache cache;

        private IndexCache(Index index, Limits limits) {
            this.index = index;
            this.limits = limits;
        }

        @Override
        public synchronized void afterIndexCreated(IndexService indexService) {
            cache = new WildcardAutomatonCache(limits);
            caches.put(index, cache);
        }

        /** Drops the cache of this service only: the node may already have created a new service for the index, whose cache stays. */
        @Override
        public synchronized void afterIndexRemoved(Index removed, IndexSettings indexSettings, IndexRemovalReason reason) {
            if (cache != null) {
                caches.remove(index, cache);
            }
        }

        void setMaxBytes(ByteSizeValue maxBytes) {
            update(l -> new Limits(Math.min(maxBytes.getBytes(), maxBytesLimit), l.maxEntryBytes(), l.expireAfterAccess()));
        }

        void setMaxEntryBytes(ByteSizeValue maxEntryBytes) {
            update(l -> new Limits(l.maxBytes(), maxEntryBytes.getBytes(), l.expireAfterAccess()));
        }

        void setExpireAfterAccess(TimeValue expireAfterAccess) {
            update(l -> new Limits(l.maxBytes(), l.maxEntryBytes(), expireAfterAccess));
        }

        private synchronized void update(UnaryOperator<Limits> change) {
            limits = change.apply(limits);
            if (cache != null) {
                cache.configure(limits);
            }
        }
    }
}
