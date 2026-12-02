/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.apache.lucene.util.Accountable;
import org.elasticsearch.common.cache.Cache;
import org.elasticsearch.common.cache.CacheBuilder;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.List;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

/**
 * Cache for the automata that wildcard-field queries build from their source parameters. The percolator builds
 * every candidate's query again for every request, so without it the same patterns are compiled over and over. Any other
 * workload that repeats wildcard, regexp or fuzzy clauses benefits too.
 * <p>
 * Only automata built under a circuit breaker use the cache. Builds without one (index-time contexts such as percolator
 * registration) skip the construction limits that apply under a breaker, so they neither use the cache nor fill it.
 * <p>
 * Keys are records holding every input that determines the value, and never depend on the field or the index. Values are
 * immutable ({@link org.apache.lucene.util.automaton.ByteRunAutomaton} or {@link Boolean}). Callers insert only after a
 * successful build, so exceptions such as a pattern too complex to determinize are never cached.
 * <p>
 * The cache is bounded by {@code max_bytes} and evicts the least recently used entries when an insert would exceed it. It is
 * a {@link Cache}, which promotes an entry in its LRU list under one lock on every hit. Optionally, entries that were not used
 * for {@code expire_after_access} are not served, and the cache frees them as it is used, so that automata of deleted or edited
 * queries do not linger. Values above {@code max_entry_bytes} are not cached, so that a few huge automata cannot push out many
 * small ones.
 * <p>
 * Cached bytes are not charged to a circuit breaker, because request-scoped charges must balance when the request ends
 * while these bytes outlive it. They are bounded by {@code max_bytes} and count as ordinary heap for the real-memory parent
 * breaker.
 */
public final class WildcardAutomatonCache {
    public static final Setting<ByteSizeValue> MAX_BYTES = Setting.memorySizeSetting(
        "wildcard.automaton_cache.max_bytes",
        ByteSizeValue.ZERO,
        Property.NodeScope
    );
    public static final Setting<ByteSizeValue> MAX_ENTRY_BYTES = Setting.byteSizeSetting(
        "wildcard.automaton_cache.max_entry_bytes",
        ByteSizeValue.ofMb(2),
        ByteSizeValue.ofBytes(1),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.NodeScope
    );

    public static final Setting<TimeValue> EXPIRE_AFTER_ACCESS = Setting.timeSetting(
        "wildcard.automaton_cache.expire_after_access",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        Property.NodeScope
    );

    /** A cache that stores nothing: callers always build. It is what a node gets while the cache is off. */
    public static final WildcardAutomatonCache NOOP = new WildcardAutomatonCache();

    private static final Logger logger = LogManager.getLogger(WildcardAutomatonCache.class);
    private static final TimeValue STATS_LOG_INTERVAL = TimeValue.timeValueSeconds(60);
    /** Rough cost of the entry in the {@link Cache}, its map node, the {@link Entry} and the key record, on top of the key's strings. */
    static final long ENTRY_OVERHEAD_BYTES = 256;

    /** Key for the "regexp matches everything" check in {@link WildcardFieldMapper.WildcardFieldType#regexpQuery}. */
    record RegexpMatchesAll(String pattern, int syntaxFlags, int matchFlags, int maxDeterminizedStates) {}

    /** Key for a fuzzy query's Levenshtein automaton: exactly the inputs of {@code FuzzyQuery#getAutomata}. */
    record Fuzzy(String term, int maxEdits, int prefixLength, boolean transpositions) {}

    private record Entry(Object value, long bytes) {}

    @Nullable // only for the no-op cache
    private final Cache<Object, Entry> entries;
    private final long maxBytes;
    private final long maxEntryBytes;
    private final LongAdder tooLarge = new LongAdder();

    private WildcardAutomatonCache() {
        this.maxBytes = 0;
        this.maxEntryBytes = 0;
        this.entries = null;
    }

    WildcardAutomatonCache(long maxBytes, long maxEntryBytes) {
        this(maxBytes, maxEntryBytes, TimeValue.MINUS_ONE);
    }

    /** @param expireAfterAccess entries not read or written for this long are dropped; not positive turns expiry off */
    WildcardAutomatonCache(long maxBytes, long maxEntryBytes, TimeValue expireAfterAccess) {
        this.maxBytes = maxBytes;
        this.maxEntryBytes = maxEntryBytes;
        CacheBuilder<Object, Entry> builder = CacheBuilder.<Object, Entry>builder()
            .setMaximumWeight(maxBytes)
            .weigher((key, entry) -> entry.bytes);
        if (expireAfterAccess.nanos() > 0) {
            builder.setExpireAfterAccess(expireAfterAccess);
        }
        this.entries = builder.build();
    }

    public static List<Setting<?>> settings() {
        return List.of(MAX_BYTES, MAX_ENTRY_BYTES, EXPIRE_AFTER_ACCESS);
    }

    /** Returns a cache configured by the node settings, or {@link #NOOP} if {@code max_bytes} is not positive (the default). */
    public static WildcardAutomatonCache create(Settings settings) {
        long max = MAX_BYTES.get(settings).getBytes();
        if (max <= 0) {
            return NOOP;
        }
        TimeValue expire = EXPIRE_AFTER_ACCESS.get(settings);
        WildcardAutomatonCache cache = new WildcardAutomatonCache(max, MAX_ENTRY_BYTES.get(settings).getBytes(), expire);
        logger.info(
            "wildcard automaton cache enabled: max_bytes [{}] max_entry_bytes [{}] expire_after_access [{}]",
            cache.maxBytes,
            cache.maxEntryBytes,
            expire
        );
        return cache;
    }

    /** Logs the cache's stats at DEBUG level periodically. */
    public void scheduleStatsLogging(ThreadPool threadPool) {
        if (entries == null) {
            return;
        }
        threadPool.scheduleWithFixedDelay(this::logStats, STATS_LOG_INTERVAL, threadPool.generic());
    }

    /**
     * Returns the value cached for {@code key}. If there is none, it takes the value from {@code builder} and caches it unless it
     * is too large. The value is not cached if {@code builder} throws.
     */
    @SuppressWarnings("unchecked")
    <V> V computeIfAbsent(Object key, Supplier<V> builder) {
        if (entries == null) {
            return builder.get();
        }
        Entry entry = entries.get(key);
        if (entry != null) {
            return (V) entry.value;
        }
        V value = builder.get();
        insert(key, value);
        return value;
    }

    private void insert(Object key, Object value) {
        long size = ENTRY_OVERHEAD_BYTES + 2L * key.toString().length() + (value instanceof Accountable a ? a.ramBytesUsed() : 0);
        if (size > maxEntryBytes || size > maxBytes) {
            tooLarge.increment();
            return;
        }
        entries.put(key, new Entry(value, size));
    }

    long bytes() {
        return entries == null ? 0 : entries.weight();
    }

    int size() {
        return entries == null ? 0 : entries.count();
    }

    long hits() {
        return entries == null ? 0 : entries.stats().getHits();
    }

    long tooLargeRejections() {
        return tooLarge.sum();
    }

    long evictions() {
        return entries == null ? 0 : entries.stats().getEvictions();
    }

    long maxEntryBytes() {
        return maxEntryBytes;
    }

    /** The idle time after which entries expire, or a value that is not positive if they never do. */
    long expireAfterAccessNanos() {
        return entries == null ? -1 : entries.getExpireAfterAccessNanos();
    }

    long maxBytes() {
        return maxBytes;
    }

    void logStats() {
        if (entries == null || logger.isDebugEnabled() == false) {
            return;
        }
        Cache.Stats stats = entries.stats();
        logger.debug(
            "wildcard automaton cache: entries [{}] bytes [{}/{}] hits [{}] misses [{}] not cached (too large) [{}] evicted [{}]",
            entries.count(),
            entries.weight(),
            maxBytes,
            stats.getHits(),
            stats.getMisses(),
            tooLarge.sum(),
            stats.getEvictions()
        );
    }
}
