/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.apache.lucene.util.Accountable;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.threadpool.ThreadPool;

import java.util.List;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Node-wide cache for the automata that wildcard-field queries build from their source parameters. The percolator builds
 * every candidate's query again for every request, so without it the same patterns are compiled over and over. Any other
 * workload that repeats wildcard, regexp or fuzzy clauses benefits too.
 * <p>
 * Keys are records holding every input that determines the value, and never depend on the field or the index. Values are
 * immutable ({@link org.apache.lucene.util.automaton.ByteRunAutomaton} or {@link Boolean}). Callers insert only after a
 * successful build, so exceptions such as a pattern too complex to determinize are never cached.
 * <p>
 * Lookups are lock-free. Entries are never evicted: once {@code max_bytes} is reached, further values are not cached and
 * are rebuilt on each use. Values above {@code max_entry_bytes} are not cached either, so that a few huge automata cannot
 * use up the budget.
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
        Property.NodeScope
    );

    private static final Logger logger = LogManager.getLogger(WildcardAutomatonCache.class);
    private static final TimeValue STATS_LOG_INTERVAL = TimeValue.timeValueSeconds(60);
    /** Rough cost of a map node and a key record, on top of the key's strings. */
    private static final long ENTRY_OVERHEAD_BYTES = 128;

    private static volatile WildcardAutomatonCache nodeCache;

    /** Key for the "regexp matches everything" check in {@link WildcardFieldMapper.WildcardFieldType#regexpQuery}. */
    record RegexpMatchesAll(String pattern, int syntaxFlags, int matchFlags, int maxDeterminizedStates) {}

    /** Key for a fuzzy query's Levenshtein automaton: exactly the inputs of {@code FuzzyQuery#getAutomata}. */
    record Fuzzy(String term, int maxEdits, int prefixLength, boolean transpositions) {}

    private final ConcurrentHashMap<Object, Object> map = new ConcurrentHashMap<>();
    private final long maxBytes;
    private final long maxEntryBytes;
    private final AtomicLong bytes = new AtomicLong();
    private final LongAdder hits = new LongAdder();
    private final LongAdder misses = new LongAdder();
    private final LongAdder tooLarge = new LongAdder();
    private final LongAdder full = new LongAdder();

    WildcardAutomatonCache(long maxBytes, long maxEntryBytes) {
        this.maxBytes = maxBytes;
        this.maxEntryBytes = maxEntryBytes;
    }

    public static List<Setting<?>> settings() {
        return List.of(MAX_BYTES, MAX_ENTRY_BYTES);
    }

    /** Enables the node-wide cache if {@code max_bytes} is positive, and logs its stats periodically. */
    public static void install(Settings settings, ThreadPool threadPool) {
        long max = MAX_BYTES.get(settings).getBytes();
        if (max <= 0) {
            return;
        }
        WildcardAutomatonCache cache = new WildcardAutomatonCache(max, MAX_ENTRY_BYTES.get(settings).getBytes());
        nodeCache = cache;
        logger.info("wildcard automaton cache enabled: max_bytes [{}] max_entry_bytes [{}]", cache.maxBytes, cache.maxEntryBytes);
        threadPool.scheduleWithFixedDelay(cache::logStats, STATS_LOG_INTERVAL, threadPool.generic());
    }

    static void setNodeCache(WildcardAutomatonCache cache) {
        nodeCache = cache;
    }

    /** Returns the node-wide cached value for {@code key}, or null on a miss or when the cache is off. */
    static <V> V get(Object key) {
        WildcardAutomatonCache cache = nodeCache;
        return cache == null ? null : cache.lookup(key);
    }

    /** Offers a successfully built {@code value} to the node-wide cache; returns {@code value}. */
    static <V> V put(Object key, V value) {
        WildcardAutomatonCache cache = nodeCache;
        if (cache != null && value != null) {
            cache.insert(key, value);
        }
        return value;
    }

    @SuppressWarnings("unchecked")
    <V> V lookup(Object key) {
        Object value = map.get(key);
        if (value == null) {
            misses.increment();
            return null;
        }
        hits.increment();
        return (V) value;
    }

    void insert(Object key, Object value) {
        long size = ENTRY_OVERHEAD_BYTES + 2L * key.toString().length() + (value instanceof Accountable a ? a.ramBytesUsed() : 0);
        if (size > maxEntryBytes) {
            tooLarge.increment();
            return;
        }
        if (bytes.addAndGet(size) > maxBytes) {
            bytes.addAndGet(-size);
            full.increment();
            return;
        }
        if (map.putIfAbsent(key, value) != null) {
            bytes.addAndGet(-size);
        }
    }

    long bytes() {
        return bytes.get();
    }

    int size() {
        return map.size();
    }

    long fullRejections() {
        return full.sum();
    }

    long maxBytes() {
        return maxBytes;
    }

    void logStats() {
        logger.info(
            "wildcard automaton cache: entries [{}] bytes [{}/{}] hits [{}] misses [{}] "
                + "not cached (too large) [{}] not cached (cache full) [{}]",
            map.size(),
            bytes.get(),
            maxBytes,
            hits.sum(),
            misses.sum(),
            tooLarge.sum(),
            full.sum()
        );
    }
}
