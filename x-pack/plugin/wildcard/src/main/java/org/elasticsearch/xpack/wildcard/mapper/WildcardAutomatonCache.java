/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.apache.lucene.util.Accountable;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.common.cache.Cache;
import org.elasticsearch.common.cache.CacheBuilder;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Setting.Property;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Supplier;

/**
 * The cache of one index for the automata that wildcard-field queries build from their source parameters; see
 * {@link WildcardAutomatonCaches}. The percolator builds every candidate's query again for every request, so without it the
 * same patterns are compiled over and over.
 * <p>
 * Keys are records holding every input of the build, and values are immutable. A value is cached only once it was built, so failed
 * builds are never cached. Entries are weighed in bytes, and the least recently used ones are evicted. Cached bytes are not charged
 * to a circuit breaker, because they outlive requests; queries are still charged for the automata they use.
 */
public final class WildcardAutomatonCache {
    /** The node default of {@link #MAX_BYTES}; {@code 0} turns the cache off for the indices that do not set their own. */
    public static final Setting<ByteSizeValue> NODE_MAX_BYTES = Setting.byteSizeSetting(
        "wildcard.automaton_cache.max_bytes",
        ByteSizeValue.ZERO,
        ByteSizeValue.ZERO,
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.NodeScope
    );
    /** The node default of {@link #MAX_ENTRY_BYTES}. */
    public static final Setting<ByteSizeValue> NODE_MAX_ENTRY_BYTES = Setting.byteSizeSetting(
        "wildcard.automaton_cache.max_entry_bytes",
        ByteSizeValue.ofMb(2),
        ByteSizeValue.ofBytes(1),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.NodeScope
    );
    /** The node default of {@link #EXPIRE_AFTER_ACCESS}. */
    public static final Setting<TimeValue> NODE_EXPIRE_AFTER_ACCESS = Setting.timeSetting(
        "wildcard.automaton_cache.expire_after_access",
        TimeValue.MINUS_ONE,
        TimeValue.MINUS_ONE,
        Property.NodeScope
    );
    /**
     * The most that the cache of one index may use, whatever its index setting says. It keeps the owner of an index from using up the heap
     * of a node by raising the index setting. The default of {@code 0} allows no cache, so an operator must set it to turn the cache on.
     */
    public static final Setting<ByteSizeValue> NODE_MAX_BYTES_LIMIT = Setting.byteSizeSetting(
        "wildcard.automaton_cache.max_bytes_limit",
        ByteSizeValue.ZERO,
        ByteSizeValue.ZERO,
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Property.NodeScope
    );

    /** The memory that the cache of this index can use on a node, at most {@link #NODE_MAX_BYTES_LIMIT}; {@code 0} turns it off. */
    public static final Setting<ByteSizeValue> MAX_BYTES = new Setting<>(
        "index.wildcard.automaton_cache.max_bytes",
        NODE_MAX_BYTES,
        s -> Setting.parseByteSize(
            s,
            ByteSizeValue.ZERO,
            ByteSizeValue.ofBytes(Long.MAX_VALUE),
            "index.wildcard.automaton_cache.max_bytes"
        ),
        v -> {},
        Property.IndexScope,
        Property.Dynamic
    );
    /** Automata larger than this are not cached. */
    public static final Setting<ByteSizeValue> MAX_ENTRY_BYTES = new Setting<>(
        "index.wildcard.automaton_cache.max_entry_bytes",
        NODE_MAX_ENTRY_BYTES,
        s -> Setting.parseByteSize(
            s,
            ByteSizeValue.ofBytes(1),
            ByteSizeValue.ofBytes(Long.MAX_VALUE),
            "index.wildcard.automaton_cache.max_entry_bytes"
        ),
        v -> {},
        Property.IndexScope,
        Property.Dynamic
    );
    /** Entries that were not used for this long are dropped; not positive turns the expiry off. */
    public static final Setting<TimeValue> EXPIRE_AFTER_ACCESS = Setting.timeSetting(
        "index.wildcard.automaton_cache.expire_after_access",
        NODE_EXPIRE_AFTER_ACCESS,
        Property.IndexScope,
        Property.Dynamic
    );

    /** A cache that stores nothing and cannot be configured: callers always build. It is what a query gets without an index. */
    public static final WildcardAutomatonCache NOOP = new WildcardAutomatonCache(Limits.OFF);

    private static final Logger logger = LogManager.getLogger(WildcardAutomatonCache.class);
    /** The entry of the {@link Cache} itself (a key, a value, two timestamps, two links and a state) and the future that holds it. */
    private static final long CACHE_ENTRY_BYTES = RamUsageEstimator.alignObjectSize(
        RamUsageEstimator.NUM_BYTES_OBJECT_HEADER + 5L * RamUsageEstimator.NUM_BYTES_OBJECT_REF + 2L * Long.BYTES
    ) + RamUsageEstimator.shallowSizeOfInstance(CompletableFuture.class);
    /** A node of the hash map of a {@link Cache} segment (a hash and three references), and its slot in the table. */
    private static final long HASH_MAP_NODE_BYTES = RamUsageEstimator.alignObjectSize(
        RamUsageEstimator.NUM_BYTES_OBJECT_HEADER + Integer.BYTES + 3L * RamUsageEstimator.NUM_BYTES_OBJECT_REF
    ) + RamUsageEstimator.NUM_BYTES_OBJECT_REF;
    /** The size of an entry without its key and value: our {@link Entry}, and the entry and map node of the {@link Cache}. */
    static final long ENTRY_OVERHEAD_BYTES = RamUsageEstimator.shallowSizeOfInstance(Entry.class) + CACHE_ENTRY_BYTES + HASH_MAP_NODE_BYTES;

    /** Key for the "regexp matches everything" check in {@link WildcardFieldMapper.WildcardFieldType#regexpQuery}. */
    record RegexpMatchesAll(String pattern, int syntaxFlags, int matchFlags, int maxDeterminizedStates) implements Accountable {
        private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(RegexpMatchesAll.class);

        @Override
        public long ramBytesUsed() {
            return SHALLOW_SIZE + RamUsageEstimator.sizeOf(pattern);
        }
    }

    /** Key for a fuzzy query's Levenshtein automaton: exactly the inputs of {@code FuzzyQuery#getAutomata}. */
    record Fuzzy(String term, int maxEdits, int prefixLength, boolean transpositions) implements Accountable {
        private static final long SHALLOW_SIZE = RamUsageEstimator.shallowSizeOfInstance(Fuzzy.class);

        @Override
        public long ramBytesUsed() {
            return SHALLOW_SIZE + RamUsageEstimator.sizeOf(term);
        }
    }

    private record Entry(Object value, long bytes) {}

    /**
     * What a cache is configured to do.
     *
     * @param maxBytes the budget; not positive turns the cache off
     * @param expireAfterAccess entries not read or written for this long are dropped; not positive turns expiry off
     */
    record Limits(long maxBytes, long maxEntryBytes, TimeValue expireAfterAccess) {
        static final Limits OFF = new Limits(0, 0, TimeValue.MINUS_ONE);

        static Limits of(Settings indexSettings, long ceiling) {
            return new Limits(
                Math.min(MAX_BYTES.get(indexSettings).getBytes(), ceiling),
                MAX_ENTRY_BYTES.get(indexSettings).getBytes(),
                EXPIRE_AFTER_ACCESS.get(indexSettings)
            );
        }
    }

    /** The {@link Cache} and the limits it was built with; a new one replaces it when the limits change. */
    private record State(Limits limits, @Nullable Cache<Object, Entry> entries) {
        static State of(Limits limits) {
            if (limits.maxBytes <= 0) {
                return new State(limits, null);
            }
            CacheBuilder<Object, Entry> builder = CacheBuilder.<Object, Entry>builder()
                .setMaximumWeight(limits.maxBytes)
                .weigher((key, entry) -> entry.bytes);
            if (limits.expireAfterAccess.nanos() > 0) {
                builder.setExpireAfterAccess(limits.expireAfterAccess);
            }
            return new State(limits, builder.build());
        }
    }

    private volatile State state;
    private final LongAdder tooLarge = new LongAdder();

    WildcardAutomatonCache(Limits limits) {
        this.state = State.of(limits);
    }

    /** The node settings and the index settings of the caches. */
    public static List<Setting<?>> settings() {
        return List.of(
            NODE_MAX_BYTES,
            NODE_MAX_ENTRY_BYTES,
            NODE_EXPIRE_AFTER_ACCESS,
            NODE_MAX_BYTES_LIMIT,
            MAX_BYTES,
            MAX_ENTRY_BYTES,
            EXPIRE_AFTER_ACCESS
        );
    }

    /**
     * Changes the limits while the cache is in use. The cache starts again empty, with new hit, miss and eviction counts; the
     * automata are built again as queries need them.
     */
    synchronized void configure(Limits limits) {
        if (state.limits.equals(limits) == false) {
            state = State.of(limits);
        }
    }

    /**
     * Returns the value cached for {@code key}. If there is none, it takes the value from {@code builder} and caches it unless it
     * is too large. The value is not cached if {@code builder} throws. Keys should be {@link Accountable} (or strings), so that
     * their size counts towards the cache.
     */
    @SuppressWarnings("unchecked")
    <V> V computeIfAbsent(Object key, Supplier<V> builder) {
        State current = state;
        if (current.entries == null) {
            return builder.get();
        }
        Entry entry = current.entries.get(key);
        if (entry != null) {
            return (V) entry.value;
        }
        V value = builder.get();
        insert(current, key, value);
        return value;
    }

    private void insert(State current, Object key, Object value) {
        // a value that is not Accountable, such as a Boolean, is a shared instance that costs the entry nothing
        long size = ENTRY_OVERHEAD_BYTES + RamUsageEstimator.sizeOfObject(key) + (value instanceof Accountable a ? a.ramBytesUsed() : 0);
        if (size > current.limits.maxEntryBytes || size > current.limits.maxBytes) {
            tooLarge.increment();
            return;
        }
        current.entries.put(key, new Entry(value, size));
    }

    /** Whether the cache stores anything now; the answer changes when the limits do. */
    boolean enabled() {
        return state.entries != null;
    }

    long bytes() {
        State current = state;
        return current.entries == null ? 0 : current.entries.weight();
    }

    public int size() {
        State current = state;
        return current.entries == null ? 0 : current.entries.count();
    }

    public long hits() {
        State current = state;
        return current.entries == null ? 0 : current.entries.stats().getHits();
    }

    long tooLargeRejections() {
        return tooLarge.sum();
    }

    long evictions() {
        State current = state;
        return current.entries == null ? 0 : current.entries.stats().getEvictions();
    }

    long maxEntryBytes() {
        return state.limits.maxEntryBytes;
    }

    /** The idle time after which entries expire, or a value that is not positive if they never do. */
    long expireAfterAccessNanos() {
        State current = state;
        return current.entries == null ? -1 : current.entries.getExpireAfterAccessNanos();
    }

    public long maxBytes() {
        return state.limits.maxBytes;
    }

    void logStats(Index index) {
        State current = state;
        if (current.entries == null || logger.isDebugEnabled() == false) {
            return;
        }
        Cache.Stats stats = current.entries.stats();
        logger.debug(
            "wildcard automaton cache of index {}: entries [{}] bytes [{}/{}] hits [{}] misses [{}] "
                + "not cached (too large) [{}] evicted [{}]",
            index,
            current.entries.count(),
            current.entries.weight(),
            current.limits.maxBytes,
            stats.getHits(),
            stats.getMisses(),
            tooLarge.sum(),
            stats.getEvictions()
        );
    }
}
