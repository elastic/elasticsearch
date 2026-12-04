/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard.mapper;

import org.apache.lucene.util.Accountable;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.indices.cluster.IndexRemovalReason;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.IndexSettingsModule;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

public class WildcardAutomatonCachesTests extends ESTestCase {

    private static final long LIMIT = 1L << 30;

    private static IndexSettings index(String name, Settings indexSettings, Settings nodeSettings) {
        return IndexSettingsModule.newIndexSettings(
            new Index(name, randomAlphaOfLength(22)),
            indexSettings,
            nodeSettings,
            WildcardAutomatonCache.MAX_BYTES,
            WildcardAutomatonCache.MAX_ENTRY_BYTES,
            WildcardAutomatonCache.EXPIRE_AFTER_ACCESS
        );
    }

    private static IndexSettings index(String name, String maxBytes) {
        return index(name, Settings.builder().put("index.wildcard.automaton_cache.max_bytes", maxBytes).build(), Settings.EMPTY);
    }

    private static WildcardAutomatonCaches caches() {
        return new WildcardAutomatonCaches(LIMIT);
    }

    /** The cache of a new index service, as the node creates it. */
    static WildcardAutomatonCaches.IndexCache created(WildcardAutomatonCaches caches, IndexSettings index) {
        WildcardAutomatonCaches.IndexCache indexCache = caches.newIndexCache(index.getIndex(), index.getSettings());
        indexCache.afterIndexCreated(null);
        return indexCache;
    }

    private static void removed(WildcardAutomatonCaches.IndexCache indexCache, IndexSettings index) {
        indexCache.afterIndexRemoved(index.getIndex(), index, randomFrom(IndexRemovalReason.values()));
    }

    private static void put(WildcardAutomatonCache cache, String key, long valueBytes) {
        cache.computeIfAbsent(key, () -> (Accountable) () -> valueBytes);
    }

    /** The node settings are the defaults of the index settings, an index can override them, and a max_bytes of 0 is off. */
    public void testSettingsConfigureTheCacheOfEachIndex() {
        Settings node = Settings.builder()
            .put("wildcard.automaton_cache.max_bytes", "5mb")
            .put("wildcard.automaton_cache.max_entry_bytes", "1mb")
            .put("wildcard.automaton_cache.expire_after_access", "2h")
            .build();
        WildcardAutomatonCaches caches = caches();
        IndexSettings inherits = index("inherits", Settings.EMPTY, node);
        IndexSettings own = index(
            "own",
            Settings.builder()
                .put("index.wildcard.automaton_cache.max_bytes", "7mb")
                .put("index.wildcard.automaton_cache.max_entry_bytes", "512kb")
                .put("index.wildcard.automaton_cache.expire_after_access", "1d")
                .build(),
            node
        );
        IndexSettings off = index("off", Settings.builder().put("index.wildcard.automaton_cache.max_bytes", "0").build(), node);
        IndexSettings plain = index("plain", Settings.EMPTY, Settings.EMPTY);
        for (IndexSettings index : new IndexSettings[] { inherits, own, off, plain }) {
            created(caches, index);
        }

        assertThat(caches.forIndex(inherits).maxBytes(), equalTo(5L << 20));
        assertThat(caches.forIndex(inherits).maxEntryBytes(), equalTo(1L << 20));
        assertThat(caches.forIndex(inherits).expireAfterAccessNanos(), equalTo(TimeValue.timeValueHours(2).nanos()));
        assertThat(caches.forIndex(own).maxBytes(), equalTo(7L << 20));
        assertThat(caches.forIndex(own).maxEntryBytes(), equalTo(512L << 10));
        assertThat(caches.forIndex(own).expireAfterAccessNanos(), equalTo(TimeValue.timeValueDays(1).nanos()));
        assertThat(caches.forIndex(off).maxBytes(), equalTo(0L));
        assertThat("off without settings", caches.forIndex(plain).maxBytes(), equalTo(0L));
        assertThat(caches.forIndex(plain).maxEntryBytes(), equalTo(2L << 20));
        assertThat("no expiry by default", caches.forIndex(plain).expireAfterAccessNanos(), lessThanOrEqualTo(0L));
        put(caches.forIndex(plain), "k", 100);
        assertThat(caches.forIndex(plain).size(), equalTo(0));
    }

    public void testIndexCannotRaiseItsCacheAboveTheLimit() {
        WildcardAutomatonCaches caches = new WildcardAutomatonCaches(4L << 20);
        IndexSettings a = index("a", "1gb");
        IndexSettings b = index("b", "2mb");
        created(caches, a).setMaxBytes(ByteSizeValue.ofGb(2));
        created(caches, b);
        assertThat("an update is capped too", caches.forIndex(a).maxBytes(), equalTo(4L << 20));
        assertThat(caches.forIndex(b).maxBytes(), equalTo(2L << 20));
    }

    /** Without the limit, which an operator sets on the node, no index can have a cache, whatever its own settings say. */
    public void testCacheStaysOffUntilTheNodeSetsALimit() {
        WildcardAutomatonCaches caches = WildcardAutomatonCaches.create(Settings.EMPTY);
        IndexSettings index = index("a", "1mb");
        created(caches, index).setMaxBytes(ByteSizeValue.ofMb(2));
        assertThat(caches.forIndex(index).maxBytes(), equalTo(0L));

        Settings node = Settings.builder().put("wildcard.automaton_cache.max_bytes", "1mb").build();
        IndexSettings inherits = index("b", Settings.EMPTY, node);
        WildcardAutomatonCaches onlyDefault = WildcardAutomatonCaches.create(node);
        created(onlyDefault, inherits);
        assertThat("a node default without a limit is off too", onlyDefault.forIndex(inherits).maxBytes(), equalTo(0L));

        WildcardAutomatonCaches limited = WildcardAutomatonCaches.create(
            Settings.builder().put("wildcard.automaton_cache.max_bytes_limit", "8mb").build()
        );
        created(limited, index);
        assertThat(limited.forIndex(index).maxBytes(), equalTo(1L << 20));
    }

    public void testSizesAreBytesOnly() {
        Settings percent = Settings.builder()
            .put("wildcard.automaton_cache.max_bytes", "10%")
            .put("wildcard.automaton_cache.max_bytes_limit", "10%")
            .put("index.wildcard.automaton_cache.max_bytes", "10%")
            .build();
        expectThrows(IllegalArgumentException.class, () -> WildcardAutomatonCache.NODE_MAX_BYTES.get(percent));
        expectThrows(IllegalArgumentException.class, () -> WildcardAutomatonCache.NODE_MAX_BYTES_LIMIT.get(percent));
        expectThrows(IllegalArgumentException.class, () -> WildcardAutomatonCache.MAX_BYTES.get(percent));
        Settings negative = Settings.builder().put("index.wildcard.automaton_cache.max_bytes", "-1").build();
        expectThrows(IllegalArgumentException.class, () -> WildcardAutomatonCache.MAX_BYTES.get(negative));
        assertThat(WildcardAutomatonCache.NODE_MAX_BYTES_LIMIT.get(Settings.EMPTY).getBytes(), equalTo(0L));
    }

    public void testOneIndexCannotEvictTheEntriesOfAnother() {
        WildcardAutomatonCaches caches = caches();
        IndexSettings quietIndex = index("quiet", "2kb");
        IndexSettings noisyIndex = index("noisy", "2kb");
        created(caches, quietIndex);
        created(caches, noisyIndex);
        WildcardAutomatonCache quiet = caches.forIndex(quietIndex);
        WildcardAutomatonCache noisy = caches.forIndex(noisyIndex);
        put(quiet, "kept", 0);
        for (int i = 0; i < 100; i++) {
            put(noisy, "key-" + i, 0);
        }
        assertThat(noisy.evictions(), greaterThan(0L));
        assertThat(quiet.evictions(), equalTo(0L));
        assertThat(quiet.size(), equalTo(1));
    }

    public void testQueriesWithoutAnIndexDoNotUseACache() {
        assertSame(WildcardAutomatonCache.NOOP, caches().forIndex(null));
    }

    /** Temporary index services, which the node creates for example to validate mappings, are never created as an index. */
    public void testIndexWithoutServiceHasNoCache() {
        WildcardAutomatonCaches caches = caches();
        IndexSettings index = index("temporary", "1mb");
        WildcardAutomatonCaches.IndexCache temporary = caches.newIndexCache(index.getIndex(), index.getSettings());
        temporary.setMaxBytes(ByteSizeValue.ofMb(2));
        assertSame(WildcardAutomatonCache.NOOP, caches.forIndex(index));
        removed(temporary, index);
        assertThat(caches.size(), equalTo(0));
    }

    public void testCacheIsFreedWhenItsIndexIsRemoved() {
        WildcardAutomatonCaches caches = caches();
        IndexSettings removedIndex = index("removed", "1mb");
        IndexSettings keptIndex = index("kept", "1mb");
        WildcardAutomatonCaches.IndexCache removed = created(caches, removedIndex);
        created(caches, keptIndex);
        WildcardAutomatonCache kept = caches.forIndex(keptIndex);
        assertThat(caches.size(), equalTo(2));

        removed(removed, removedIndex);

        assertThat(caches.size(), equalTo(1));
        assertSame(kept, caches.forIndex(keptIndex));
        assertSame("a query still running on the removed index gets no cache", WildcardAutomatonCache.NOOP, caches.forIndex(removedIndex));
        assertThat("and doesn't create one", caches.size(), equalTo(1));
    }

    /** When an index is reopened, the node can create the new service before it has removed the old one. */
    public void testRemovingAnOldServiceKeepsTheCacheOfTheNewOne() {
        WildcardAutomatonCaches caches = caches();
        IndexSettings index = index("reopened", "1mb");
        WildcardAutomatonCaches.IndexCache old = created(caches, index);
        created(caches, index);
        WildcardAutomatonCache current = caches.forIndex(index);

        removed(old, index);

        assertSame(current, caches.forIndex(index));
    }

    public void testSettingUpdatesConfigureTheCache() {
        WildcardAutomatonCaches caches = caches();
        IndexSettings index = index("a", "1mb");
        WildcardAutomatonCaches.IndexCache indexCache = created(caches, index);
        put(caches.forIndex(index), "k", 100);
        indexCache.setMaxBytes(ByteSizeValue.ofMb(1));
        assertThat("the same limits keep the entries", caches.forIndex(index).size(), equalTo(1));

        indexCache.setMaxBytes(ByteSizeValue.ofMb(5));
        indexCache.setMaxEntryBytes(ByteSizeValue.ofKb(512));
        indexCache.setExpireAfterAccess(TimeValue.timeValueHours(1));

        WildcardAutomatonCache cache = caches.forIndex(index);
        assertThat(cache.maxBytes(), equalTo(5L << 20));
        assertThat(cache.maxEntryBytes(), equalTo(512L << 10));
        assertThat(cache.expireAfterAccessNanos(), equalTo(TimeValue.timeValueHours(1).nanos()));
        assertThat("a resized cache starts empty", cache.size(), equalTo(0));

        indexCache.setMaxBytes(ByteSizeValue.ZERO);
        put(cache, "k", 100);
        assertThat("0 turns it off", cache.size(), equalTo(0));
    }

    /** Settings can change between the creation of the module and of the service; the cache starts with the latest ones. */
    public void testUpdatesBeforeTheServiceIsCreatedApply() {
        WildcardAutomatonCaches caches = caches();
        IndexSettings index = index("a", "1mb");
        WildcardAutomatonCaches.IndexCache indexCache = caches.newIndexCache(index.getIndex(), index.getSettings());
        indexCache.setMaxBytes(ByteSizeValue.ofMb(3));
        indexCache.afterIndexCreated(null);
        assertThat(caches.forIndex(index).maxBytes(), equalTo(3L << 20));
    }

}
