/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.wildcard;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.plugins.PluginsService;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.xpack.wildcard.mapper.WildcardAutomatonCache;
import org.elasticsearch.xpack.wildcard.mapper.WildcardAutomatonCaches;

import java.util.Collection;
import java.util.List;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * Runs searches on a node, to check that every index gets its own cache with the size of its settings, that a change of the
 * settings applies to a cache that is in use, and that the cache goes with its index.
 */
public class WildcardAutomatonCacheLifecycleTests extends ESSingleNodeTestCase {
    private static final String MAX_BYTES = WildcardAutomatonCache.MAX_BYTES.getKey();

    @Override
    protected Collection<Class<? extends Plugin>> getPlugins() {
        return List.of(Wildcard.class);
    }

    @Override
    protected Settings nodeSettings() {
        // the operator's limit, without which no index can have a cache
        return Settings.builder().put(super.nodeSettings()).put(WildcardAutomatonCache.NODE_MAX_BYTES_LIMIT.getKey(), "64mb").build();
    }

    private WildcardAutomatonCaches caches() {
        return getInstanceFromNode(PluginsService.class).filterPlugins(Wildcard.class).findFirst().orElseThrow().automatonCaches();
    }

    private IndexSettings indexSettingsOf(String index) {
        return getInstanceFromNode(IndicesService.class).indexServiceSafe(resolveIndex(index)).getIndexSettings();
    }

    private WildcardAutomatonCache cacheOf(String index) {
        return caches().forIndex(indexSettingsOf(index));
    }

    private void createIndexWithData(String name, String maxBytes) {
        Settings.Builder settings = Settings.builder();
        if (maxBytes != null) {
            settings.put(MAX_BYTES, maxBytes);
        }
        createIndex(name, settings.build(), "f", "type=wildcard");
        prepareIndex(name).setId("1").setSource("f", "hello world").setRefreshPolicy("true").get();
    }

    private void search(String index) {
        assertHitCount(client().prepareSearch(index).setQuery(QueryBuilders.regexpQuery("f", ".*wor.*")), 1);
    }

    private void setMaxBytes(String index, String maxBytes) {
        client().admin().indices().prepareUpdateSettings(index).setSettings(Settings.builder().put(MAX_BYTES, maxBytes)).get();
    }

    /** Caches of different sizes, switched on, resized and off with the index settings while the indices are open. */
    public void testCachesFollowTheIndexSettings() throws Exception {
        createIndexWithData("plain", null);
        createIndexWithData("large", "10mb");
        search("plain");
        search("large");
        assertThat("no cache without settings", cacheOf("plain").maxBytes(), equalTo(0L));
        assertThat(cacheOf("plain").size(), equalTo(0));
        assertThat(cacheOf("large").maxBytes(), equalTo(10L << 20));
        int entries = cacheOf("large").size();
        assertThat(entries, greaterThan(0));

        setMaxBytes("plain", "1mb");
        assertBusy(() -> assertThat(cacheOf("plain").maxBytes(), equalTo(1L << 20)));
        search("plain");
        assertThat("switched on without a restart", cacheOf("plain").size(), equalTo(entries));

        setMaxBytes("large", "5mb");
        assertBusy(() -> assertThat(cacheOf("large").maxBytes(), equalTo(5L << 20)));
        assertThat("a resized cache starts empty", cacheOf("large").size(), equalTo(0));
        search("large");
        search("large");
        assertThat(cacheOf("large").hits(), greaterThan(0L));

        setMaxBytes("large", "0");
        assertBusy(() -> assertThat(cacheOf("large").maxBytes(), equalTo(0L)));
        search("large");
        assertThat("an index that turned its cache off does not fill it", cacheOf("large").size(), equalTo(0));
    }

    public void testCacheGoesWithTheIndex() throws Exception {
        createIndexWithData("deleted", "1mb");
        createIndexWithData("closed", "1mb");
        search("deleted");
        search("closed");
        IndexSettings deleted = indexSettingsOf("deleted");
        WildcardAutomatonCache closedCache = cacheOf("closed");
        assertThat(caches().forIndex(deleted).size(), greaterThan(0));
        assertThat(closedCache.size(), greaterThan(0));

        // the node frees the cache of an index once its shards have closed, which can be just after the request returns
        client().admin().indices().prepareDelete("deleted").get();
        assertBusy(() -> assertSame(WildcardAutomatonCache.NOOP, caches().forIndex(deleted)));

        // a closed index gets a new service on the node (without queries), so its cache is a new, empty one
        client().admin().indices().prepareClose("closed").get();
        assertBusy(() -> assertNotSame(closedCache, cacheOf("closed")));
        assertThat(cacheOf("closed").size(), equalTo(0));
    }
}
