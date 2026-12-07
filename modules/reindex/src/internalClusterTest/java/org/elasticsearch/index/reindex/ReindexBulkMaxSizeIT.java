/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.index.reindex;

import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.reindex.ReindexSettings;
import org.elasticsearch.reindex.ReindexTestCase;
import org.elasticsearch.script.MockScriptPlugin;
import org.elasticsearch.script.Script;
import org.elasticsearch.script.ScriptType;
import org.elasticsearch.test.ESIntegTestCase;
import org.junit.After;

import java.util.Collection;
import java.util.Map;
import java.util.function.Function;

import static org.elasticsearch.index.query.QueryBuilders.termQuery;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * Runs jobs whose pages are split into several bulks by {@code cluster.reindex.bulk_max_size} against a real cluster.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1)
public class ReindexBulkMaxSizeIT extends ReindexTestCase {

    private static final String TOUCH_SCRIPT = "touch_every_doc";
    private static final int DOC_BYTES = 100_000;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), TouchScriptPlugin.class);
    }

    @After
    public void resetBulkMaxSize() {
        updateClusterSettings(Settings.builder().putNull(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey()));
    }

    private void indexLargeDocs(String index, int numDocs) {
        for (int i = 0; i < numDocs; i++) {
            prepareIndex(index).setId(Integer.toString(i)).setSource("data", randomAlphaOfLength(DOC_BYTES)).get();
        }
        refresh(index);
    }

    private void setBulkMaxSize(String size) {
        updateClusterSettings(Settings.builder().put(ReindexSettings.REINDEX_BULK_MAX_SIZE_SETTING.getKey(), size));
    }

    private long coordinatingRejections() {
        long total = 0;
        for (String node : internalCluster().getNodeNames()) {
            total += internalCluster().getInstance(IndexingPressure.class, node).stats().getCoordinatingRejections();
        }
        return total;
    }

    private void assertRequestBreakerIsReleased() throws Exception {
        assertBusy(() -> {
            for (String node : internalCluster().getNodeNames()) {
                final var breaker = internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST);
                assertThat("request breaker on " + node, breaker.getUsed(), equalTo(0L));
            }
        });
    }

    /**
     * Assert an update-by-query with a script over docs of about 100 KB writes every doc when a page is split by a 256kb budget, with no
     * coordinating rejections and the request breaker back at zero.
     */
    public void testUpdateByQueryWithScriptWritesEveryDocWhenPagesAreSplit() throws Exception {
        final int numDocs = between(8, 20);
        indexLargeDocs("source", numDocs);
        setBulkMaxSize("256kb");
        final long rejectionsBefore = coordinatingRejections();

        final var response = updateByQuery().source("source")
            .script(new Script(ScriptType.INLINE, MockScriptPlugin.NAME, TOUCH_SCRIPT, Map.of()))
            .get();

        assertThat(response.getBulkFailures(), empty());
        assertThat(response.getUpdated(), equalTo((long) numDocs));
        assertThat(response.getBatches(), equalTo(1));
        assertThat(coordinatingRejections(), equalTo(rejectionsBefore));
        assertRequestBreakerIsReleased();
        refresh("source");
        assertHitCount(prepareSearch("source").setQuery(termQuery("touched", true)), numDocs);
    }

    /**
     * Assert a reindex with a low rate and a short scroll keep-alive completes when its first page is split into four bulks, so the
     * time spent sending the slices doesn't let the scroll expire.
     */
    public void testLowRateWithShortScrollCompletesWhenTheFirstPageIsSplitInFour() throws Exception {
        indexLargeDocs("source", 16);
        setBulkMaxSize("256kb");

        final var request = reindex().source("source").destination("dest");
        request.source().setSize(8);
        request.request().setScroll(TimeValue.timeValueSeconds(2));
        request.setRequestsPerSecond(8);
        final var response = request.get();

        assertThat(response.getBulkFailures(), empty());
        assertThat(response.getSearchFailures(), empty());
        assertThat(response.getCreated(), equalTo(16L));
        assertThat(response.getBatches(), equalTo(2));
        assertRequestBreakerIsReleased();
    }

    /** Marks every doc so the test can see the script ran for it. */
    public static class TouchScriptPlugin extends MockScriptPlugin {
        @Override
        protected Map<String, Function<Map<String, Object>, Object>> pluginScripts() {
            return Map.of(TOUCH_SCRIPT, vars -> {
                @SuppressWarnings("unchecked")
                Map<String, Object> ctx = (Map<String, Object>) vars.get("ctx");
                @SuppressWarnings("unchecked")
                Map<String, Object> source = (Map<String, Object>) ctx.get("_source");
                source.put("touched", true);
                return null;
            });
        }
    }
}
