/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.ml.integration;

import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.encryption.EncryptionPlugin;
import org.elasticsearch.xpack.esql.core.plugin.EsqlCorePlugin;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.ml.MachineLearning;
import org.elasticsearch.xpack.ml.datafeed.extractor.esql.EsqlBucketEventCounter;
import org.elasticsearch.xpack.ml.support.BaseMlIntegTestCase;
import org.junit.BeforeClass;

import java.util.Collection;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.test.NodeRoles.onlyRoles;
import static org.hamcrest.Matchers.equalTo;

/**
 * Runs the delayed data check probe of an ES|QL datafeed on a real ES|QL engine. The unit tests supply the bucket counts themselves,
 * so only this test notices when the generated {@code STATS} query stops executing or stops counting a row that arrives late.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 0)
public class EsqlBucketEventCounterIT extends BaseMlIntegTestCase {

    private static final String INDEX = "esql-bucket-event-counter-data";
    private static final long BUCKET_SPAN_MS = TimeValue.timeValueHours(1).millis();
    private static final long FIRST_BUCKET_MS = 0;
    private static final long SECOND_BUCKET_MS = BUCKET_SPAN_MS;
    private static final long END_MS = 2 * BUCKET_SPAN_MS;

    @BeforeClass
    public static void checkFeatureFlagEnabled() {
        assumeTrue("ES|QL datafeeds feature flag must be enabled", MachineLearning.ESQL_DATAFEEDS_FEATURE_FLAG.isEnabled());
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings)).put("esql.federation.enabled", false).build();
    }

    @Override
    @SuppressWarnings("unchecked")
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopyNoNullElements(
            super.nodePlugins(),
            EsqlCorePlugin.class,
            EncryptionPlugin.class,
            EsqlPlugin.class
        );
    }

    public void testRawQueryWithoutSummaryCountFieldShouldCountRowsAndSeeLateRow() throws Exception {
        setUpCluster();
        index(10 * 60_000L, 5);
        index(20 * 60_000L, 7);
        index(BUCKET_SPAN_MS + 5 * 60_000L, 11);
        EsqlBucketEventCounter counter = newCounter(null);

        assertThat(counter.currentBucketEventCounts(0, END_MS), equalTo(Map.of(FIRST_BUCKET_MS, 2L, SECOND_BUCKET_MS, 1L)));

        // A row that arrives after the first look at the bucket is the delayed data the check reports.
        index(30 * 60_000L, 13);

        assertThat(counter.currentBucketEventCounts(0, END_MS), equalTo(Map.of(FIRST_BUCKET_MS, 3L, SECOND_BUCKET_MS, 1L)));
    }

    public void testQueryWithSummaryCountFieldShouldSumItPerBucket() throws Exception {
        setUpCluster();
        index(10 * 60_000L, 5);
        index(20 * 60_000L, 7);
        index(BUCKET_SPAN_MS + 5 * 60_000L, 11);

        assertThat(newCounter("weight").currentBucketEventCounts(0, END_MS), equalTo(Map.of(FIRST_BUCKET_MS, 12L, SECOND_BUCKET_MS, 11L)));
    }

    private EsqlBucketEventCounter newCounter(String summaryCountField) {
        return new EsqlBucketEventCounter(
            "esql-bucket-event-counter-job",
            BUCKET_SPAN_MS,
            "@timestamp",
            summaryCountField,
            "FROM " + INDEX + " | KEEP @timestamp, weight",
            Map.of(),
            null,
            client()
        );
    }

    private void index(long timestampMs, long weight) {
        client().index(
            new IndexRequest(INDEX).source("{\"@timestamp\":" + timestampMs + ",\"weight\":" + weight + "}", XContentType.JSON)
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
        ).actionGet();
    }

    private void setUpCluster() throws Exception {
        internalCluster().ensureAtMostNumDataNodes(0);
        internalCluster().startMasterOnlyNode();
        internalCluster().startNode(onlyRoles(Set.of(DiscoveryNodeRole.DATA_ROLE, DiscoveryNodeRole.ML_ROLE)));
        ensureStableCluster(2);
        client().admin()
            .indices()
            .prepareCreate(INDEX)
            .setSettings(indexSettings(1, 0))
            .setMapping("@timestamp", "type=date", "weight", "type=long")
            .get();
        ensureGreen(INDEX);
    }
}
