/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.TransportShardBulkAction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.junit.Before;

import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/** Rows that the primaries of the destination reject with 429 are sent again, and each row is written once. */
@ESIntegTestCase.ClusterScope(minNumDataNodes = 2)
public class IntoRejectedPrimaryIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE = "src-into-rejected";
    private static final String DESTINATION = "dest-into-rejected";
    private static final int ROWS = 3000;
    private static final long FIRST_TIMESTAMP = 1_767_225_600_000L;

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), MockTransportService.TestPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        // small bulks, so that only some of them are rejected
        settings.put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "512B");
        settings.put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "1KB");
        settings.put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK.getKey(), "16KB");
        settings.put(IndexingPressure.SPLIT_BULK_HIGH_WATERMARK_SIZE.getKey(), "256B");
        return settings.build();
    }

    @Before
    public void requireInto() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    public void testRowsRejectedByThePrimaryAreWrittenOnce() {
        assertRejectedRowsAreWrittenOnce();
    }

    private void assertRejectedRowsAreWrittenOnce() {
        assertAcked(
            indicesAdmin().prepareCreate(SOURCE)
                .setSettings(indexSettings(between(1, 3), 0))
                .setMapping(
                    """
                        { "properties": { "@timestamp": { "type": "date" }, "host.name": { "type": "keyword" }, "message": { "type": "keyword" } } }"""
                )
        );
        indexRandom(
            true,
            IntStream.range(0, ROWS)
                .mapToObj(
                    i -> client().prepareIndex(SOURCE)
                        .setSource("@timestamp", FIRST_TIMESTAMP + i * 1000L, "host.name", "host-" + i % 7, "message", "row-" + i)
                )
                .toList()
        );
        assertAcked(
            indicesAdmin().prepareCreate(DESTINATION)
                .setSettings(
                    Settings.builder()
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                        .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, between(1, 3))
                        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                )
                .setMapping(
                    """
                        { "properties": { "@timestamp": { "type": "date" }, "host.name": { "type": "keyword" }, "message": { "type": "keyword" } } }"""
                )
        );

        // every primary rejects its first writes
        int rejections = between(2, 5);
        AtomicInteger rejected = new AtomicInteger();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    if (rejected.incrementAndGet() <= rejections) {
                        channel.sendResponse(new EsRejectedExecutionException("rejected execution of primary operation"));
                    } else {
                        handler.messageReceived(request, channel, task);
                    }
                });
        }
        try (EsqlQueryResponse response = run("FROM " + SOURCE + " | KEEP @timestamp, `host.name`, message | INTO " + DESTINATION)) {
            assertThat(getValuesList(response).getFirst().subList(0, 5), equalTo(List.of((long) ROWS, (long) ROWS, 0L, 0L, 0L)));
        } finally {
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
        assertThat("the primaries rejected writes", rejected.get(), greaterThanOrEqualTo(rejections));

        refresh(DESTINATION);
        try (EsqlQueryResponse response = run("FROM " + DESTINATION + " | STATS c = COUNT(*), d = COUNT_DISTINCT(message)")) {
            assertThat(getValuesList(response).getFirst(), equalTo(List.of((long) ROWS, (long) ROWS)));
        }
    }
}
