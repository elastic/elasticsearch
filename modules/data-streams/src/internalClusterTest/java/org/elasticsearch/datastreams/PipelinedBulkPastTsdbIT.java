/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */
package org.elasticsearch.datastreams;

import org.elasticsearch.Build;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.TransportBulkAction;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.indices.ShardLimitValidator;
import org.elasticsearch.ingest.IngestDocument;
import org.elasticsearch.ingest.IngestTestPlugin;
import org.elasticsearch.ingest.Processor;
import org.elasticsearch.ingest.TestProcessor;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.junit.ClassRule;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import java.io.IOException;
import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;

/**
 * A bulk whose documents run an ingest pipeline, into a time series data stream that creates a backing index for a
 * document whose timestamp is before those of the indices it has. Whether to create one is decided from the timestamp of
 * each document before the bulk is routed, whatever form the bulk has by then, and whether the data stream indexes from
 * batches or not.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class PipelinedBulkPastTsdbIT extends ESIntegTestCase {

    @ClassRule
    public static TestRule snapshotBuildRule = (base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
            base.evaluate();
        }
    };

    /** A processor that leaves a mark on a document, so that there is a pipeline for the documents to run. */
    public static class MarkingPlugin extends IngestTestPlugin {
        @Override
        public Map<String, Processor.Factory> getProcessors(Processor.Parameters parameters) {
            return Map.of(
                "mark",
                (factories, tag, description, config, projectId) -> new TestProcessor(
                    tag,
                    "mark",
                    description,
                    (Consumer<IngestDocument>) document -> document.setFieldValue("marked", true)
                )
            );
        }
    }

    /**
     * Registers {@code index.lifecycle.indexing_complete}, only so that index creation accepts it. The backing index that is
     * created for a past timestamp gets that setting (see {@code MetadataCreateDataStreamService}), but it is the ILM plugin that
     * registers it, and these nodes do not load that. Without it the index cannot be created, and the tests never reach the
     * bulk behavior they check.
     */
    public static class IndexingCompleteSettingPlugin extends Plugin {
        @Override
        public List<Setting<?>> getSettings() {
            return List.of(Setting.boolSetting("index.lifecycle.indexing_complete", false, Setting.Property.IndexScope));
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(DataStreamsPlugin.class, MarkingPlugin.class, IndexingCompleteSettingPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true)
            .put(TransportBulkAction.PAST_TSDB_INDEX_CREATION_ENABLED_SETTING.getKey(), true)
            .build();
    }

    public void testDocumentWithAPastTimestampGetsABackingIndex() throws IOException {
        for (boolean batchIndexing : new boolean[] { true, false }) {
            String dataStream = createDataStream(batchIndexing);

            // a timestamp that the write index covers
            BulkResponse current = bulk(dataStream, Instant.now().toString());
            assertFalse(current.buildFailureMessage(), current.hasFailures());

            // a timestamp from before the data stream had an index: one is created for it
            BulkResponse past = bulk(dataStream, "2025-03-15T12:00:00Z");
            assertFalse(past.buildFailureMessage(), past.hasFailures());
            for (BulkItemResponse item : past.getItems()) {
                assertThat(item.getIndex(), containsString(".ds-" + dataStream + "-2025."));
            }
        }
    }

    /** The documents whose index could not be created fail, each on its own, and are taken out of the bulk before it is routed. */
    public void testDocumentsWhoseBackingIndexCannotBeCreatedFail() throws IOException {
        for (boolean batchIndexing : new boolean[] { true, false }) {
            String dataStream = createDataStream(batchIndexing);
            // no room for another shard, so the backing index for the past is refused
            final int shards = clusterAdmin().prepareHealth(TEST_REQUEST_TIMEOUT).get().getActiveShards();
            updateClusterSettings(Settings.builder().put(ShardLimitValidator.SETTING_CLUSTER_MAX_SHARDS_PER_NODE.getKey(), shards));
            try {
                BulkResponse past = bulk(dataStream, "2025-03-15T12:00:00Z");
                assertEquals(3, past.getItems().length);
                for (BulkItemResponse item : past.getItems()) {
                    assertTrue(item.isFailed());
                    assertThat(item.getFailureMessage(), containsString("this action would add [1] shards"));
                }
            } finally {
                updateClusterSettings(Settings.builder().putNull(ShardLimitValidator.SETTING_CLUSTER_MAX_SHARDS_PER_NODE.getKey()));
            }
        }
    }

    private String createDataStream(boolean batchIndexing) throws IOException {
        String dataStream = batchIndexing ? "metrics-batched" : "metrics-not-batched";
        var template = new TransportPutComposableIndexTemplateAction.Request(dataStream + "-template");
        template.indexTemplate(
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of(dataStream + "*"))
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                .template(
                    Template.builder()
                        .settings(
                            Settings.builder()
                                .put("index.mode", "time_series")
                                .put("index.number_of_replicas", 0)
                                .put(IndexSettings.BATCH_INDEXING.getKey(), batchIndexing)
                        )
                        .mappings(new CompressedXContent("""
                            {
                              "properties": {
                                "@timestamp": { "type": "date" },
                                "pod_name": { "type": "keyword", "time_series_dimension": true },
                                "cpu_usage": { "type": "double", "time_series_metric": "gauge" },
                                "marked": { "type": "boolean" }
                              }
                            }"""))
                )
                .build()
        );
        client().execute(TransportPutComposableIndexTemplateAction.TYPE, template).actionGet();
        assertAcked(
            client().execute(
                CreateDataStreamAction.INSTANCE,
                new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, dataStream)
            ).actionGet()
        );
        putJsonPipeline("mark", "{\"processors\": [{\"mark\": {}}]}");
        return dataStream;
    }

    private BulkResponse bulk(String dataStream, String timestamp) {
        BulkRequest bulk = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int pod = 0; pod < 3; pod++) {
            bulk.add(
                new IndexRequest(dataStream).opType(DocWriteRequest.OpType.CREATE)
                    .setPipeline("mark")
                    .source(Map.of("@timestamp", timestamp, "pod_name", "pod-" + pod, "cpu_usage", 0.5))
            );
        }
        return client().bulk(bulk).actionGet();
    }
}
