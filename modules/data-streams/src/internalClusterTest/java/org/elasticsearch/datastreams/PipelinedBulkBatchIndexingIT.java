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
import org.elasticsearch.action.admin.indices.rollover.RolloverRequest;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.ingest.AbstractProcessor;
import org.elasticsearch.ingest.IngestDocument;
import org.elasticsearch.ingest.Processor;
import org.elasticsearch.plugins.IngestPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;
import org.junit.ClassRule;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import java.io.IOException;
import java.time.Instant;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsString;

/**
 * Bulks whose documents all run an ingest pipeline, into indices and data streams that index from batches. Whatever form
 * such a bulk takes on its way to the shards, each of its documents is indexed or fails on its own, as it is when its
 * documents have sources.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class PipelinedBulkBatchIndexingIT extends ESIntegTestCase {

    private static final String DATA_STREAM = "metrics-pipelined";

    @ClassRule
    public static TestRule snapshotBuildRule = (base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
            base.evaluate();
        }
    };

    /**
     * A processor that marks a document, and that finishes a document whose {@code slow} field is true only a while later
     * and on another thread, as a processor that asks another node for something does. The documents after it in the bulk
     * are through their pipelines before it is.
     */
    public static class MarkingPlugin extends Plugin implements IngestPlugin {
        @Override
        public Map<String, Processor.Factory> getProcessors(Processor.Parameters parameters) {
            return Map.of("mark", (factories, tag, description, config, projectId) -> new AbstractProcessor(tag, description) {
                @Override
                public void execute(IngestDocument document, BiConsumer<IngestDocument, Exception> handler) {
                    document.setFieldValue("marked", true);
                    if (Boolean.TRUE.equals(document.getFieldValue("slow", Boolean.class, true))) {
                        parameters.scheduler.apply(500L, () -> handler.accept(document, null));
                    } else {
                        handler.accept(document, null);
                    }
                }

                @Override
                public boolean isAsync() {
                    return true;
                }

                @Override
                public String getType() {
                    return "mark";
                }
            });
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(DataStreamsPlugin.class, MarkingPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true)
            .build();
    }

    /**
     * Documents finish their pipelines in any order: one whose processor waits for an answer is overtaken by the documents
     * that come after it in the bulk. Every document is indexed all the same.
     */
    public void testDocumentsThatFinishTheirPipelinesOutOfOrderAreIndexed() {
        assertAcked(
            indicesAdmin().prepareCreate("batched")
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping("value", "type=long", "slow", "type=boolean", "marked", "type=boolean")
        );
        putJsonPipeline("mark", "{\"processors\": [{\"mark\": {}}]}");

        BulkRequest bulk = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        int docs = between(3, 10);
        for (int i = 0; i < docs; i++) {
            // the first is slow, so that every other document overtakes it, and so may any of the others be
            boolean slow = i == 0 || randomBoolean();
            bulk.add(new IndexRequest("batched").id("doc-" + i).setPipeline("mark").source(Map.of("value", i, "slow", slow)));
        }
        BulkResponse response = client().bulk(bulk).actionGet();
        assertFalse(response.buildFailureMessage(), response.hasFailures());

        assertResponse(prepareSearch("batched").setSize(100), searchResponse -> {
            assertHitCount(searchResponse, docs);
            Map<String, Map<String, Object>> byId = new HashMap<>();
            for (SearchHit hit : searchResponse.getHits()) {
                byId.put(hit.getId(), hit.getSourceAsMap());
            }
            for (int i = 0; i < docs; i++) {
                // each under its own id, which a document that took the row of another would not be
                Map<String, Object> source = byId.get("doc-" + i);
                assertNotNull("doc-" + i, source);
                assertEquals(i, ((Number) source.get("value")).intValue());
                assertEquals(true, source.get("marked"));
            }
        });
    }

    /**
     * A document for a time series data stream whose timestamp cannot be read, or that has none, cannot be given a backing
     * index. It fails, and the other documents of the bulk are indexed.
     */
    public void testDocumentWithABadTimestampFailsOnItsOwn() throws IOException {
        putTemplate(true, true);
        createDataStream();
        putJsonPipeline("mark", "{\"processors\": [{\"mark\": {}}]}");

        String now = Instant.now().toString();
        boolean missing = randomBoolean();
        BulkRequest bulk = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        bulk.add(metric(Map.of("@timestamp", now, "pod_name", "pod-0", "cpu_usage", 0.5)));
        bulk.add(
            metric(
                missing
                    ? Map.of("pod_name", "pod-1", "cpu_usage", 0.5)
                    : Map.of("@timestamp", "not a timestamp", "pod_name", "pod-1", "cpu_usage", 0.5)
            )
        );
        bulk.add(metric(Map.of("@timestamp", now, "pod_name", "pod-2", "cpu_usage", 0.5)));

        BulkResponse response = client().bulk(bulk).actionGet();
        BulkItemResponse[] items = response.getItems();
        assertEquals(3, items.length);
        assertFalse(items[0].getFailureMessage(), items[0].isFailed());
        assertTrue("the document " + (missing ? "without a" : "with a bad") + " timestamp was indexed", items[1].isFailed());
        assertThat(items[1].getFailureMessage(), containsString("data stream timestamp field"));
        assertFalse(items[2].getFailureMessage(), items[2].isFailed());
        assertHitCount(prepareSearch(DATA_STREAM), 2);
    }

    /**
     * A time series data stream picks the backing index of a document by its timestamp, and for a while after a rollover
     * that is the index from before it. That index may not be like the one that the data stream writes to now: here it is
     * routed by fields of the source and does not index from batches, and the new one is neither. Documents are indexed
     * into whichever of the two their timestamps pick.
     */
    public void testDocumentsForABackingIndexFromBeforeARolloverAreIndexed() throws IOException {
        putTemplate(false, false);
        createDataStream();
        putJsonPipeline("mark", "{\"processors\": [{\"mark\": {}}]}");
        putTemplate(true, true);
        assertAcked(indicesAdmin().rolloverIndex(new RolloverRequest(DATA_STREAM, null)).actionGet());

        var backingIndices = internalCluster().clusterService().state().metadata().getProject().dataStreams().get(DATA_STREAM).getIndices();
        assertEquals(2, backingIndices.size());
        var project = internalCluster().clusterService().state().metadata().getProject();
        Settings before = project.index(backingIndices.get(0)).getSettings();
        Settings after = project.index(backingIndices.get(1)).getSettings();
        assertFalse("routed by fields of the source", IndexMetadata.INDEX_ROUTING_PATH.get(before).isEmpty());
        assertFalse(IndexSettings.isBatchIndexingEnabled(before));
        assertFalse("routed by its dimensions", IndexMetadata.INDEX_DIMENSIONS.get(after).isEmpty());
        assertTrue(IndexSettings.isBatchIndexingEnabled(after));

        // the index from before the rollover still takes the documents of now; the new one those of after its start
        String now = Instant.now().toString();
        String later = IndexSettings.TIME_SERIES_START_TIME.get(after).plusSeconds(60).toString();
        BulkRequest bulk = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        boolean both = randomBoolean();
        for (int pod = 0; pod < 4; pod++) {
            String timestamp = both && pod % 2 == 1 ? later : now;
            bulk.add(metric(Map.of("@timestamp", timestamp, "pod_name", "pod-" + pod, "cpu_usage", 0.5)));
        }
        BulkResponse response = client().bulk(bulk).actionGet();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        for (int pod = 0; pod < 4; pod++) {
            boolean intoNewIndex = both && pod % 2 == 1;
            assertEquals(backingIndices.get(intoNewIndex ? 1 : 0).getName(), response.getItems()[pod].getIndex());
        }
        assertHitCount(prepareSearch(DATA_STREAM), 4);
    }

    private static IndexRequest metric(Map<String, Object> source) {
        return new IndexRequest(DATA_STREAM).opType(DocWriteRequest.OpType.CREATE).setPipeline("mark").source(source);
    }

    /**
     * @param routeByDimensions whether backing indices are routed by their dimensions rather than by fields of the source
     * @param batchIndexing whether backing indices index from batches
     */
    private void putTemplate(boolean routeByDimensions, boolean batchIndexing) throws IOException {
        var template = new TransportPutComposableIndexTemplateAction.Request("pipelined-tsdb-template");
        Settings.Builder settings = Settings.builder()
            .put("index.mode", "time_series")
            .put("index.number_of_replicas", 0)
            .put(IndexMetadata.INDEX_DIMENSIONS_TSID_STRATEGY_ENABLED.getKey(), routeByDimensions);
        if (batchIndexing) {
            settings.put(IndexSettings.BATCH_INDEXING.getKey(), true);
        }
        template.indexTemplate(
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of(DATA_STREAM + "*"))
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                .template(Template.builder().settings(settings).mappings(new CompressedXContent("""
                    {
                      "properties": {
                        "@timestamp": { "type": "date" },
                        "pod_name": { "type": "keyword", "time_series_dimension": true },
                        "cpu_usage": { "type": "double", "time_series_metric": "gauge" },
                        "marked": { "type": "boolean" }
                      }
                    }""")))
                .build()
        );
        client().execute(TransportPutComposableIndexTemplateAction.TYPE, template).actionGet();
    }

    private void createDataStream() {
        assertAcked(
            client().execute(
                CreateDataStreamAction.INSTANCE,
                new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, DATA_STREAM)
            ).actionGet()
        );
    }
}
