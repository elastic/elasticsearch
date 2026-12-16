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
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.IndexComponentSelector;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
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
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;

/**
 * A bulk whose documents run an ingest pipeline, into a data stream with a failure store. The document that a pipeline
 * fails is replaced in the bulk by the document of its failure, which goes to the failure store while the others go to
 * the data stream. That is so whether the data stream indexes from batches or not, whatever form the bulk takes on its
 * way to the shards.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.TEST, numDataNodes = 1, numClientNodes = 0, supportsDedicatedMasters = false)
public class PipelinedBulkFailureStoreIT extends ESIntegTestCase {

    @ClassRule
    public static TestRule snapshotBuildRule = (base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
            base.evaluate();
        }
    };

    /** A processor that fails the documents whose {@code count} is odd. */
    public static class FailOddPlugin extends IngestTestPlugin {
        @Override
        public Map<String, Processor.Factory> getProcessors(Processor.Parameters parameters) {
            return Map.of(
                "fail_odd",
                (factories, tag, description, config, projectId) -> new TestProcessor(
                    tag,
                    "fail_odd",
                    description,
                    (Consumer<IngestDocument>) document -> {
                        if (document.getFieldValue("count", Integer.class) % 2 == 1) {
                            throw new IllegalArgumentException("odd");
                        }
                    }
                )
            );
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        // the mapping of a failure store has a field of a type that the mapper extras bring
        return List.of(DataStreamsPlugin.class, FailOddPlugin.class, MapperExtrasPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true)
            .build();
    }

    public void testPipelineFailureIsRedirectedToTheFailureStore() throws IOException {
        putJsonPipeline("fail-odd", "{\"processors\": [{\"fail_odd\": {}}]}");
        for (boolean batchIndexing : new boolean[] { true, false }) {
            String dataStream = batchIndexing ? "logs-batched" : "logs-not-batched";
            var template = new TransportPutComposableIndexTemplateAction.Request(dataStream + "-template");
            template.indexTemplate(
                ComposableIndexTemplate.builder()
                    .indexPatterns(List.of(dataStream + "*"))
                    .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                    .template(
                        Template.builder()
                            .settings(Settings.builder().put(IndexSettings.BATCH_INDEXING.getKey(), batchIndexing))
                            .mappings(new CompressedXContent("""
                                {
                                  "properties": {
                                    "@timestamp": { "type": "date" },
                                    "count": { "type": "long" }
                                  }
                                }"""))
                            .dataStreamOptions(DataStreamTestHelper.createDataStreamOptionsTemplate(true))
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

            // no document fails
            bulkWithoutFailures(bulk(dataStream, 0, 10, 2));
            // half of the documents fail, and are redirected
            bulkWithoutFailures(bulk(dataStream, 10, 30, 1));

            assertHitCount(prepareSearch(dataStream), 15);
            assertHitCount(prepareSearch(IndexNameExpressionResolver.combineSelector(dataStream, IndexComponentSelector.FAILURES)), 10);
        }
    }

    private static BulkRequest bulk(String dataStream, int from, int to, int step) {
        BulkRequest bulk = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int count = from; count < to; count += step) {
            bulk.add(
                new IndexRequest(dataStream).opType(DocWriteRequest.OpType.CREATE)
                    .setPipeline("fail-odd")
                    .source(Map.of("@timestamp", "2026-12-14T00:00:00.000Z", "count", count))
            );
        }
        return bulk;
    }

    private void bulkWithoutFailures(BulkRequest bulk) {
        BulkResponse response = client().bulk(bulk).actionGet();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
        for (BulkItemResponse item : response.getItems()) {
            assertNotNull(item.getResponse());
        }
    }
}
