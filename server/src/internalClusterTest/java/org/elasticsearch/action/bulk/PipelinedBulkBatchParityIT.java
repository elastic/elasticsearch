/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.elasticsearch.Build;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.ingest.AbstractProcessor;
import org.elasticsearch.ingest.IngestDocument;
import org.elasticsearch.ingest.Processor;
import org.elasticsearch.plugins.IngestPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.junit.ClassRule;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;

/**
 * Bulks whose documents run an ingest pipeline, into indices that index from batches and into indices that do not. The
 * documents that end up indexed, and what they hold, are the same for both, whatever form the bulk takes on its way to
 * the shards.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 2)
public class PipelinedBulkBatchParityIT extends ESIntegTestCase {

    @ClassRule
    public static TestRule snapshotBuildRule = (base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
            base.evaluate();
        }
    };

    /**
     * A processor that leaves what processors leave: a string, a {@code Float} and a {@code ZonedDateTime}. It may reroute
     * a document, or drop it.
     */
    public static class EnrichingPlugin extends Plugin implements IngestPlugin {
        @Override
        public Map<String, Processor.Factory> getProcessors(Processor.Parameters parameters) {
            return Map.of("enriching", (factories, tag, description, config, projectId) -> {
                final String oddTo = (String) config.remove("reroute_odd_to");
                final boolean dropOdd = Boolean.TRUE.equals(config.remove("drop_odd"));
                return new AbstractProcessor(tag, description) {
                    @Override
                    public IngestDocument execute(IngestDocument document) {
                        final int value = document.getFieldValue("value", Integer.class);
                        if (dropOdd && value % 2 == 1) {
                            return null;
                        }
                        document.setFieldValue("added", "doc-" + value);
                        document.setFieldValue("ratio", value / 4f);
                        document.setFieldValue("ingested", ZonedDateTime.of(2026, 12, 3, 1, 2, 3, 0, ZoneOffset.UTC));
                        if (oddTo != null && value % 2 == 1) {
                            document.setFieldValue("_index", oddTo);
                        }
                        return document;
                    }

                    @Override
                    public String getType() {
                        return "enriching";
                    }
                };
            });
        }
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), EnrichingPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true)
            .build();
    }

    private void createIndex(String index, boolean batchIndexing) {
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put("index.mapping.source.mode", "synthetic")
                        .put(IndexSettings.BATCH_INDEXING.getKey(), batchIndexing)
                )
                .setMapping(
                    "name",
                    "type=keyword",
                    "value",
                    "type=long",
                    "added",
                    "type=keyword",
                    "ratio",
                    "type=float",
                    "ingested",
                    "type=date"
                )
        );
        ensureGreen(index);
    }

    /** The content types that a request can come in. */
    private static final List<XContentType> CONTENT_TYPES = List.of(
        XContentType.JSON,
        XContentType.SMILE,
        XContentType.CBOR,
        XContentType.YAML
    );

    private static BulkRequest bulk(String index, String pipeline, int docs) {
        return bulk(index, pipeline, docs, randomFrom(CONTENT_TYPES));
    }

    private static BulkRequest bulk(String index, String pipeline, int docs, XContentType contentType) {
        BulkRequest bulk = new BulkRequest().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < docs; i++) {
            bulk.add(new IndexRequest(index).id("doc-" + i).setPipeline(pipeline).source(Map.of("name", "n" + i, "value", i), contentType));
        }
        return bulk;
    }

    private void assertDocs(String index, List<Integer> values) {
        assertResponse(prepareSearch(index).setSize(1000), response -> {
            assertHitCount(response, values.size());
            Map<Integer, Map<String, Object>> byValue = new HashMap<>();
            for (SearchHit hit : response.getHits()) {
                Map<String, Object> source = hit.getSourceAsMap();
                byValue.put(((Number) source.get("value")).intValue(), source);
            }
            for (int value : values) {
                Map<String, Object> source = byValue.get(value);
                assertNotNull("doc " + value, source);
                assertEquals("n" + value, source.get("name"));
                assertEquals("doc-" + value, source.get("added"));
                assertEquals(value / 4d, ((Number) source.get("ratio")).doubleValue(), 0d);
                assertEquals("2026-12-03T01:02:03.000Z", source.get("ingested"));
            }
        });
    }

    private void bulkWithoutFailures(BulkRequest bulk) {
        BulkResponse response = client().bulk(bulk).actionGet();
        assertFalse(response.buildFailureMessage(), response.hasFailures());
    }

    private static String suffix(boolean batchIndexing) {
        return batchIndexing ? "-batched" : "-not-batched";
    }

    public void testBulkThroughAPipelineIsIndexed() {
        putJsonPipeline("enrich", "{\"processors\": [{\"enriching\": {}}]}");
        for (boolean batchIndexing : new boolean[] { true, false }) {
            String index = "plain" + suffix(batchIndexing);
            createIndex(index, batchIndexing);
            bulkWithoutFailures(bulk(index, "enrich", 50));
            assertDocs(index, IntStream.range(0, 50).boxed().toList());
        }
    }

    /** The map that a pipeline leaves is the same whatever the request was sent as, and so is the document that is indexed. */
    public void testBulkOfAnyContentTypeIsIndexed() {
        putJsonPipeline("enrich-any", "{\"processors\": [{\"enriching\": {}}]}");
        for (boolean batchIndexing : new boolean[] { true, false }) {
            for (XContentType contentType : CONTENT_TYPES) {
                String index = contentType.name().toLowerCase(Locale.ROOT) + suffix(batchIndexing);
                createIndex(index, batchIndexing);
                bulkWithoutFailures(bulk(index, "enrich-any", 20, contentType));
                assertDocs(index, IntStream.range(0, 20).boxed().toList());
            }
        }
    }

    /**
     * A pipeline may send a document to another index than the one that its bulk named, and that index need not index
     * from batches as the first does, or the other way around.
     */
    public void testReroutedDocumentsAreIndexedWhereTheyEndUp() {
        for (boolean evenBatchIndexing : new boolean[] { true, false }) {
            for (boolean oddBatchIndexing : new boolean[] { true, false }) {
                String even = "even" + suffix(evenBatchIndexing) + "-to" + suffix(oddBatchIndexing);
                String odd = "odd" + suffix(evenBatchIndexing) + "-to" + suffix(oddBatchIndexing);
                createIndex(even, evenBatchIndexing);
                createIndex(odd, oddBatchIndexing);
                putJsonPipeline("split-to-" + odd, "{\"processors\": [{\"enriching\": {\"reroute_odd_to\": \"" + odd + "\"}}]}");
                bulkWithoutFailures(bulk(even, "split-to-" + odd, 50));
                assertDocs(even, IntStream.range(0, 50).filter(i -> i % 2 == 0).boxed().toList());
                assertDocs(odd, IntStream.range(0, 50).filter(i -> i % 2 == 1).boxed().toList());
            }
        }
    }

    /** A document that a pipeline drops is taken out of the bulk, and the documents that are left of it are indexed. */
    public void testDroppedDocumentsAreLeftOut() {
        putJsonPipeline("drop-odd", "{\"processors\": [{\"enriching\": {\"drop_odd\": true}}]}");
        for (boolean batchIndexing : new boolean[] { true, false }) {
            String index = "dropping" + suffix(batchIndexing);
            createIndex(index, batchIndexing);
            bulkWithoutFailures(bulk(index, "drop-odd", 50));
            assertDocs(index, IntStream.range(0, 50).filter(i -> i % 2 == 0).boxed().toList());
        }
    }

    /** A bulk may hold documents that run a pipeline next to one that runs none. */
    public void testBulkWithADocumentWithoutAPipelineIsIndexed() {
        putJsonPipeline("enrich-mixed", "{\"processors\": [{\"enriching\": {}}]}");
        for (boolean batchIndexing : new boolean[] { true, false }) {
            String index = "mixed" + suffix(batchIndexing);
            createIndex(index, batchIndexing);
            BulkRequest bulk = bulk(index, "enrich-mixed", 10);
            bulk.add(
                new IndexRequest(index).id("plain")
                    .source(Map.of("name", "n100", "value", 100, "added", "doc-100", "ratio", 25f, "ingested", "2026-12-03T01:02:03.000Z"))
            );
            bulkWithoutFailures(bulk);
            List<Integer> values = new ArrayList<>(IntStream.range(0, 10).boxed().toList());
            values.add(100);
            assertDocs(index, values);
        }
    }
}
