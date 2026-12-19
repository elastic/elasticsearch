/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.bulk;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.search.join.ScoreMode;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.Build;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.get.GetRequest;
import org.elasticsearch.action.get.MultiGetItemResponse;
import org.elasticsearch.action.get.MultiGetRequest;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.replication.TransportReplicationAction;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.document.DocumentField;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.recycler.Recycler;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.PageCacheRecycler;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.escf.EscfEncoder;
import org.elasticsearch.escf.EscfRowBuffer;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.mapper.FieldMapper;
import org.elasticsearch.index.mapper.SeqNoFieldMapper;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.index.mapper.SourceFieldMapper;
import org.elasticsearch.index.mapper.extras.MapperExtrasPlugin;
import org.elasticsearch.index.mapper.flattened.FlattenedFieldMapper;
import org.elasticsearch.index.query.GeoBoundingBoxQueryBuilder;
import org.elasticsearch.index.query.GeoDistanceQueryBuilder;
import org.elasticsearch.index.query.InnerHitBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.indices.breaker.CircuitBreakerService;
import org.elasticsearch.indices.breaker.HierarchyCircuitBreakerService;
import org.elasticsearch.node.NodeMocksPlugin;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.aggregations.bucket.terms.Terms;
import org.elasticsearch.search.aggregations.bucket.terms.TermsAggregationBuilder;
import org.elasticsearch.search.sort.SortBuilders;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.search.vectors.KnnVectorQueryBuilder;
import org.elasticsearch.sourcebatch.SourceBatch;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.index.IndexVersionUtils;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.ClassRule;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.index.codec.vectors.VectorTestUtils.randomFloatVector;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 2, numClientNodes = 1)
public class BatchBulkIT extends ESIntegTestCase {

    @ClassRule
    public static TestRule snapshotBuildRule = (base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
            base.evaluate();
        }
    };

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true)
            .put(HierarchyCircuitBreakerService.REQUEST_CIRCUIT_BREAKER_TYPE_SETTING.getKey(), "memory")
            .build();
    }

    @SuppressWarnings("unchecked")
    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        // DataStreamsPlugin is needed by the pre-built-batch tests that target a data stream rather than a
        // concrete index. MapperExtrasPlugin registers match_only_text, used by testColumnarTextBatchMode.
        // MockTransportService holds shard requests in testBatchPagesComeFromTheNodeRecycler.
        return CollectionUtils.appendToCopyNoNullElements(
            super.nodePlugins(),
            DataStreamsPlugin.class,
            MapperExtrasPlugin.class,
            MockTransportService.TestPlugin.class
        );
    }

    // Tests of behaviour that depends on the index version set index.version.created.
    @Override
    protected boolean forbidPrivateIndexSettings() {
        return false;
    }

    /** Always installs {@link NodeMocksPlugin}, so every run checks for leaked and double-released pages. */
    @Override
    protected Collection<Class<? extends Plugin>> getMockPlugins() {
        Set<Class<? extends Plugin>> mocks = new LinkedHashSet<>(super.getMockPlugins());
        mocks.add(NodeMocksPlugin.class);
        return mocks;
    }

    private void createBatchIndex(String index, int shards, int replicas) throws IOException {
        createBatchIndex(index, shards, replicas, true);
    }

    private void createBatchIndex(String index, int shards, int replicas, boolean batchIndexing) throws IOException {
        XContentBuilder mapping = getMapping();
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", shards)
                        .put("index.number_of_replicas", replicas)
                        .put("index.mapping.source.mode", "synthetic")
                        .put(IndexSettings.BATCH_INDEXING.getKey(), batchIndexing)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);
    }

    private static XContentBuilder getMapping() throws IOException {
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            // Wrap everything in _doc
            mapping.startObject("_doc");
            {
                mapping.startObject("_source");
                mapping.field("mode", "synthetic");
                mapping.endObject();

                // Set Dynamic Mapping to Strict
                mapping.field("dynamic", "strict");

                // Define Properties
                mapping.startObject("properties");
                {
                    mapping.startObject("name").field("type", "keyword").endObject();
                    mapping.startObject("value").field("type", "long").endObject();
                    mapping.startObject("message").field("type", "text").field("store", true).endObject();
                }
                mapping.endObject();
            }
            mapping.endObject(); // end _doc
        }
        mapping.endObject();
        return mapping;
    }

    private String findCoordinatingNode() {
        for (String nodeName : internalCluster().getNodeNames()) {
            if (internalCluster().clusterService(nodeName).localNode().canContainData() == false
                && internalCluster().clusterService(nodeName).localNode().isMasterNode() == false) {
                return nodeName;
            }
        }
        return internalCluster().getNodeNames()[internalCluster().getNodeNames().length - 1];
    }

    public void testColumnarKeywordBatchMode() throws IOException {
        String index = "test-columnar-keywords";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("host").field("type", "keyword").endObject();
                    mapping.startObject("service").field("type", "keyword").endObject();
                    mapping.startObject("env").field("type", "keyword").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        int numDocs = randomIntBetween(20, 100);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source(XContentType.JSON, "host", "host-" + (i % 5), "service", "svc-" + (i % 3), "env", "prod")
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Spot-check a specific doc by id.
        var getResponse = client().get(new org.elasticsearch.action.get.GetRequest(index).id("doc-0")).actionGet();
        assertTrue(getResponse.isExists());
    }

    /**
     * {@code columnar_stored} source used to push every batch back onto the sequential path, because the whole-document
     * {@code _source} blob could only be built from a parsed document. The batch must now be indexed as a batch and the
     * source rebuilt from the mapped columns must read back from a get.
     */
    public void testColumnarStoredSourceBatchMode() throws IOException {
        String index = "test-columnar-stored-source";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("host").field("type", "keyword").endObject();
                    mapping.startObject("service").field("type", "keyword").endObject();
                    mapping.startObject("count").field("type", "long").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), SourceFieldMapper.Mode.COLUMNAR_STORED.toString())
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        int numDocs = randomIntBetween(20, 100);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source(XContentType.JSON, "host", "host-" + (i % 5), "service", "svc-" + (i % 3), "count", i)
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        for (int i = 0; i < numDocs; i++) {
            var getResponse = client().get(new GetRequest(index).id("doc-" + i).realtime(false)).actionGet();
            assertTrue(getResponse.isExists());
            assertThat(getResponse.getSourceAsMap(), equalTo(Map.of("host", "host-" + (i % 5), "service", "svc-" + (i % 3), "count", i)));
        }
    }

    public void testKeywordWithMultiField() throws IOException {
        String index = "test-columnar-keyword-subfield";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("host");
                    mapping.field("type", "keyword");
                    mapping.startObject("fields");
                    mapping.startObject("raw").field("type", "keyword").field("ignore_above", 256).endObject();
                    mapping.endObject();
                    mapping.endObject();
                    mapping.startObject("service").field("type", "keyword").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        int counter = 0;
        int numDocs = randomIntBetween(20, 100);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            int suffix = i % 5;
            if (suffix == 0) {
                counter++;
            }
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source(XContentType.JSON, "host", "host-" + suffix, "service", "svc-" + (i % 3))
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }
        long host0 = counter;

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // The parent field must be searchable via its own column.
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.termQuery("host", "host-0")).setSize(0).setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getTotalHits().value(), equalTo(host0));
            }
        );

        // The sub-field must have been indexed with identical values and return the same count.
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.termQuery("host.raw", "host-0")).setSize(0).setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getTotalHits().value(), equalTo(host0));
            }
        );
    }

    public void testColumnarTextBatchMode() throws IOException {
        String fieldType = randomFrom("text", "match_only_text");
        String index = "test-columnar-" + fieldType;

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("message").field("type", fieldType).endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        int numDocs = randomIntBetween(20, 100);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source(XContentType.JSON, "message", "hello world " + i)
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // The terms column built by the batch path must be searchable via match.
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchQuery("message", "hello")).setSize(0).setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
            }
        );

        // Spot-check a specific doc by id.
        var getResponse = client().get(new org.elasticsearch.action.get.GetRequest(index).id("doc-0")).actionGet();
        assertTrue(getResponse.isExists());
    }

    public void testColumnarScaledFloatBatchMode() throws IOException {
        final String index = "test-columnar-scaled-float";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("host").field("type", "keyword").endObject();
                    mapping.startObject("cpu_pct").field("type", "scaled_float").field("scaling_factor", 1000).endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        // One shard, so that the whole bulk is one batch that has both integer and floating-point literals.
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        final String coordinatingNode = findCoordinatingNode();

        // Metric data typically has 0 in some documents and 0.25 in others, which makes the batch's source column a union.
        final int numDocs = randomIntBetween(30, 100);
        final Number[] sent = new Number[numDocs];
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            sent[i] = switch (i % 4) {
                case 0 -> Integer.valueOf(randomIntBetween(0, 4));
                case 1, 3 -> Double.valueOf(randomIntBetween(1, 3999) / 1000.0);
                case 2 -> null;
                default -> throw new AssertionError("unreachable");
            };
            final IndexRequest indexRequest = new IndexRequest(index).id("doc-" + i).opType(DocWriteRequest.OpType.CREATE);
            if (sent[i] == null) {
                // The field is absent. An explicit null stays on the row path.
                indexRequest.source(XContentType.JSON, "host", "host-" + (i % 5));
            } else {
                indexRequest.source(XContentType.JSON, "host", "host-" + (i % 5), "cpu_pct", sent[i]);
            }
            bulkRequest.add(indexRequest);
        }

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            // A chunk the mappers refuse is logged and re-indexed by the row path, which would hide a broken batch path.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no batch mapping fallback",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed*"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(numDocs).addDocValueField("cpu_pct"),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getHits().length, equalTo(numDocs));
                for (SearchHit hit : searchResponse.getHits().getHits()) {
                    final Number expected = sent[Integer.parseInt(hit.getId().substring("doc-".length()))];
                    final var field = hit.field("cpu_pct");
                    if (expected == null) {
                        assertTrue(hit.getId(), field == null || field.getValues().isEmpty());
                    } else {
                        assertNotNull(hit.getId(), field);
                        assertThat(hit.getId(), field.getValues().size(), equalTo(1));
                        assertEquals(hit.getId(), expected.doubleValue(), ((Number) field.getValue()).doubleValue(), 1e-9);
                    }
                }
            }
        );
    }

    public void testColumnarFieldOnlyInDocsOfOtherShard() {
        final String index = "test-columnar-field-on-other-shard";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                )
                .setMapping("""
                    {"dynamic":"strict","properties":{"host":{"type":"keyword"},"trusted":{"type":"boolean"}}}""")
        );
        ensureGreen(index);

        final String coordinatingNode = findCoordinatingNode();

        // Only the documents of shard 0 have the boolean field. The bulk has one schema for the two shards, so the batch of shard 1
        // has a column for the field, without a value in it.
        final IndexRouting indexRouting = IndexRouting.fromIndexMetadata(
            clusterService().state().metadata().getProject().getIndexSafe(resolveIndex(index))
        );
        final int minDocsPerShard = randomIntBetween(1, 20);
        final int[] docsPerShard = new int[2];
        final Map<String, Boolean> sent = new LinkedHashMap<>();
        final BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; docsPerShard[0] < minDocsPerShard || docsPerShard[1] < minDocsPerShard; i++) {
            final String id = "doc-" + i;
            final int shard = indexRouting.getShard(id, null);
            docsPerShard[shard]++;
            final IndexRequest indexRequest = new IndexRequest(index).id(id).opType(DocWriteRequest.OpType.CREATE);
            if (shard == 0) {
                sent.put(id, randomBoolean());
                indexRequest.source(XContentType.JSON, "host", "host-" + (i % 5), "trusted", sent.get(id));
            } else {
                sent.put(id, null);
                indexRequest.source(XContentType.JSON, "host", "host-" + (i % 5));
            }
            bulkRequest.add(indexRequest);
        }
        final int numDocs = sent.size();

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            for (int shard = 0; shard < 2; shard++) {
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "batch indexed on primary of shard " + shard,
                        ShardBatchIndexer.class.getName(),
                        Level.TRACE,
                        "batch indexed [" + docsPerShard[shard] + "] operations on primary shard [[" + index + "][" + shard + "]]"
                    )
                );
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "batch indexed on replica of shard " + shard,
                        ShardBatchIndexer.class.getName(),
                        Level.TRACE,
                        "batch indexed [" + docsPerShard[shard] + "] operations on replica shard [[" + index + "][" + shard + "]]"
                    )
                );
            }
            // Also covers the replicas, which map the batch again.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no batch mapping fallback",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed*"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(numDocs).addDocValueField("trusted"),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getHits().length, equalTo(numDocs));
                for (SearchHit hit : searchResponse.getHits().getHits()) {
                    final Boolean expected = sent.get(hit.getId());
                    final var field = hit.field("trusted");
                    if (expected == null) {
                        assertTrue(hit.getId(), field == null || field.getValues().isEmpty());
                    } else {
                        assertNotNull(hit.getId(), field);
                        assertThat(hit.getId(), field.getValues(), equalTo(List.of(expected)));
                    }
                }
            }
        );
    }

    /**
     * A {@code vectordb_columnar} index with a {@code dense_vector} field is indexed through the batch path, not only accepted by it
     * and then sent down the row path, and the vectors it indexes are searchable, whether they are sent as arrays of numbers, as
     * base64-encoded strings or as a mix of both.
     */
    public void testVectordbColumnarDenseVectorBatchMode() throws IOException {
        final String index = "test-vectordb-columnar";
        final int dims = 8;

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("title").field("type", "text").endObject();
                    mapping.startObject("vector").field("type", "dense_vector").field("dims", dims);
                    // cosine, the default similarity, also writes the ._magnitude doc values of normalized vectors
                    String similarity = randomFrom("l2_norm", "cosine", null);
                    if (similarity != null) {
                        mapping.field("similarity", similarity);
                    }
                    mapping.field("element_type", randomFrom("float", "bfloat16"));
                    mapping.endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.VECTORDB_COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        // Vectors are sent as arrays of numbers, as base64-encoded strings (a documented input format of dense_vector), or as a mix
        // of both, which makes the batch's source column a union.
        final int encoding = randomIntBetween(0, 2);
        int numDocs = randomIntBetween(20, 100);
        float[][] vectors = new float[numDocs][];
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            vectors[i] = randomFloatVector(dims);
            final boolean base64 = encoding == 1 || (encoding == 2 && randomBoolean());
            final Object vector;
            if (base64) {
                // The base64 format holds the float elements in big-endian order, which is the default order of a ByteBuffer.
                ByteBuffer encoded = ByteBuffer.allocate(dims * Float.BYTES);
                for (float value : vectors[i]) {
                    encoded.putFloat(value);
                }
                vector = Base64.getEncoder().encodeToString(encoded.array());
            } else {
                vector = vectors[i];
            }
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source(XContentType.JSON, "title", "title " + i, "vector", vector)
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            // A chunk the mappers refuse is logged and re-indexed by the row path, which would hide a broken batch path.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no batch mapping fallback",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed*"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Every document must be its own nearest neighbour: its vector was indexed by the batch path.
        int target = randomIntBetween(0, numDocs - 1);
        assertResponse(
            prepareSearch(index).setQuery(new KnnVectorQueryBuilder("vector", vectors[target], 1, numDocs, null, null, null)).setSize(1),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getHits().length, equalTo(1));
                assertThat(searchResponse.getHits().getAt(0).getId(), equalTo("doc-" + target));
            }
        );
    }

    /**
     * A number field that receives integer literals, floating-point literals and nulls in one batch has a union source column. The
     * batch must still be indexed by the batch path, not re-indexed by the row path, and the values must read back as the row path
     * would index them.
     */
    public void testColumnarNumberFieldWithMixedIntegerAndFloatingPointValues() throws IOException {
        final String index = "test-columnar-mixed-number";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("host").field("type", "keyword").endObject();
                    mapping.startObject("cpu_usage").field("type", randomFrom("float", "double", "long", "half_float")).endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        // One shard, so that the whole bulk is a single batch with both kinds of values.
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        final String coordinatingNode = findCoordinatingNode();

        // Whole values keep the field's value the same for every number type, so that the expected value does not depend on the type.
        final int numDocs = randomIntBetween(30, 100);
        final Number[] sent = new Number[numDocs];
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            sent[i] = switch (i % 4) {
                case 0 -> Integer.valueOf(randomIntBetween(0, 100));
                case 1 -> Double.valueOf(randomIntBetween(0, 100));
                case 2 -> null;
                case 3 -> Integer.valueOf(randomIntBetween(0, 100));
                default -> throw new AssertionError("unreachable");
            };
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source(XContentType.JSON, "host", "host-" + (i % 5), "cpu_usage", sent[i])
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            // A chunk the mappers refuse is logged and re-indexed by the row path, which would hide a broken batch path.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no batch mapping fallback",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed*"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(numDocs).addDocValueField("cpu_usage"),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getHits().length, equalTo(numDocs));
                for (SearchHit hit : searchResponse.getHits().getHits()) {
                    final Number expected = sent[Integer.parseInt(hit.getId().substring("doc-".length()))];
                    final DocumentField field = hit.field("cpu_usage");
                    if (expected == null) {
                        assertTrue(hit.getId(), field == null || field.getValues().isEmpty());
                    } else {
                        assertNotNull(hit.getId(), field);
                        assertThat(hit.getId(), field.getValues().size(), equalTo(1));
                        assertEquals(hit.getId(), expected.doubleValue(), ((Number) field.getValue()).doubleValue(), 0.0);
                    }
                }
            }
        );
    }

    public void testBulkIndexingViaBatchMode() throws IOException {
        String index = "test-batch";
        createBatchIndex(index, 2, 1);
        String coordinatingNode = findCoordinatingNode();

        int numDocs = randomIntBetween(20, 100);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest indexRequest = new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                .source(Map.of("name", "doc-" + i, "value", i, "message", "hello world " + i));
            bulkRequest.add(indexRequest);
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(numDocs));

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // the batch listener hooks must feed the indexing stats exactly like the sequential path
        var statsResponse = indicesAdmin().prepareStats(index).clear().setIndexing(true).get();
        var primaryStats = statsResponse.getPrimaries().getIndexing().getTotal();
        assertThat(primaryStats.getIndexCount(), equalTo((long) numDocs));
        assertThat(primaryStats.getIndexCurrent(), equalTo(0L));
        assertThat(primaryStats.getIndexFailedCount(), equalTo(0L));
        // replicas take the batch path too: 1 replica per shard doubles the total
        assertThat(statsResponse.getTotal().getIndexing().getTotal().getIndexCount(), equalTo(numDocs * 2L));
    }

    /**
     * Per-index opt-in: in one bulk, only the index with {@code index.batch_indexing} enabled gets a batch on its shard requests, while
     * the disabled index is indexed from inline source. Both must be fully indexed, with replicas, and no pages may leak.
     */
    public void testMixedBulkBatchesOnlyEnabledIndex() throws Exception {
        String enabledIndex = "test-batch-enabled";
        String disabledIndex = "test-batch-disabled";
        createBatchIndex(enabledIndex, 2, 1, true);
        createBatchIndex(disabledIndex, 2, 1, false);
        String coordinatingNode = findCoordinatingNode();

        Set<String> indicesWithBatch = ConcurrentCollections.newConcurrentSet();
        Set<String> indicesWithoutBatch = ConcurrentCollections.newConcurrentSet();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    // the primary action receives the request wrapped for its target allocation id
                    BulkShardRequest shardRequest = (BulkShardRequest) ((TransportReplicationAction.ConcreteShardRequest<?>) request)
                        .getRequest();
                    (shardRequest.getBulkShardBatch() != null ? indicesWithBatch : indicesWithoutBatch).add(
                        shardRequest.shardId().getIndexName()
                    );
                    handler.messageReceived(request, channel, task);
                });
        }
        int docsPerIndex = randomIntBetween(10, 50);
        try {
            BulkRequestBuilder bulk = client(coordinatingNode).prepareBulk();
            for (int i = 0; i < docsPerIndex; i++) {
                for (String index : List.of(enabledIndex, disabledIndex)) {
                    bulk.add(
                        new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                            .source(Map.of("name", "doc-" + i, "value", i, "message", "hello world " + i))
                    );
                }
            }
            assertNoFailures(bulk.get());
        } finally {
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }

        assertThat(indicesWithBatch, equalTo(Set.of(enabledIndex)));
        assertThat(indicesWithoutBatch, equalTo(Set.of(disabledIndex)));
        refresh(enabledIndex, disabledIndex);
        for (String index : List.of(enabledIndex, disabledIndex)) {
            assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), response -> {
                assertNoFailures(response);
                assertThat(response.getHits().getTotalHits().value(), equalTo((long) docsPerIndex));
            });
        }
    }

    public void testBatchCountsTowardsPrimaryIndexingPressure() throws Exception {
        String index = randomIndexName();
        createBatchIndex(index, 1, 0);
        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(50, 100);

        AtomicReference<String> primaryNode = new AtomicReference<>();
        AtomicBoolean hasBatch = new AtomicBoolean();
        AtomicLong expectedBytes = new AtomicLong();
        AtomicLong chargedBytes = new AtomicLong();
        String[] nodes = internalCluster().getNodeNames();
        for (String node : nodes) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    BulkShardRequest shardRequest = (BulkShardRequest) ((TransportReplicationAction.ConcreteShardRequest<?>) request)
                        .getRequest();
                    BulkShardBatch shardBatch = shardRequest.getBulkShardBatch();
                    primaryNode.set(node);
                    hasBatch.set(shardBatch != null);
                    // this is not future-proof
                    // to extract exact bytes from batch we need to know how BulkShardRequest computes all bytes
                    // if we don't measure exact bytes test cannot guaranty that batch bytes are counted
                    long bytes = RamUsageEstimator.shallowSizeOfInstance(BulkShardRequest.class) + internalCluster().getInstance(
                        ThreadPool.class,
                        node
                    ).getThreadContext().estimatedRequestContextBytes();
                    if (shardBatch != null) {
                        bytes += shardBatch.getBatch().ramBytesUsed();
                    }
                    for (BulkItemRequest item : shardRequest.items()) {
                        bytes += item.ramBytesUsed();
                    }
                    expectedBytes.set(bytes);
                    chargedBytes.set(internalCluster().getInstance(IndexingPressure.class, node).stats().getCurrentPrimaryBytes());
                    handler.messageReceived(request, channel, task);
                });
        }
        try {
            for (String node : nodes) {
                assertThat(internalCluster().getInstance(IndexingPressure.class, node).stats().getCurrentPrimaryBytes(), equalTo(0L));
            }
            BulkRequestBuilder bulk = client(coordinatingNode).prepareBulk();
            for (int i = 0; i < numDocs; i++) {
                bulk.add(
                    new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                        .source(Map.of("name", "doc-" + i, "value", i, "message", "hello world " + i))
                );
            }
            assertNoFailures(bulk.get());

            assertThat(primaryNode.get(), not(equalTo(coordinatingNode)));
            assertTrue(hasBatch.get());
            assertThat(chargedBytes.get(), equalTo(expectedBytes.get()));
            for (String node : nodes) {
                IndexingPressure pressure = internalCluster().getInstance(IndexingPressure.class, node);
                assertBusy(() -> assertThat(pressure.stats().getCurrentCombinedCoordinatingAndPrimaryBytes(), equalTo(0L)));
                assertThat(pressure.stats().getCurrentPrimaryBytes(), equalTo(0L));
            }
        } finally {
            for (String node : nodes) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
    }

    /**
     * Batch pages come from the coordinating node's recycler. The mock recycler installed by {@link NodeMocksPlugin} charges each page
     * to the request breaker, so the breaker rises while the shard requests are held and drops back once the bulk completes. The
     * production recycler does not charge a breaker. The same bulk is first sent with batch indexing off as a control, so anything
     * else that charges the request breaker during the held window cancels out instead of satisfying the assertion on its own.
     */
    public void testBatchPagesComeFromTheNodeRecycler() throws Exception {
        String index = randomIndexName();
        createBatchIndex(index, 2, 0);
        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(20, 100);

        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false));
        long rowPathDelta;
        try {
            rowPathDelta = requestBreakerDeltaWhileShardRequestsHeld(coordinatingNode, index, numDocs);
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
        long batchPathDelta = requestBreakerDeltaWhileShardRequestsHeld(coordinatingNode, index, numDocs);

        // Both runs must charge the breaker the same way apart from the batch pages. If the request breaker starts charging something
        // that varies between two otherwise identical bulks, this comparison flakes rather than going vacuous.
        assertThat(batchPathDelta, greaterThanOrEqualTo(rowPathDelta + PageCacheRecycler.BYTE_PAGE_SIZE));
    }

    private long requestBreakerDeltaWhileShardRequestsHeld(String coordinatingNode, String index, int numDocs) throws Exception {
        CircuitBreaker requestBreaker = awaitRequestBreakerIdle(coordinatingNode);
        long baseline = 0L;

        CountDownLatch shardRequestArrived = new CountDownLatch(1);
        CountDownLatch releaseShardRequests = new CountDownLatch(1);
        String[] nodes = internalCluster().getNodeNames();
        for (String node : nodes) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    shardRequestArrived.countDown();
                    safeAwait(releaseShardRequests);
                    handler.messageReceived(request, channel, task);
                });
        }
        try {
            BulkRequestBuilder bulk = client(coordinatingNode).prepareBulk();
            for (int i = 0; i < numDocs; i++) {
                bulk.add(
                    new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                        .source(Map.of("name", "doc-" + i, "value", i, "message", "hello world " + i))
                );
            }
            ActionFuture<BulkResponse> response = bulk.execute();
            safeAwait(shardRequestArrived);
            long delta = requestBreaker.getUsed() - baseline;

            releaseShardRequests.countDown();
            assertNoFailures(safeGet(response));
            assertBusy(() -> assertThat(requestBreaker.getUsed(), lessThanOrEqualTo(baseline)));
            return delta;
        } finally {
            releaseShardRequests.countDown();
            for (String node : nodes) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
    }

    public void testPreBuiltBatchPagesReleasedOnSuccess() throws Exception {
        String index = randomIndexName();
        createBatchIndex(index, randomIntBetween(1, 3), 0);
        String coordinatingNode = findCoordinatingNode();
        CircuitBreaker requestBreaker = awaitRequestBreakerIdle(coordinatingNode);
        int numDocs = randomIntBetween(10, 40);

        BulkRequest bulkRequest = preBuiltBatchBulkRequestFromNodeRecycler(coordinatingNode, index, numDocs, null);
        assertThat(requestBreaker.getUsed(), greaterThan(0L));

        assertNoFailures(safeGet(client(coordinatingNode).bulk(bulkRequest)));
        assertBusy(() -> assertThat(requestBreaker.getUsed(), equalTo(0L)));

        refresh(index);
        assertResponse(prepareSearch(index).setTrackTotalHits(true), response -> {
            assertNoFailures(response);
            assertThat(response.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });
    }

    public void testPreBuiltBatchPagesReleasedWhenRejectedBeforeRouting() throws Exception {
        String index = randomIndexName();
        createBatchIndex(index, randomIntBetween(1, 3), 0);
        String pipeline = "prebuilt-batch-noop-pipeline";
        putJsonPipeline(pipeline, "{\"processors\": []}");
        String coordinatingNode = findCoordinatingNode();
        CircuitBreaker requestBreaker = awaitRequestBreakerIdle(coordinatingNode);
        int numDocs = randomIntBetween(10, 40);

        BulkRequest withPipeline = preBuiltBatchBulkRequestFromNodeRecycler(coordinatingNode, index, numDocs, pipeline);
        assertThat(requestBreaker.getUsed(), greaterThan(0L));
        var pipelineRejection = safeAwaitFailure(
            IllegalArgumentException.class,
            BulkResponse.class,
            l -> client(coordinatingNode).bulk(withPipeline, l)
        );
        assertThat(pipelineRejection.getMessage(), containsString("cannot run ingest pipelines"));
        assertBusy(() -> assertThat(requestBreaker.getUsed(), equalTo(0L)));
    }

    /**
     * A bulk whose batch was built while {@code indices.batch_indexing} was on is not failed when the setting is turned off before the
     * bulk is routed: the shards index its rows one document at a time, and the pages of the batch are released.
     */
    public void testPreBuiltBatchIsIndexedWhenSettingIsTurnedOffAfterItWasBuilt() throws Exception {
        String index = randomIndexName();
        createBatchIndex(index, randomIntBetween(1, 3), 0);
        String coordinatingNode = findCoordinatingNode();
        CircuitBreaker requestBreaker = awaitRequestBreakerIdle(coordinatingNode);
        int numDocs = randomIntBetween(10, 40);

        BulkRequest bulkRequest = preBuiltBatchBulkRequestFromNodeRecycler(coordinatingNode, index, numDocs, null);
        assertThat(requestBreaker.getUsed(), greaterThan(0L));
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false));
        try {
            assertNoFailures(safeGet(client(coordinatingNode).bulk(bulkRequest)));
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
        assertBusy(() -> assertThat(requestBreaker.getUsed(), equalTo(0L)));

        refresh(index);
        assertResponse(prepareSearch(index).setTrackTotalHits(true), response -> {
            assertNoFailures(response);
            assertThat(response.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });
    }

    private CircuitBreaker awaitRequestBreakerIdle(String node) throws Exception {
        CircuitBreaker requestBreaker = internalCluster().getInstance(CircuitBreakerService.class, node).getBreaker(CircuitBreaker.REQUEST);
        assertBusy(() -> assertThat(requestBreaker.getUsed(), equalTo(0L)));
        return requestBreaker;
    }

    private BulkRequest preBuiltBatchBulkRequestFromNodeRecycler(String node, String index, int numDocs, @Nullable String pipeline)
        throws IOException {
        Recycler<BytesRef> recycler = internalCluster().getInstance(BigArrays.class, node).bytesRefRecycler();
        SourceBatch batch;
        try (EscfEncoder encoder = new EscfEncoder(recycler)) {
            for (int i = 0; i < numDocs; i++) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("name", "name-" + i);
                doc.field("value", (long) i);
                doc.endObject();
                encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON);
                encoder.commitScratchTo(0);
            }
            batch = encoder.buildPartition(0);
        }
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest ir = new IndexRequest(index).id("doc-" + i).opType(DocWriteRequest.OpType.INDEX).setPipeline(pipeline);
            ir.indexSource().setSourceRow(batch, i, XContentType.JSON);
            bulkRequest.add(ir);
        }
        bulkRequest.setPreBuiltBatches(Map.of(index, batch));
        return bulkRequest;
    }

    public void testBatchModeWithVersionConflicts() throws IOException {
        String index = "test-batch-version-conflict";
        createBatchIndex(index, 1, 0);
        String coordinatingNode = findCoordinatingNode();

        int numDocs = randomIntBetween(5, 20);
        BulkRequest firstBulk = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            firstBulk.add(
                new IndexRequest(index).id("doc-" + i)
                    .opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "doc-" + i, "value", i, "message", "hello world " + i))
            );
        }
        assertNoFailures(client(coordinatingNode).bulk(firstBulk).actionGet());

        // re-creating the same ids fails every item with a version conflict, through the batch path
        BulkRequest conflictingBulk = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            conflictingBulk.add(
                new IndexRequest(index).id("doc-" + i)
                    .opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "doc-" + i, "value", i, "message", "hello again " + i))
            );
        }
        BulkResponse conflictingResponse = client(coordinatingNode).bulk(conflictingBulk).actionGet();
        assertTrue(conflictingResponse.hasFailures());
        for (BulkItemResponse item : conflictingResponse.getItems()) {
            assertTrue(item.isFailed());
            assertThat(item.getFailure().getStatus(), equalTo(RestStatus.CONFLICT));
        }

        // failures must be recorded by the batch listener hooks: failed and version-conflict
        // counts match the conflicting docs, and index_current returns to zero
        var statsResponse = indicesAdmin().prepareStats(index).clear().setIndexing(true).get();
        var primaryStats = statsResponse.getPrimaries().getIndexing().getTotal();
        assertThat(primaryStats.getIndexCount(), equalTo((long) numDocs));
        assertThat(primaryStats.getIndexFailedCount(), equalTo((long) numDocs));
        assertThat(primaryStats.getIndexFailedDueToVersionConflictCount(), equalTo((long) numDocs));
        assertThat(primaryStats.getIndexCurrent(), equalTo(0L));
    }

    public void testColumnarBulkWithVersionConflict() throws IOException {
        final String index = "test-columnar-conflict-then-success";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                )
                .setMapping("ints", "type=integer")
        );
        ensureGreen(index);

        final List<List<String>> idSequences = List.of(
            List.of("a", "a"),
            List.of("a", "b", "a"),
            List.of("a", "b", "b"),
            List.of("a", "a", "b"),
            List.of("a", "b", "a", "c"),
            List.of("a", "a", "b", "c"),
            List.of("a", "a", "a", "b")
        );
        // Each id sequence is a bulk. The ids carry the number of the sequence so that the bulks do not interact.
        final List<List<String>> bulks = new ArrayList<>();
        for (int sequence = 0; sequence < idSequences.size(); sequence++) {
            final String prefix = sequence + "-";
            bulks.add(idSequences.get(sequence).stream().map(id -> prefix + id).toList());
        }

        final String coordinatingNode = findCoordinatingNode();
        final Set<String> expectedIds = new LinkedHashSet<>();
        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try {
            for (List<String> ids : bulks) {
                BulkRequest bulkRequest = new BulkRequest();
                for (String id : ids) {
                    bulkRequest.add(
                        new IndexRequest(index).id(id).opType(DocWriteRequest.OpType.CREATE).source(XContentType.JSON, "ints", 1)
                    );
                }

                final BulkResponse bulkResponse;
                try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
                    mockLog.addExpectation(
                        new MockLog.SeenEventExpectation(
                            "batch indexed on primary",
                            ShardBatchIndexer.class.getName(),
                            Level.TRACE,
                            "batch indexed * operations on primary shard *"
                        )
                    );
                    bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
                    mockLog.assertAllExpectationsMatched();
                }

                final BulkItemResponse[] items = bulkResponse.getItems();
                assertThat(items.length, equalTo(ids.size()));
                for (int i = 0; i < items.length; i++) {
                    if (expectedIds.add(ids.get(i))) {
                        assertFalse(ids + " item " + i, items[i].isFailed());
                        assertThat(ids + " item " + i, items[i].status(), equalTo(RestStatus.CREATED));
                    } else {
                        assertTrue(ids + " item " + i, items[i].isFailed());
                        assertThat(ids + " item " + i, items[i].status(), equalTo(RestStatus.CONFLICT));
                    }
                }

                refresh(index);
                assertResponse(
                    prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true),
                    searchResponse -> assertThat(
                        "documents after the bulk " + ids,
                        searchResponse.getHits().getTotalHits().value(),
                        equalTo((long) expectedIds.size())
                    )
                );
            }
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        // Fetching a document without an _id used to fail an assertion, which is fatal for the node.
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                .setSize(expectedIds.size())
                .seqNoAndPrimaryTerm(true)
                .setVersion(true),
            searchResponse -> {
                final Set<String> fetchedIds = new LinkedHashSet<>();
                for (SearchHit hit : searchResponse.getHits().getHits()) {
                    fetchedIds.add(hit.getId());
                    assertThat(hit.getId(), hit.getSeqNo(), greaterThanOrEqualTo(0L));
                }
                assertThat(fetchedIds, equalTo(expectedIds));
            }
        );
    }

    /**
     * A pre-built batch can carry raw binary values, which a JSON source cannot, and they are indexed as a batch.
     */
    public void testRawBinaryBatchMode() throws IOException {
        String index = "test-columnar-binary";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", randomIntBetween(1, 3))
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                )
                .setMapping("""
                    {"dynamic":"strict","properties":{"blob":{"type":"binary","multi_value":false}}}""")
        );
        ensureGreen(index);
        String coordinatingNode = findCoordinatingNode();

        int numDocs = randomIntBetween(10, 40);
        byte[][] values = new byte[numDocs][];
        Recycler<BytesRef> recycler = internalCluster().getInstance(BigArrays.class, coordinatingNode).bytesRefRecycler();
        SourceBatch batch;
        try (EscfBatchBuilder builder = new EscfBatchBuilder(recycler)) {
            for (int i = 0; i < numDocs; i++) {
                values[i] = randomByteArrayOfLength(between(1, 256));
                EscfRowBuffer row = builder.beginRow();
                row.binaryField("blob", new BytesRef(values[i]));
                row.finishRow();
                builder.commit(0);
            }
            batch = builder.buildPartition(0);
        }
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest request = new IndexRequest(index).id("doc-" + i).opType(DocWriteRequest.OpType.CREATE);
            request.indexSource().setSourceRow(batch, i, XContentType.JSON);
            bulkRequest.add(request);
        }
        bulkRequest.setPreBuiltBatches(Map.of(index, batch));

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            assertNoFailures(client(coordinatingNode).bulk(bulkRequest).actionGet());
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);
        for (int i = 0; i < numDocs; i++) {
            var getResponse = client().prepareGet(index, "doc-" + i).get();
            assertTrue(getResponse.isExists());
            assertThat(getResponse.getSourceAsMap().get("blob"), equalTo(Base64.getEncoder().encodeToString(values[i])));
        }
    }

    public void testSyntheticSourceReconstruction() throws IOException {
        String index = "test-batch-synthetic";
        createBatchIndex(index, 1, 0);
        String coordinatingNode = findCoordinatingNode();

        logger.info(
            "ACTUAL MAPPING: {}",
            client().admin().indices().prepareGetMappings(TimeValue.MAX_VALUE, index).get().getMappings().get(index).source().toString()
        );

        int numDocs = 20;
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).id("id-" + i)
                    .opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "synth-" + i, "value", i, "message", "synthetic source test " + i))
            );
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);

        refresh(index);

        // Fetch all docs sorted by value and verify synthetic source is reconstructed correctly
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                .setSize(numDocs)
                .addSort("value", SortOrder.ASC)
                .setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
                SearchHit[] hits = searchResponse.getHits().getHits();
                for (int i = 0; i < numDocs; i++) {
                    Map<String, Object> source = hits[i].getSourceAsMap();
                    logger.info("Doc {}: hasSource={}, source={}", i, hits[i].hasSource(), source);
                    assertThat("name mismatch at doc " + i, source.get("name"), equalTo("synth-" + i));
                    assertThat("value mismatch at doc " + i, source.get("value"), equalTo(i));
                    assertThat("message mismatch at doc " + i, source.get("message"), equalTo("synthetic source test " + i));
                }
            }
        );

        // Also verify via GET by id
        var getResponse = client().get(new org.elasticsearch.action.get.GetRequest(index).id("id-5")).actionGet();
        assertTrue(getResponse.isExists());
        assertThat(getResponse.getSourceAsMap().get("name"), equalTo("synth-5"));
        assertThat(getResponse.getSourceAsMap().get("value"), equalTo(5));
        assertThat(getResponse.getSourceAsMap().get("message"), equalTo("synthetic source test 5"));
    }

    public void testMultipleBulkRequests() throws IOException {
        String index = "test-multi-batch";
        createBatchIndex(index, 2, 1);
        String coordinatingNode = findCoordinatingNode();

        int totalDocs = 0;
        int numBulks = randomIntBetween(3, 6);
        for (int b = 0; b < numBulks; b++) {
            int numDocs = randomIntBetween(10, 50);
            BulkRequest bulkRequest = new BulkRequest();
            for (int i = 0; i < numDocs; i++) {
                IndexRequest indexRequest = new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "bulk" + b + "-doc-" + i, "value", totalDocs + i, "message", "batch " + b));
                bulkRequest.add(indexRequest);
            }

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));
            totalDocs += numDocs;
        }

        refresh(index);

        int expectedTotal = totalDocs;
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) expectedTotal));
        });
    }

    public void testBulkWithExplicitIds() throws IOException {
        String index = "test-batch-ids";
        createBatchIndex(index, 2, 1);
        String coordinatingNode = findCoordinatingNode();

        int numDocs = randomIntBetween(20, 80);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest indexRequest = new IndexRequest(index).id("doc-" + i)
                .opType(DocWriteRequest.OpType.CREATE)
                .source(Map.of("name", "explicit-" + i, "value", i, "message", "explicit id test"));
            bulkRequest.add(indexRequest);
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Verify specific document is retrievable by id
        var getResponse = client().get(new org.elasticsearch.action.get.GetRequest(index).id("doc-0")).actionGet();
        assertTrue(getResponse.isExists());
        assertThat(getResponse.getSourceAsMap().get("name"), equalTo("explicit-0"));
    }

    public void testTrailingContentAfterObjectRejectedInBatchMode() throws IOException {
        String index = "test-batch-trailing";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping("""
                    {"dynamic":"strict","properties":{"name":{"type":"keyword"},"value":{"type":"long"}}}""")
        );
        ensureGreen(index);
        String coordinatingNode = findCoordinatingNode();

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            assertNoFailures(client(coordinatingNode).bulk(trailingContentBulk(index, null)).actionGet());
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        String malformed = "{\"name\":\"first\",\"value\":1}{\"name\":\"second\",\"value\":2}";
        BulkResponse response = client(coordinatingNode).bulk(trailingContentBulk(index, malformed)).actionGet();
        BulkItemResponse[] items = response.getItems();
        for (int i = 0; i < items.length - 1; i++) {
            assertFalse(items[i].getFailureMessage(), items[i].isFailed());
        }
        BulkItemResponse last = items[items.length - 1];
        assertTrue("trailing content must be rejected, but got: " + last.getResponse(), last.isFailed());
        assertThat(last.getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(last.getFailure().getMessage(), containsString("extra data after parsing"));
    }

    private static BulkRequest trailingContentBulk(String index, String malformed) {
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < 3; i++) {
            bulkRequest.add(new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(Map.of("name", "ok-" + i, "value", i)));
        }
        if (malformed != null) {
            bulkRequest.add(new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(malformed, XContentType.JSON));
        }
        return bulkRequest;
    }

    public void testMalformedStringAfterAFloatVectorFailsOnlyThatItem() {
        String index = "test-batch-float-vector-malformed";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping("""
                    {"properties":{"v":{"type":"dense_vector","dims":16},"s":{"type":"keyword"}}}""")
        );
        ensureGreen(index);
        String vector = "[" + "0.5,".repeat(15) + "0.5]";
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < 5; i++) {
            String s = i == 2 ? "bad\\qescape" : "ok-" + i;
            bulkRequest.add(
                new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source("{\"v\":" + vector + ",\"s\":\"" + s + "\"}", XContentType.JSON)
            );
        }
        BulkItemResponse[] items = client(findCoordinatingNode()).bulk(bulkRequest).actionGet().getItems();
        for (int i = 0; i < items.length; i++) {
            assertEquals(items[i].getFailureMessage(), i == 2, items[i].isFailed());
        }
        assertThat(items[2].getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));
    }

    public void testDoubleOverflowInAnArrayFailsOnlyThatItem() {
        String index = "test-batch-double-overflow";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping("""
                    {"properties":{"f":{"type":"double"}}}""")
        );
        ensureGreen(index);
        BulkRequest bulkRequest = new BulkRequest();
        for (String f : List.of("[0.1,0.2]", "[1e309,0.1]")) {
            bulkRequest.add(new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source("{\"f\":" + f + "}", XContentType.JSON));
        }
        BulkItemResponse[] items = client(findCoordinatingNode()).bulk(bulkRequest).actionGet().getItems();
        assertFalse(items[0].getFailureMessage(), items[0].isFailed());
        assertTrue("[1e309,0.1] was indexed into a double field", items[1].isFailed());
        assertThat(items[1].getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));
        assertThat(items[1].getFailureMessage(), containsString("failed to parse field [f] of type [double]"));
    }

    public void testBatchModeWithParseFailures() throws IOException {
        String index = "test-batch-failures";
        createBatchIndex(index, 2, 1);
        String coordinatingNode = findCoordinatingNode();

        // With strict mappings, sending a document with an unknown field should fail
        BulkRequest bulkRequest = new BulkRequest();

        // Valid documents
        for (int i = 0; i < 5; i++) {
            bulkRequest.add(
                new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "valid-" + i, "value", i, "message", "valid doc"))
            );
        }

        // Invalid document (unknown field with strict mapping)
        bulkRequest.add(
            new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                .source("{\"name\": \"bad\", \"value\": 99, \"unknown_field\": \"oops\"}", XContentType.JSON)
        );

        // More valid documents
        for (int i = 5; i < 10; i++) {
            bulkRequest.add(
                new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "valid-" + i, "value", i, "message", "valid doc"))
            );
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertTrue(bulkResponse.hasFailures());

        // Count successes and failures
        int successes = 0;
        int failures = 0;
        for (BulkItemResponse item : bulkResponse.getItems()) {
            if (item.isFailed()) {
                failures++;
            } else {
                successes++;
            }
        }
        assertThat(successes, equalTo(10));
        assertThat(failures, equalTo(1));

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo(10L));
        });
    }

    public void testFallbackToItemByItemWithMixedOps() throws IOException {
        // When the bulk request contains deletes or updates, the batch path cannot be used
        // and it should fall back to the item-by-item path
        String index = "test-mixed-ops";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping(getMapping())
        );
        ensureGreen(index);
        String coordinatingNode = findCoordinatingNode();

        // First, index some documents
        int numDocs = 10;
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .opType(DocWriteRequest.OpType.INDEX)
                    .source(Map.of("name", "serial-" + i, "value", i, "message", "serial path"))
            );
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);

        // Now send a mixed bulk with indexes and deletes — this forces fallback to item-by-item
        BulkRequest mixedRequest = new BulkRequest();
        for (int i = 0; i < 5; i++) {
            mixedRequest.add(
                new IndexRequest(index).id("new-doc-" + i)
                    .opType(DocWriteRequest.OpType.INDEX)
                    .source(Map.of("name", "new-" + i, "value", 100 + i, "message", "new doc"))
            );
        }
        mixedRequest.add(new DeleteRequest(index, "doc-0"));
        mixedRequest.add(new DeleteRequest(index, "doc-1"));

        BulkResponse mixedResponse = client(coordinatingNode).bulk(mixedRequest).actionGet();
        assertNoFailures(mixedResponse);

        refresh(index);

        // 10 original - 2 deleted + 5 new = 13
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo(13L));
        });
    }

    public void testLargeBatchAcrossShards() throws IOException {
        String index = "test-large-batch";
        createBatchIndex(index, 3, 1);
        String coordinatingNode = findCoordinatingNode();

        int numDocs = randomIntBetween(200, 500);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "large-" + i, "value", i, "message", randomAlphaOfLength(50)))
            );
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(numDocs));

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Verify data integrity with a filtered search and source reconstruction
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.termQuery("name", "large-0")).setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getTotalHits().value(), equalTo(1L));
                Map<String, Object> sourceAsMap = searchResponse.getHits().getHits()[0].getSourceAsMap();
                assertThat(sourceAsMap.get("value"), equalTo(0));
                assertThat(sourceAsMap.get("name"), equalTo("large-0"));
            }
        );
    }

    public void testRealtimeGetFromTranslog() throws IOException {
        String index = "test-batch-realtime-get";
        createBatchIndex(index, 1, 0);
        String coordinatingNode = findCoordinatingNode();

        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < 5; i++) {
            bulkRequest.add(
                new IndexRequest(index).id("rtget-" + i)
                    .opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "realtime-" + i, "value", i, "message", "realtime get test"))
            );
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);

        // GET immediately after bulk index, before refresh — should read from translog
        var getResponse = client().get(new org.elasticsearch.action.get.GetRequest(index).id("rtget-2").realtime(true)).actionGet();
        assertTrue("Document should exist via realtime GET", getResponse.isExists());
        assertThat(getResponse.getSourceAsMap().get("name"), equalTo("realtime-2"));
        assertThat(getResponse.getSourceAsMap().get("value"), equalTo(2));
    }

    @SuppressWarnings("unchecked")
    public void testDynamicMappingsViaBatchMode() throws IOException {
        String index = "test-batch-dynamic";
        // Create index with dynamic:true (default)
        // Only map @timestamp — everything else needs dynamic mapping.
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("properties");
                {
                    mapping.startObject("@timestamp").field("type", "date").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.mapping.source.mode", "synthetic")
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        int docsPerBulk = 5;

        // First bulk: triggers dynamic mapping creation (serial path)
        BulkRequest firstBulk = new BulkRequest();
        for (int i = 0; i < docsPerBulk; i++) {
            firstBulk.add(new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(buildDynamicDoc(i)));
        }
        BulkResponse firstResponse = client(coordinatingNode).bulk(firstBulk).actionGet();
        assertNoFailures(firstResponse);
        assertThat(firstResponse.getItems().length, equalTo(docsPerBulk));

        // Verify key mappings exist after first bulk
        var mappingsResponse = client().admin().indices().prepareGetMappings(TimeValue.MAX_VALUE, index).get();
        Map<String, Object> mappingMap = mappingsResponse.getMappings().get(index).sourceAsMap();
        Map<String, Object> properties = (Map<String, Object>) mappingMap.get("properties");
        assertNotNull("kubernetes should be mapped", properties.get("kubernetes"));
        assertNotNull("event should be mapped", properties.get("event"));
        assertNotNull("@timestamp should be mapped", properties.get("@timestamp"));

        // Second bulk: mappings already established, so this uses batch mode
        BulkRequest secondBulk = new BulkRequest();
        for (int i = docsPerBulk; i < docsPerBulk * 2; i++) {
            secondBulk.add(new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(buildDynamicDoc(i)));
        }
        BulkResponse secondResponse = client(coordinatingNode).bulk(secondBulk).actionGet();
        assertNoFailures(secondResponse);
        assertThat(secondResponse.getItems().length, equalTo(docsPerBulk));

        refresh(index);

        int totalDocs = docsPerBulk * 2;

        // Verify correct count
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) totalDocs));
        });

        // Verify source reconstruction across both bulks
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                .setSize(totalDocs)
                .addSort("kubernetes.namespace.keyword", SortOrder.ASC)
                .setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                SearchHit[] hits = searchResponse.getHits().getHits();
                for (int i = 0; i < totalDocs; i++) {
                    Map<String, Object> source = hits[i].getSourceAsMap();
                    Map<String, Object> kubernetes = (Map<String, Object>) source.get("kubernetes");
                    assertThat("namespace mismatch at doc " + i, kubernetes.get("namespace"), equalTo("namespace" + i));
                    Map<String, Object> event = (Map<String, Object>) source.get("event");
                    assertThat("event.dataset mismatch at doc " + i, event.get("dataset"), equalTo("kubernetes.volume"));
                }
            }
        );
    }

    private XContentBuilder buildDynamicDoc(int i) throws IOException {
        XContentBuilder doc = JsonXContent.contentBuilder();
        doc.startObject();
        {
            doc.field("@timestamp", "2021-04-28T19:45:28.222Z");
            doc.startObject("kubernetes");
            {
                doc.field("namespace", "namespace" + i);
                doc.startObject("node");
                doc.field("name", "gke-apps-node-name-" + i);
                doc.endObject();
                doc.startObject("pod");
                doc.field("name", "pod-name-pod-name-" + i);
                doc.endObject();
                doc.startObject("volume");
                {
                    doc.field("name", "volume-" + i);
                    doc.startObject("fs");
                    {
                        doc.startObject("capacity");
                        doc.field("bytes", 7883960320L);
                        doc.endObject();
                        doc.startObject("used");
                        doc.field("bytes", 12288 + i);
                        doc.endObject();
                        doc.startObject("inodes");
                        doc.field("used", 9 + i);
                        doc.field("free", 1924786);
                        doc.field("count", 1924795);
                        doc.endObject();
                        doc.startObject("available");
                        doc.field("bytes", 7883948032L);
                        doc.endObject();
                    }
                    doc.endObject();
                }
                doc.endObject();
            }
            doc.endObject();
            doc.startObject("metricset");
            doc.field("name", "volume");
            doc.field("period", 10000);
            doc.endObject();
            doc.startObject("fields");
            doc.field("cluster", "elastic-apps");
            doc.endObject();
            doc.startObject("host");
            doc.field("name", "gke-apps-host-name" + i);
            doc.endObject();
            doc.startObject("agent");
            {
                doc.field("id", "agent-id-" + i);
                doc.field("version", "7.6.2");
                doc.field("type", "metricbeat");
                doc.field("ephemeral_id", "ephemeral-id-" + i);
                if (i > 0) {
                    doc.field("hostname", "gke-apps-host-name-" + i);
                }
            }
            doc.endObject();
            doc.startObject("ecs");
            doc.field("version", "1.4.0");
            doc.endObject();
            doc.startObject("service");
            doc.field("address", "service-address-" + i);
            doc.field("type", "kubernetes");
            doc.endObject();
            doc.startObject("event");
            doc.field("dataset", "kubernetes.volume");
            doc.field("module", "kubernetes");
            doc.field("duration", 132588484 + i);
            doc.endObject();
        }
        doc.endObject();
        return doc;
    }

    @SuppressWarnings("unchecked")
    public void testDynamicMappingsWithArrayField() throws IOException {
        String index = "test-batch-dynamic-array";
        // Create index with dynamic:true
        // Only map @timestamp — array fields need dynamic mapping.
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("properties");
                {
                    mapping.startObject("@timestamp").field("type", "date").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        int numDocs = 5;
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            XContentBuilder doc = JsonXContent.contentBuilder();
            doc.startObject();
            doc.field("@timestamp", "2021-04-28T19:45:28.222Z");
            doc.array("tags", "tag-a-" + i, "tag-b-" + i);
            doc.array("metrics", 10 + i, 20 + i, 30 + i);
            doc.endObject();
            bulkRequest.add(new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(doc));
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(numDocs));

        refresh(index);

        // Verify correct count
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Verify mappings created for tags and metrics
        var mappingsResponse = client().admin().indices().prepareGetMappings(TimeValue.MAX_VALUE, index).get();
        Map<String, Object> mappingMap = mappingsResponse.getMappings().get(index).sourceAsMap();
        Map<String, Object> properties = (Map<String, Object>) mappingMap.get("properties");
        assertNotNull("tags should be mapped", properties.get("tags"));
        assertNotNull("metrics should be mapped", properties.get("metrics"));

        // Verify source reconstruction
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(numDocs).setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                SearchHit[] hits = searchResponse.getHits().getHits();
                for (SearchHit hit : hits) {
                    Map<String, Object> source = hit.getSourceAsMap();
                    assertNotNull("tags should be present in source", source.get("tags"));
                    assertNotNull("metrics should be present in source", source.get("metrics"));
                    List<String> tags = (List<String>) source.get("tags");
                    assertThat("each doc should have 2 tags", tags.size(), equalTo(2));
                }
            }
        );
    }

    public void testBatchModeWithDynamicFalseAndUnmappedFields() throws IOException {
        String index = "test-batch-dynamic-false";

        // Create index with dynamic=false so unmapped fields are ignored (not rejected, not dynamically mapped).
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("_source");
                mapping.field("mode", "synthetic");
                mapping.endObject();
                mapping.field("dynamic", "false");
                mapping.startObject("properties");
                {
                    mapping.startObject("name").field("type", "keyword").endObject();
                    mapping.startObject("value").field("type", "long").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put("index.mapping.source.mode", "synthetic")
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(20, 100);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            // Include "extra_field" which is not mapped — with dynamic=false it should be ignored
            bulkRequest.add(
                new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "doc-" + i, "value", i, "extra_field", "ignored-" + i))
            );
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(numDocs));

        refresh(index);

        // Verify all docs are indexed
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Verify mapped fields are correct via source reconstruction
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                .setSize(numDocs)
                .addSort("value", SortOrder.ASC)
                .setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                SearchHit[] hits = searchResponse.getHits().getHits();
                for (int i = 0; i < numDocs; i++) {
                    Map<String, Object> source = hits[i].getSourceAsMap();
                    assertThat("name mismatch at doc " + i, source.get("name"), equalTo("doc-" + i));
                    assertThat("value mismatch at doc " + i, source.get("value"), equalTo(i));
                }
            }
        );
    }

    public void testBatchModeWithDynamicFieldsBeyondFieldLimit() throws IOException {
        String index = "test-batch-beyond-field-limit";

        // The two mapped fields use up the whole budget of the limit, so every dynamic field is beyond it.
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("properties");
                {
                    mapping.startObject("name").field("type", "keyword").endObject();
                    mapping.startObject("host").field("type", "keyword").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put("index.mapping.total_fields.limit", 2)
                        .put("index.mapping.total_fields.ignore_dynamic_beyond_limit", true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        int numDocs = randomIntBetween(20, 100);
        Set<String> idsWithExtraField = new LinkedHashSet<>();
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            Map<String, Object> source = new LinkedHashMap<>();
            source.put("name", "doc-" + i);
            source.put("host", "host-" + (i % 5));
            if (i % 2 == 0) {
                source.put("extra_field", i);
                idsWithExtraField.add("doc-" + i);
            }
            bulkRequest.add(new IndexRequest(index).id("doc-" + i).opType(DocWriteRequest.OpType.CREATE).source(source));
        }

        // Record whether the coordinating node sent the shard a batch, so that the fallback is not tested against inline bulk items.
        Set<String> indicesWithBatch = ConcurrentCollections.newConcurrentSet();
        Set<String> indicesWithoutBatch = ConcurrentCollections.newConcurrentSet();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    // the primary action receives the request wrapped for its target allocation id
                    BulkShardRequest shardRequest = (BulkShardRequest) ((TransportReplicationAction.ConcreteShardRequest<?>) request)
                        .getRequest();
                    (shardRequest.getBulkShardBatch() != null ? indicesWithBatch : indicesWithoutBatch).add(
                        shardRequest.shardId().getIndexName()
                    );
                    handler.messageReceived(request, channel, task);
                });
        }
        try {
            BulkResponse bulkResponse = client(findCoordinatingNode()).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));
        } finally {
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }
        assertThat(indicesWithBatch, equalTo(Set.of(index)));
        assertThat(indicesWithoutBatch, equalTo(Set.of()));

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Only the documents that carried a field beyond the limit are reported in _ignored.
        for (QueryBuilder ignoredQuery : List.of(
            QueryBuilders.existsQuery("_ignored"),
            QueryBuilders.termQuery("_ignored", "extra_field")
        )) {
            assertResponse(prepareSearch(index).setQuery(ignoredQuery).setSize(numDocs).setTrackTotalHits(true), searchResponse -> {
                assertNoFailures(searchResponse);
                Set<String> ignoredIds = new LinkedHashSet<>();
                for (SearchHit hit : searchResponse.getHits().getHits()) {
                    ignoredIds.add(hit.getId());
                }
                assertThat(ignoredIds, equalTo(idsWithExtraField));
            });
        }

        // Columnar modes rebuild _source from doc values, so the dropped values are lost.
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(numDocs), searchResponse -> {
            assertNoFailures(searchResponse);
            for (SearchHit hit : searchResponse.getHits().getHits()) {
                assertThat(hit.getSourceAsMap().keySet(), equalTo(Set.of("name", "host")));
            }
        });

        // The fields beyond the limit are not mapped.
        var mappings = indicesAdmin().prepareGetMappings(TEST_REQUEST_TIMEOUT, index).get().getMappings().get(index);
        @SuppressWarnings("unchecked")
        Map<String, Object> properties = (Map<String, Object>) mappings.sourceAsMap().get("properties");
        assertThat(properties.keySet(), equalTo(Set.of("name", "host")));
    }

    public void testBulkWithExplicitRouting() throws IOException {
        // Exercises RoutingFieldMapper.preParse on the batch path. A routing-aware GET would still
        // succeed without the metadata hook running (sharding alone routes the GET to the right
        // shard and the doc is found by id), so we assert via a term query on _routing — that field
        // is only indexed if RoutingFieldMapper.preParse ran during parseRow.
        String index = "test-batch-routing";
        createBatchIndex(index, 3, 0);
        String coordinatingNode = findCoordinatingNode();

        int numRoutingKeys = 4;
        int numDocs = randomIntBetween(20, 60);
        int[] perRoute = new int[numRoutingKeys];
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            int route = i % numRoutingKeys;
            perRoute[route]++;
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .routing("route-" + route)
                    .opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "routed-" + i, "value", i, "message", "routing test"))
            );
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(numDocs));

        refresh(index);

        for (int route = 0; route < numRoutingKeys; route++) {
            int expected = perRoute[route];
            String routingValue = "route-" + route;
            assertResponse(
                prepareSearch(index).setQuery(QueryBuilders.termQuery("_routing", routingValue)).setSize(0).setTrackTotalHits(true),
                searchResponse -> {
                    assertNoFailures(searchResponse);
                    assertThat(
                        "_routing term query for " + routingValue + " should hit RoutingFieldMapper-indexed docs",
                        searchResponse.getHits().getTotalHits().value(),
                        equalTo((long) expected)
                    );
                }
            );
        }
    }

    public void testTimeSeriesRoutingPathFallsBackFromBatchMode() throws IOException {
        String index = "test-batch-tsdb";

        // Create a time series index
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("_source");
                mapping.field("mode", "synthetic");
                mapping.endObject();
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("@timestamp").field("type", "date").endObject();
                    mapping.startObject("metricset").field("type", "keyword").field("time_series_dimension", true).endObject();
                    mapping.startObject("pod_name").field("type", "keyword").field("time_series_dimension", true).endObject();
                    mapping.startObject("tx").field("type", "long").field("time_series_metric", "gauge").endObject();
                    mapping.startObject("rx").field("type", "long").field("time_series_metric", "gauge").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                        .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("metricset"))
                        .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2000-01-01T00:00:00.000Z")
                        .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2100-01-01T00:00:00.000Z")
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(10, 50);
        Instant baseTime = Instant.parse("2025-01-15T10:00:00.000Z");

        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source(
                        Map.of(
                            "@timestamp",
                            baseTime.plusSeconds(i).toEpochMilli(),
                            "metricset",
                            "pod",
                            "pod_name",
                            "pod-" + (i % 5),
                            "tx",
                            1000L + i,
                            "rx",
                            2000L + i
                        )
                    )
            );
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(numDocs));

        refresh(index);

        // Verify all docs are indexed
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Verify source reconstruction and field values
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                .setSize(numDocs)
                .addSort("tx", SortOrder.ASC)
                .setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
                SearchHit[] hits = searchResponse.getHits().getHits();
                for (int i = 0; i < numDocs; i++) {
                    Map<String, Object> source = hits[i].getSourceAsMap();
                    assertThat("metricset mismatch at doc " + i, source.get("metricset"), equalTo("pod"));
                    assertThat("pod_name mismatch at doc " + i, source.get("pod_name"), equalTo("pod-" + (i % 5)));
                    assertThat("tx mismatch at doc " + i, source.get("tx"), equalTo(1000 + i));
                    assertThat("rx mismatch at doc " + i, source.get("rx"), equalTo(2000 + i));
                }
            }
        );
    }

    @SuppressWarnings("unchecked")
    public void testBatchModeWithIpArrayField() throws IOException {
        String index = "test-batch-ip-array";

        // Create index with strict mapping
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("_source");
                mapping.field("mode", "synthetic");
                mapping.endObject();
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("name").field("type", "keyword").endObject();
                    mapping.startObject("host_ip").field("type", "ip").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.mapping.source.mode", "synthetic")
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        // First bulk to establish batch path (mappings already strict, no dynamic needed)
        int numDocs = 10;
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            XContentBuilder doc = JsonXContent.contentBuilder();
            doc.startObject();
            doc.field("name", "host-" + i);
            doc.array("host_ip", "10.0.0." + i, "10.0.1." + i);
            doc.endObject();
            bulkRequest.add(new IndexRequest(index).id("doc-" + i).opType(DocWriteRequest.OpType.CREATE).source(doc));
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(numDocs));

        refresh(index);

        // Verify all docs indexed
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Verify source reconstruction returns the IP array correctly
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                .setSize(numDocs)
                .addSort("name", SortOrder.ASC)
                .setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                SearchHit[] hits = searchResponse.getHits().getHits();
                for (int i = 0; i < numDocs; i++) {
                    Map<String, Object> source = hits[i].getSourceAsMap();
                    assertThat("name mismatch at doc " + i, source.get("name"), equalTo("host-" + i));
                    List<String> ips = (List<String>) source.get("host_ip");
                    assertNotNull("host_ip should be present at doc " + i, ips);
                    assertThat("should have 2 IPs at doc " + i, ips.size(), equalTo(2));
                    assertTrue("should contain 10.0.0." + i, ips.contains("10.0.0." + i));
                    assertTrue("should contain 10.0.1." + i, ips.contains("10.0.1." + i));
                }
            }
        );
    }

    /**
     * Tests the batch path with named dynamic templates and template parameters,
     * replicating the OTEL metrics indexing scenario where:
     * - A TSDB index has a passthrough "metrics" object with dynamic:true
     * - Dynamic templates define metric types (gauge_long, gauge_double, counter_long, etc.)
     *   without match patterns — they're referenced by name via IndexRequest.setDynamicTemplates()
     * - Template parameters (e.g. {{unit}}) are substituted into the mapping
     * - The batch path must detect dynamic columns, build a mapping update using the templates,
     *   submit it, and then re-parse with the updated mappings
     */
    @SuppressWarnings("unchecked")
    public void testBatchModeWithNamedDynamicTemplatesOtelStyle() throws IOException {
        String index = "test-batch-otel-style";

        // Create a TSDB index with passthrough metrics object and named dynamic templates
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("_source");
                mapping.field("mode", "synthetic");
                mapping.endObject();

                mapping.startObject("properties");
                {
                    mapping.startObject("@timestamp").field("type", "date").endObject();
                    mapping.startObject("unit").field("type", "keyword").field("time_series_dimension", true).endObject();
                    mapping.startObject("resource_id").field("type", "keyword").field("time_series_dimension", true).endObject();
                    mapping.startObject("metrics");
                    {
                        mapping.field("type", "passthrough");
                        mapping.field("dynamic", true);
                        mapping.field("priority", 10);
                    }
                    mapping.endObject();
                }
                mapping.endObject();

                // Named dynamic templates — no match patterns, referenced by name
                mapping.startArray("dynamic_templates");
                {
                    // gauge_long template
                    mapping.startObject();
                    mapping.startObject("gauge_long");
                    mapping.startObject("mapping");
                    mapping.field("type", "long");
                    mapping.field("time_series_metric", "gauge");
                    mapping.startObject("meta");
                    mapping.field("unit", "{{unit}}");
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();

                    // gauge_double template
                    mapping.startObject();
                    mapping.startObject("gauge_double");
                    mapping.startObject("mapping");
                    mapping.field("type", "double");
                    mapping.field("time_series_metric", "gauge");
                    mapping.startObject("meta");
                    mapping.field("unit", "{{unit}}");
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();

                    // counter_long template
                    mapping.startObject();
                    mapping.startObject("counter_long");
                    mapping.startObject("mapping");
                    mapping.field("type", "long");
                    mapping.field("time_series_metric", "counter");
                    mapping.startObject("meta");
                    mapping.field("unit", "{{unit}}");
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();
                }
                mapping.endArray();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                        .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("resource_id"))
                        .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2000-01-01T00:00:00.000Z")
                        .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2100-01-01T00:00:00.000Z")
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        Instant baseTime = Instant.parse("2025-01-15T10:00:00.000Z");

        // Build a bulk request where each doc has different metric fields requiring dynamic mapping via templates
        int numDocs = 5;
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            // Each doc has: @timestamp, resource_id, unit, and metric fields under "metrics.*"
            XContentBuilder doc = JsonXContent.contentBuilder();
            doc.startObject();
            doc.field("@timestamp", baseTime.plusSeconds(i).toEpochMilli());
            doc.field("resource_id", "host-1");
            doc.field("unit", "By");
            doc.startObject("metrics");
            doc.field("cpu_usage", 42.5 + i);     // gauge_double
            doc.field("memory_used", 1024L + i);   // gauge_long
            doc.field("requests_total", 100L + i);  // counter_long
            doc.endObject();
            doc.endObject();

            // Set named dynamic templates — these map field paths to template names
            IndexRequest indexRequest = new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(doc);
            indexRequest.setDynamicTemplates(
                Map.of("metrics.cpu_usage", "gauge_double", "metrics.memory_used", "gauge_long", "metrics.requests_total", "counter_long")
            );
            indexRequest.setDynamicTemplateParams(
                Map.of(
                    "metrics.cpu_usage",
                    Map.of("unit", "percent"),
                    "metrics.memory_used",
                    Map.of("unit", "By"),
                    "metrics.requests_total",
                    Map.of("unit", "1")
                )
            );
            bulkRequest.add(indexRequest);
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(numDocs));

        refresh(index);

        // Verify dynamic mappings were created correctly via the templates
        var mappingsResponse = client().admin().indices().prepareGetMappings(TimeValue.MAX_VALUE, index).get();
        Map<String, Object> mappingMap = mappingsResponse.getMappings().get(index).sourceAsMap();
        Map<String, Object> properties = (Map<String, Object>) mappingMap.get("properties");
        Map<String, Object> metricsProps = (Map<String, Object>) ((Map<String, Object>) properties.get("metrics")).get("properties");

        // cpu_usage should be mapped as double with gauge metric
        Map<String, Object> cpuUsage = (Map<String, Object>) metricsProps.get("cpu_usage");
        assertThat("cpu_usage type", cpuUsage.get("type"), equalTo("double"));
        assertThat("cpu_usage metric", cpuUsage.get("time_series_metric"), equalTo("gauge"));
        Map<String, Object> cpuMeta = (Map<String, Object>) cpuUsage.get("meta");
        assertThat("cpu_usage unit", cpuMeta.get("unit"), equalTo("percent"));

        // memory_used should be mapped as long with gauge metric
        Map<String, Object> memoryUsed = (Map<String, Object>) metricsProps.get("memory_used");
        assertThat("memory_used type", memoryUsed.get("type"), equalTo("long"));
        assertThat("memory_used metric", memoryUsed.get("time_series_metric"), equalTo("gauge"));
        Map<String, Object> memMeta = (Map<String, Object>) memoryUsed.get("meta");
        assertThat("memory_used unit", memMeta.get("unit"), equalTo("By"));

        // requests_total should be mapped as long with counter metric
        Map<String, Object> requestsTotal = (Map<String, Object>) metricsProps.get("requests_total");
        assertThat("requests_total type", requestsTotal.get("type"), equalTo("long"));
        assertThat("requests_total metric", requestsTotal.get("time_series_metric"), equalTo("counter"));
        Map<String, Object> reqMeta = (Map<String, Object>) requestsTotal.get("meta");
        assertThat("requests_total unit", reqMeta.get("unit"), equalTo("1"));

        // Verify all docs are indexed and retrievable
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });

        // Verify field values via source reconstruction
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                .setSize(numDocs)
                .addSort("metrics.cpu_usage", SortOrder.ASC)
                .setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                SearchHit[] hits = searchResponse.getHits().getHits();
                for (int i = 0; i < numDocs; i++) {
                    Map<String, Object> source = hits[i].getSourceAsMap();
                    Map<String, Object> metrics = (Map<String, Object>) source.get("metrics");
                    assertThat("cpu_usage mismatch at doc " + i, metrics.get("cpu_usage"), equalTo(42.5 + i));
                    assertThat("memory_used mismatch at doc " + i, ((Number) metrics.get("memory_used")).longValue(), equalTo(1024L + i));
                    assertThat(
                        "requests_total mismatch at doc " + i,
                        ((Number) metrics.get("requests_total")).longValue(),
                        equalTo(100L + i)
                    );
                }
            }
        );
    }

    /**
     * Reproduces the scenario where different documents in a batch have different metric fields,
     * each with their own dynamic template assignments. The batch path was only reading
     * dynamic templates from the first IndexRequest, so fields that only appeared in later
     * documents would get default mappings (without time_series_metric) instead of the
     * correct template-based mapping (with time_series_metric: counter/gauge).
     *
     * This caused: "Cannot update parameter [time_series_metric] from [null] to [counter]"
     */
    @SuppressWarnings("unchecked")
    public void testBatchModeWithHeterogeneousMetricFields() throws IOException {
        String index = "test-batch-heterogeneous-metrics";

        // Create a TSDB index with passthrough metrics object and named dynamic templates
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("_source");
                mapping.field("mode", "synthetic");
                mapping.endObject();

                mapping.startObject("properties");
                {
                    mapping.startObject("@timestamp").field("type", "date").endObject();
                    mapping.startObject("resource_id").field("type", "keyword").field("time_series_dimension", true).endObject();
                    mapping.startObject("metrics");
                    {
                        mapping.field("type", "passthrough");
                        mapping.field("dynamic", true);
                        mapping.field("priority", 10);
                    }
                    mapping.endObject();
                }
                mapping.endObject();

                // Named dynamic templates
                mapping.startArray("dynamic_templates");
                {
                    mapping.startObject();
                    mapping.startObject("gauge_long");
                    mapping.startObject("mapping");
                    mapping.field("type", "long");
                    mapping.field("time_series_metric", "gauge");
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();

                    mapping.startObject();
                    mapping.startObject("counter_long");
                    mapping.startObject("mapping");
                    mapping.field("type", "long");
                    mapping.field("time_series_metric", "counter");
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();

                    mapping.startObject();
                    mapping.startObject("gauge_double");
                    mapping.startObject("mapping");
                    mapping.field("type", "double");
                    mapping.field("time_series_metric", "gauge");
                    mapping.endObject();
                    mapping.endObject();
                    mapping.endObject();
                }
                mapping.endArray();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES)
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                        .putList(IndexMetadata.INDEX_ROUTING_PATH.getKey(), List.of("resource_id"))
                        .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2000-01-01T00:00:00.000Z")
                        .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2100-01-01T00:00:00.000Z")
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        Instant baseTime = Instant.parse("2025-01-15T10:00:00.000Z");

        // Key: different documents have DIFFERENT metric fields with DIFFERENT templates.
        // Doc 0: has cpu_usage (gauge_double) and memory_used (gauge_long), but NOT network_errors
        // Doc 1: has cpu_usage (gauge_double) and network_errors (counter_long), but NOT memory_used
        // The batch schema will have columns for all three fields.
        // The bug: only doc 0's templates were read, so network_errors got a default mapping.
        BulkRequest bulkRequest = new BulkRequest();

        // Doc 0: cpu_usage + memory_used
        {
            XContentBuilder doc = JsonXContent.contentBuilder();
            doc.startObject();
            doc.field("@timestamp", baseTime.toEpochMilli());
            doc.field("resource_id", "host-1");
            doc.startObject("metrics");
            doc.field("cpu_usage", 42.5);
            doc.field("memory_used", 1024L);
            doc.endObject();
            doc.endObject();

            IndexRequest ir = new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(doc);
            ir.setDynamicTemplates(Map.of("metrics.cpu_usage", "gauge_double", "metrics.memory_used", "gauge_long"));
            bulkRequest.add(ir);
        }

        // Doc 1: cpu_usage + network_errors (counter!)
        {
            XContentBuilder doc = JsonXContent.contentBuilder();
            doc.startObject();
            doc.field("@timestamp", baseTime.plusSeconds(1).toEpochMilli());
            doc.field("resource_id", "host-1");
            doc.startObject("metrics");
            doc.field("cpu_usage", 55.0);
            doc.field("network_errors", 7L);
            doc.endObject();
            doc.endObject();

            IndexRequest ir = new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(doc);
            ir.setDynamicTemplates(Map.of("metrics.cpu_usage", "gauge_double", "metrics.network_errors", "counter_long"));
            bulkRequest.add(ir);
        }

        // Doc 2: all three fields
        {
            XContentBuilder doc = JsonXContent.contentBuilder();
            doc.startObject();
            doc.field("@timestamp", baseTime.plusSeconds(2).toEpochMilli());
            doc.field("resource_id", "host-1");
            doc.startObject("metrics");
            doc.field("cpu_usage", 60.0);
            doc.field("memory_used", 2048L);
            doc.field("network_errors", 3L);
            doc.endObject();
            doc.endObject();

            IndexRequest ir = new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(doc);
            ir.setDynamicTemplates(
                Map.of("metrics.cpu_usage", "gauge_double", "metrics.memory_used", "gauge_long", "metrics.network_errors", "counter_long")
            );
            bulkRequest.add(ir);
        }

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);
        assertThat(bulkResponse.getItems().length, equalTo(3));

        refresh(index);

        // Verify all docs indexed
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo(3L));
        });

        // Verify dynamic mappings were created correctly via templates
        var mappingsResponse = client().admin().indices().prepareGetMappings(TimeValue.MAX_VALUE, index).get();
        Map<String, Object> mappingMap = mappingsResponse.getMappings().get(index).sourceAsMap();
        Map<String, Object> properties = (Map<String, Object>) mappingMap.get("properties");
        Map<String, Object> metricsProps = (Map<String, Object>) ((Map<String, Object>) properties.get("metrics")).get("properties");

        // network_errors should be counter, not a plain long
        Map<String, Object> networkErrors = (Map<String, Object>) metricsProps.get("network_errors");
        assertThat("network_errors type", networkErrors.get("type"), equalTo("long"));
        assertThat("network_errors must be counter metric", networkErrors.get("time_series_metric"), equalTo("counter"));

        // memory_used should be gauge
        Map<String, Object> memoryUsed = (Map<String, Object>) metricsProps.get("memory_used");
        assertThat("memory_used type", memoryUsed.get("type"), equalTo("long"));
        assertThat("memory_used must be gauge metric", memoryUsed.get("time_series_metric"), equalTo("gauge"));

        // cpu_usage should be gauge double
        Map<String, Object> cpuUsage = (Map<String, Object>) metricsProps.get("cpu_usage");
        assertThat("cpu_usage type", cpuUsage.get("type"), equalTo("double"));
        assertThat("cpu_usage must be gauge metric", cpuUsage.get("time_series_metric"), equalTo("gauge"));
    }

    public void testBatchModeWithDynamicRuntimeFields() throws IOException {
        String index = "test-batch-runtime";

        // Create index with dynamic=runtime so unmapped fields become runtime fields.
        // The first bulk triggers dynamic mapping creation.
        // The second bulk should NOT require a dynamic mapping update.
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("_source");
                mapping.field("mode", "synthetic");
                mapping.endObject();
                mapping.field("dynamic", "runtime");
                mapping.startObject("properties");
                {
                    mapping.startObject("name").field("type", "keyword").endObject();
                    mapping.startObject("value").field("type", "long").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put("index.mapping.source.mode", "synthetic")
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        // First bulk: triggers dynamic runtime mapping creation for "message" field (serial path)
        int firstBulkDocs = 5;
        BulkRequest firstBulk = new BulkRequest();
        for (int i = 0; i < firstBulkDocs; i++) {
            firstBulk.add(
                new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "first-" + i, "value", i, "message", "runtime field test " + i))
            );
        }
        BulkResponse firstResponse = client(coordinatingNode).bulk(firstBulk).actionGet();
        assertNoFailures(firstResponse);

        // Second bulk: "message" is now a runtime field in the mapping — batch path should work
        int secondBulkDocs = randomIntBetween(20, 100);
        BulkRequest secondBulk = new BulkRequest();
        for (int i = 0; i < secondBulkDocs; i++) {
            secondBulk.add(
                new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE)
                    .source(Map.of("name", "second-" + i, "value", firstBulkDocs + i, "message", "batch runtime test " + i))
            );
        }
        BulkResponse secondResponse = client(coordinatingNode).bulk(secondBulk).actionGet();
        assertNoFailures(secondResponse);
        assertThat(secondResponse.getItems().length, equalTo(secondBulkDocs));

        refresh(index);

        int totalDocs = firstBulkDocs + secondBulkDocs;

        // Verify all docs are indexed
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) totalDocs));
        });

        // Verify mapped fields are correct via source reconstruction
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.matchAllQuery())
                .setSize(totalDocs)
                .addSort("value", SortOrder.ASC)
                .setTrackTotalHits(true),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) totalDocs));
                SearchHit[] hits = searchResponse.getHits().getHits();
                for (int i = 0; i < firstBulkDocs; i++) {
                    Map<String, Object> source = hits[i].getSourceAsMap();
                    assertThat("name mismatch at doc " + i, source.get("name"), equalTo("first-" + i));
                    assertThat("value mismatch at doc " + i, source.get("value"), equalTo(i));
                }
                for (int i = 0; i < secondBulkDocs; i++) {
                    Map<String, Object> source = hits[firstBulkDocs + i].getSourceAsMap();
                    assertThat("name mismatch at doc " + i, source.get("name"), equalTo("second-" + i));
                    assertThat("value mismatch at doc " + i, source.get("value"), equalTo(firstBulkDocs + i));
                }
            }
        );
    }

    public void testColumnarFlattenedBatchMode() throws IOException {
        final String index = "test-columnar-flattened";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("host").field("type", "keyword").endObject();
                    mapping.startObject("attrs").field("type", "flattened").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        final String coordinatingNode = findCoordinatingNode();
        final int numDocs = randomIntBetween(20, 100);
        final BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source(XContentType.JSON, "host", "srv-" + (i % 5), "attrs", Map.of("env", "prod", "region", "us-east-" + (i % 3)))
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "flattened batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            final BulkResponse response = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(response);
            assertThat(response.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });
    }

    /**
     * Verifies the batch path handles a mixed-shape flattened batch without falling back: one doc with
     * a non-empty object, one with an explicit null, one with an empty object, and one with a nested key.
     */
    public void testColumnarFlattenedMixedShapes() throws IOException {
        final String index = "test-columnar-flattened-mixed";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("attrs").field("type", "flattened").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        final String coordinatingNode = findCoordinatingNode();
        final BulkRequest bulkRequest = new BulkRequest();
        // Doc 0: non-empty object with a simple key.
        bulkRequest.add(
            new IndexRequest(index).id("doc-0").source(XContentType.JSON, "attrs", Map.of("a", "1")).opType(DocWriteRequest.OpType.CREATE)
        );
        // Doc 1: explicit null — produces a leaf at the own path, no sub-keys.
        bulkRequest.add(
            new IndexRequest(index).id("doc-1").source("{\"attrs\":null}", XContentType.JSON).opType(DocWriteRequest.OpType.CREATE)
        );
        // Doc 2: empty object — like null, no sub-keys.
        bulkRequest.add(
            new IndexRequest(index).id("doc-2").source("{\"attrs\":{}}", XContentType.JSON).opType(DocWriteRequest.OpType.CREATE)
        );
        // Doc 3: nested object → dotted key "o.i".
        bulkRequest.add(
            new IndexRequest(index).id("doc-3")
                .source(XContentType.JSON, "attrs", Map.of("o", Map.of("i", "v")))
                .opType(DocWriteRequest.OpType.CREATE)
        );

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "mixed-shape flattened batch on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            final BulkResponse response = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(response);
            assertThat(response.getItems().length, equalTo(4));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo(4L));
        });
    }

    /** Verifies that two independent flattened bags in the same mapping both stay on the columnar path. */
    public void testColumnarTwoFlattenedFields() throws IOException {
        final String index = "test-columnar-two-flattened";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("tags").field("type", "flattened").endObject();
                    mapping.startObject("meta").field("type", "flattened").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        final String coordinatingNode = findCoordinatingNode();
        final int numDocs = randomIntBetween(20, 100);
        final BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source(
                        XContentType.JSON,
                        "tags",
                        Map.of("color", "red-" + i, "size", "M"),
                        "meta",
                        Map.of("region", "us-" + (i % 3), "tier", "gold")
                    )
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "two-flattened batch on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            final BulkResponse response = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(response);
            assertThat(response.getItems().length, equalTo(numDocs));

            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });
    }

    /**
     * Under root {@code dynamic: flattened}, the {@code _unmapped} sink absorbs the unmapped leaves of a batch through its column group,
     * and what it writes must read back exactly as the same documents indexed one at a time.
     */
    public void testUnmappedSinkBatchMatchesRowPath() {
        assumeTrue("flattened_unmapped_fields feature flag must be enabled", FlattenedFieldMapper.UNMAPPED_FIELDS_FEATURE_FLAG.isEnabled());
        final String batched = "test-unmapped-sink-batched";
        final String sequential = "test-unmapped-sink-sequential";
        createUnmappedSinkIndex(batched);
        createUnmappedSinkIndex(sequential);

        final int numDocs = randomIntBetween(20, 100);
        final Map<String, Map<String, Object>> sources = new LinkedHashMap<>();
        for (int i = 0; i < numDocs; i++) {
            final Map<String, Object> source = new LinkedHashMap<>();
            source.put("host", "srv-" + (i % 5));
            source.put("env", randomFrom("prod", "staging", "dev"));
            if (randomBoolean()) {
                source.put("attrs", Map.of("region", randomAlphanumericOfLength(6), "zone", Map.of("id", randomAlphanumericOfLength(4))));
            }
            if (randomBoolean()) {
                source.put("tags", List.of(randomAlphanumericOfLength(5), randomAlphanumericOfLength(5), randomAlphanumericOfLength(5)));
            }
            if (randomBoolean()) {
                source.put("count", randomIntBetween(0, 1000));
            }
            sources.put("doc-" + i, source);
        }
        final String coordinatingNode = findCoordinatingNode();

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "sink batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            assertNoFailures(client(coordinatingNode).bulk(unmappedSinkBulk(batched, sources)).actionGet());
            // Without this the test would pass just as well on the row path, proving nothing.
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        // The same documents again with batch indexing off, so this index is written a document at a time through
        // UnmappedSinkFieldMapper.absorb.
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false));
        try {
            assertNoFailures(client(coordinatingNode).bulk(unmappedSinkBulk(sequential, sources)).actionGet());
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
        refresh(batched, sequential);

        // Synthetic source rebuilds every unmapped leaf from the sink's doc values, so this reads back what each path wrote into the sink.
        final MultiGetRequest batchGets = new MultiGetRequest();
        final MultiGetRequest rowGets = new MultiGetRequest();
        for (String id : sources.keySet()) {
            batchGets.add(batched, id);
            rowGets.add(sequential, id);
        }
        final MultiGetItemResponse[] fromBatch = client().multiGet(batchGets).actionGet().getResponses();
        final MultiGetItemResponse[] fromRow = client().multiGet(rowGets).actionGet().getResponses();
        assertThat(fromBatch.length, equalTo(fromRow.length));
        for (int i = 0; i < fromBatch.length; i++) {
            final String id = fromBatch[i].getId();
            assertNull("batch path failed to read [" + id + "]: " + fromBatch[i].getFailure(), fromBatch[i].getFailure());
            assertNull("row path failed to read [" + id + "]: " + fromRow[i].getFailure(), fromRow[i].getFailure());
            assertTrue("batch path lost document [" + id + "]", fromBatch[i].getResponse().isExists());
            final Map<String, Object> batchSource = fromBatch[i].getResponse().getSourceAsMap();
            assertThat("source of [" + id + "]", batchSource, equalTo(fromRow[i].getResponse().getSourceAsMap()));
            // Synthetic source renders absorbed leaves under their own paths. env is in every document, so two empty sinks cannot pass as
            // equal.
            assertThat(
                "unmapped leaf of [" + id + "]",
                XContentMapValues.extractValue("env", batchSource),
                equalTo(sources.get(id).get("env"))
            );
        }
    }

    private void createUnmappedSinkIndex(String index) {
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping("{\"dynamic\":\"flattened\",\"properties\":{\"host\":{\"type\":\"keyword\"}}}")
        );
        ensureGreen(index);
    }

    private static BulkRequest unmappedSinkBulk(String index, Map<String, Map<String, Object>> sources) {
        final BulkRequest request = new BulkRequest();
        sources.forEach((id, source) -> request.add(new IndexRequest(index).id(id).source(source).opType(DocWriteRequest.OpType.CREATE)));
        return request;
    }

    /**
     * Regression test: a keyword field with {@code multi_value: false, on_failure: ignore} indexed via the batch
     * path must index the first value as a normal doc value and route the second (violating) value to
     * {@code ._on_failure} so that synthetic source can reconstruct the full array.
     */
    @SuppressWarnings("unchecked")
    public void testMultiValueFalseOnFailureIgnoreInBatchPath() throws IOException {
        String index = "test-batch-mvf";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("field");
                    {
                        mapping.field("type", "keyword");
                        mapping.field("multi_value", false);
                        mapping.field("on_failure", "ignore");
                    }
                    mapping.endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        // prevent random index templates from overriding seq_no options, which columnar mode defaults
                        .put(IndexSettings.SEQ_NO_INDEX_OPTIONS_SETTING.getKey(), SeqNoFieldMapper.SeqNoIndexOptions.DOC_VALUES_ONLY)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(
            new IndexRequest(index).id("doc-1")
                .opType(DocWriteRequest.OpType.INDEX)
                .source("{\"field\": [\"val1\", \"val2\"]}", XContentType.JSON)
        );
        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);

        refresh(index);

        // The first value must be indexed and searchable.
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.termQuery("field", "val1")).setSize(1), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(
                "first value must be indexed and searchable in the batch path",
                searchResponse.getHits().getTotalHits().value(),
                equalTo(1L)
            );
        });

        // The second value must not be indexed as a regular doc value (it was routed to ._on_failure).
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.termQuery("field", "val2")).setSize(1), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(
                "second value must not be indexed as a regular keyword value in the batch path",
                searchResponse.getHits().getTotalHits().value(),
                equalTo(0L)
            );
        });

        // Document must exist and its source must contain both values: val1 (the primary column) and val2 (._on_failure sidecar).
        var getResponse = client().get(new GetRequest(index).id("doc-1")).actionGet();
        assertTrue(getResponse.isExists());
        assertThat(
            "both values must appear in source after ._on_failure read-side wiring",
            getResponse.getSourceAsMap().get("field"),
            equalTo(List.of("val1", "val2"))
        );
    }

    public void testPreBuiltBatch() throws IOException {
        String index = "test-prebuilt-batch";
        int numShards = randomIntBetween(1, 4);

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("host").field("type", "keyword").endObject();
                    mapping.startObject("value").field("type", "long").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", numShards)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(10, 40);

        // Build a single whole-index batch. Row indices are assigned sequentially; the coordinator
        // scatters row references to each shard's sub-request.
        SourceBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            for (int i = 0; i < numDocs; i++) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("host", "host-" + (i % 3));
                doc.field("value", (long) i);
                doc.endObject();
                encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON);
                encoder.commitScratchTo(0);
            }
            batch = encoder.buildPartition(0);
        }

        // Build sourceless IndexRequests carrying row references into the pre-built batch.
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest ir = new IndexRequest(index).id("doc-" + i).opType(DocWriteRequest.OpType.INDEX);
            ir.indexSource().setSourceRow(batch, i, XContentType.JSON);
            bulkRequest.add(ir);
        }
        bulkRequest.setPreBuiltBatches(Map.of(index, batch));

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);
        assertResponse(prepareSearch(index).setTrackTotalHits(true), response -> {
            assertNoFailures(response);
            assertThat(response.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });
        // Spot-check source reconstruction for one doc.
        var getResponse = client().get(new GetRequest(index).id("doc-0")).actionGet();
        assertTrue(getResponse.isExists());
        assertThat(getResponse.getSourceAsMap().get("host"), equalTo("host-0"));
        assertThat(getResponse.getSourceAsMap().get("value"), equalTo(0));
    }

    public void testPreBuiltBatchRejectsSourceExtractedRouting() throws IOException {
        String index = "test-prebuilt-routing-path";

        // TIME_SERIES mode is required for routing_path (ForRoutingPath / ForIndexDimensions).
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_data_stream_timestamp").field("enabled", true).endObject();
            mapping.startObject("properties");
            {
                mapping.startObject("@timestamp").field("type", "date").endObject();
                mapping.startObject("service_name").field("type", "keyword").field("time_series_dimension", true).endObject();
                mapping.startObject("value").field("type", "long").endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.TIME_SERIES.getName())
                        .put(IndexMetadata.INDEX_ROUTING_PATH.getKey(), "service_name")
                        .put(IndexSettings.TIME_SERIES_START_TIME.getKey(), "2024-01-01T00:00:00Z")
                        .put(IndexSettings.TIME_SERIES_END_TIME.getKey(), "2030-01-01T00:00:00Z")
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        int numDocs = 3;

        SourceBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            for (int i = 0; i < numDocs; i++) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("@timestamp", "2025-01-01T00:00:00Z");
                doc.field("service_name", "svc-" + i);
                doc.field("value", (long) i);
                doc.endObject();
                encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON);
                encoder.commitScratchTo(0);
            }
            batch = encoder.buildPartition(0);
        }

        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest ir = new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE);
            ir.indexSource().setSourceRow(batch, i, XContentType.JSON);
            bulkRequest.add(ir);
        }
        bulkRequest.setPreBuiltBatches(Map.of(index, batch));

        // The IllegalArgumentException from SourceBatchSharder#resolve is caught and turned into per-item failures;
        // the bulk request itself does not throw.
        BulkResponse response = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertTrue("expected bulk failures for source-extracted routing", response.hasFailures());
        for (BulkItemResponse item : response.getItems()) {
            assertTrue("item " + item.getItemId() + " must fail", item.isFailed());
            assertThat(item.getFailureMessage(), containsString("routes by extracting fields from _source"));
        }
    }

    public void testPreBuiltBatchThrowsOnMissingRow() throws IOException {
        String index = "test-prebuilt-missing-row";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("host").field("type", "keyword").endObject();
                    mapping.startObject("value").field("type", "long").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();

        SourceBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            XContentBuilder doc = JsonXContent.contentBuilder();
            doc.startObject();
            doc.field("host", "host-0");
            doc.field("value", 0L);
            doc.endObject();
            encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON);
            encoder.commitScratchTo(0);
            batch = encoder.buildPartition(0);
        }

        // Item has inline source bytes — no row reference — but we also set preBuiltBatches.
        // The coordinator rejects the whole bulk eagerly (at routing time) because every item in a
        // provided-batch bulk must carry a source-row reference.
        BulkRequest bulkRequest = new BulkRequest();
        XContentBuilder inlineDoc = JsonXContent.contentBuilder();
        inlineDoc.startObject();
        inlineDoc.field("host", "host-0");
        inlineDoc.field("value", 0L);
        inlineDoc.endObject();
        bulkRequest.add(new IndexRequest(index).id("doc-0").opType(DocWriteRequest.OpType.INDEX).source(inlineDoc));
        bulkRequest.setPreBuiltBatches(Map.of(index, batch));

        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> client(coordinatingNode).bulk(bulkRequest).actionGet()
        );
        assertThat(e.getMessage(), containsString("must carry a source-row reference"));
    }

    public void testPreBuiltBatchTargetsDataStreamName() throws Exception {
        String dataStream = "logs-prebuilt-ds";
        putBatchDataStreamTemplate(dataStream, 3);
        assertAcked(
            client().execute(
                CreateDataStreamAction.INSTANCE,
                new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, dataStream)
            )
        );
        ensureGreen(dataStream);

        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(10, 30);
        Instant baseTime = Instant.parse("2025-01-15T10:00:00.000Z");

        SourceBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            for (int i = 0; i < numDocs; i++) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("@timestamp", baseTime.plusSeconds(i).toString());
                doc.field("host", "host-" + (i % 4));
                doc.field("value", (long) i);
                doc.endObject();
                encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON);
                encoder.commitScratchTo(0);
            }
            batch = encoder.buildPartition(0);
        }

        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest ir = new IndexRequest(dataStream).opType(DocWriteRequest.OpType.CREATE);
            ir.indexSource().setSourceRow(batch, i, XContentType.JSON);
            bulkRequest.add(ir);
        }
        // Keyed by the data stream name, not by .ds-logs-prebuilt-ds-000001.
        bulkRequest.setPreBuiltBatches(Map.of(dataStream, batch));

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);

        refresh(dataStream);
        assertResponse(prepareSearch(dataStream).setTrackTotalHits(true).setSize(numDocs).addSort("value", SortOrder.ASC), response -> {
            assertNoFailures(response);
            assertThat(response.getHits().getTotalHits().value(), equalTo((long) numDocs));
            SearchHit[] hits = response.getHits().getHits();
            for (int i = 0; i < numDocs; i++) {
                Map<String, Object> source = hits[i].getSourceAsMap();
                assertThat("host mismatch at doc " + i, source.get("host"), equalTo("host-" + (i % 4)));
                assertThat("value mismatch at doc " + i, source.get("value"), equalTo(i));
            }
        });
    }

    /**
     * Items of a pre-built batch that fail before they are routed (here, an {@code index} operation on a data stream, which only
     * accepts {@code create}) leave rows in the batch that no item holds. Those rows are dropped, only the items that failed are
     * reported as failed, and the rows of the other items reach their shards unchanged.
     */
    public void testPreBuiltBatchWithItemsThatFailBeforeRouting() throws Exception {
        String dataStream = "logs-prebuilt-dropped-rows";
        putBatchDataStreamTemplate(dataStream, 3);
        assertAcked(
            client().execute(
                CreateDataStreamAction.INSTANCE,
                new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, dataStream)
            )
        );
        ensureGreen(dataStream);

        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(10, 30);
        Instant baseTime = Instant.parse("2025-01-15T10:00:00.000Z");

        SourceBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            for (int i = 0; i < numDocs; i++) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("@timestamp", baseTime.plusSeconds(i).toString());
                doc.field("host", "host-" + (i % 4));
                doc.field("value", (long) i);
                doc.endObject();
                encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON);
                encoder.commitScratchTo(0);
            }
            batch = encoder.buildPartition(0);
        }

        // Every third item is an index operation, which a data stream rejects before the item is routed.
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest ir = new IndexRequest(dataStream).opType(
                i % 3 == 0 ? DocWriteRequest.OpType.INDEX : DocWriteRequest.OpType.CREATE
            );
            ir.indexSource().setSourceRow(batch, i, XContentType.JSON);
            bulkRequest.add(ir);
        }
        bulkRequest.setPreBuiltBatches(Map.of(dataStream, batch));

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();

        assertTrue(bulkResponse.hasFailures());
        int expectedDocs = 0;
        for (int i = 0; i < numDocs; i++) {
            BulkItemResponse item = bulkResponse.getItems()[i];
            if (i % 3 == 0) {
                assertTrue("item " + i + " must fail", item.isFailed());
                assertThat(item.getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));
                assertThat(
                    item.getFailureMessage(),
                    containsString("only write ops with an op_type of create are allowed in data streams")
                );
            } else {
                assertFalse("item " + i + " must succeed: " + item.getFailureMessage(), item.isFailed());
                expectedDocs++;
            }
        }

        refresh(dataStream);
        int finalExpectedDocs = expectedDocs;
        assertResponse(prepareSearch(dataStream).setTrackTotalHits(true).setSize(numDocs).addSort("value", SortOrder.ASC), response -> {
            assertNoFailures(response);
            assertThat(response.getHits().getTotalHits().value(), equalTo((long) finalExpectedDocs));
            SearchHit[] hits = response.getHits().getHits();
            int hit = 0;
            for (int i = 0; i < numDocs; i++) {
                if (i % 3 == 0) {
                    continue;
                }
                Map<String, Object> source = hits[hit++].getSourceAsMap();
                assertThat("value mismatch at doc " + i, source.get("value"), equalTo(i));
                assertThat("host mismatch at doc " + i, source.get("host"), equalTo("host-" + (i % 4)));
            }
        });
    }

    public void testPreBuiltBatchTargetsAliasName() throws IOException {
        String index = "test-prebuilt-alias-backed";
        String alias = "test-prebuilt-alias";
        createBatchIndex(index, 3, 0);
        assertAcked(
            indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .addAliasAction(IndicesAliasesRequest.AliasActions.add().index(index).alias(alias).writeIndex(true))
        );

        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(10, 30);

        SourceBatch batch;
        try (EscfEncoder encoder = new EscfEncoder()) {
            for (int i = 0; i < numDocs; i++) {
                XContentBuilder doc = JsonXContent.contentBuilder();
                doc.startObject();
                doc.field("name", "name-" + i);
                doc.field("value", (long) i);
                doc.endObject();
                encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON);
                encoder.commitScratchTo(0);
            }
            batch = encoder.buildPartition(0);
        }

        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            IndexRequest ir = new IndexRequest(alias).id("doc-" + i).opType(DocWriteRequest.OpType.INDEX);
            ir.indexSource().setSourceRow(batch, i, XContentType.JSON);
            bulkRequest.add(ir);
        }
        bulkRequest.setPreBuiltBatches(Map.of(alias, batch));

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(bulkResponse);

        refresh(index);
        assertResponse(prepareSearch(index).setTrackTotalHits(true).setSize(numDocs).addSort("value", SortOrder.ASC), response -> {
            assertNoFailures(response);
            assertThat(response.getHits().getTotalHits().value(), equalTo((long) numDocs));
            SearchHit[] hits = response.getHits().getHits();
            for (int i = 0; i < numDocs; i++) {
                assertThat("name mismatch at doc " + i, hits[i].getSourceAsMap().get("name"), equalTo("name-" + i));
            }
        });
    }

    /**
     * <b>This test pins down the current behavior, which is not necessarily the desired behavior.</b> Rejecting the second
     * batch's items is a defined failure rather than a crash or silent data loss, but those items are valid documents. No
     * production producer of pre-built batches sends more than one batch per bulk today, so the rejection cannot be reached
     * outside of tests. Delete or rewrite this test once the work to "handle index abstractions resolving to the same
     * concrete index" is done, for example by concatenating the batches or sending the colliding rows down the row path.
     *
     * <p>A bulk carrying two pre-built batches, one keyed by an alias and one by the index the alias points to, so both write to
     * the same concrete index. Batches are not concatenated: the batch whose item is routed first owns the index, and every item
     * of the other batch fails with a 400 while the owner's items are indexed. The rejected batch's rows, held by no routed
     * item, are dropped without leaking pages.
     */
    public void testPreBuiltBatchesForAliasAndItsIndexInOneBulk() throws Exception {
        String index = "test-prebuilt-alias-and-index";
        String alias = "test-prebuilt-alias-and-index-alias";
        createBatchIndex(index, 3, 0);
        assertAcked(
            indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .addAliasAction(IndicesAliasesRequest.AliasActions.add().index(index).alias(alias).writeIndex(true))
        );
        String coordinatingNode = findCoordinatingNode();
        // Build the batches from the coordinating node's recycler, whose pages count against its request breaker, so that a
        // page of the rejected batch that is never released keeps the breaker above zero and fails the test.
        CircuitBreaker requestBreaker = awaitRequestBreakerIdle(coordinatingNode);
        Recycler<BytesRef> recycler = internalCluster().getInstance(BigArrays.class, coordinatingNode).bytesRefRecycler();

        List<String> keys = List.of(alias, index);
        Map<String, Integer> numDocsByKey = Map.of(alias, randomIntBetween(5, 20), index, randomIntBetween(5, 20));
        Map<String, SourceBatch> batches = new LinkedHashMap<>();
        for (String key : keys) {
            try (EscfEncoder encoder = new EscfEncoder(recycler)) {
                for (int i = 0; i < numDocsByKey.get(key); i++) {
                    XContentBuilder doc = JsonXContent.contentBuilder();
                    doc.startObject();
                    doc.field("name", key);
                    doc.field("value", (long) i);
                    doc.endObject();
                    encoder.parseToScratch(BytesReference.bytes(doc), XContentType.JSON);
                    encoder.commitScratchTo(0);
                }
                batches.put(key, encoder.buildPartition(0));
            }
        }

        // The items of the two batches, interleaved in random order; each batch's rows are held in order.
        List<String> itemKeys = new ArrayList<>();
        for (String key : keys) {
            for (int i = 0; i < numDocsByKey.get(key); i++) {
                itemKeys.add(key);
            }
        }
        Collections.shuffle(itemKeys, random());
        String owner = itemKeys.get(0);
        String rejected = owner.equals(alias) ? index : alias;

        BulkRequest bulkRequest = new BulkRequest();
        Map<String, Integer> nextRow = new TreeMap<>();
        for (String key : itemKeys) {
            int row = nextRow.merge(key, 1, Integer::sum) - 1;
            String id = key + "-" + row;
            IndexRequest ir = new IndexRequest(key).id(id).opType(DocWriteRequest.OpType.INDEX);
            ir.indexSource().setSourceRow(batches.get(key), row, XContentType.JSON);
            bulkRequest.add(ir);
        }
        bulkRequest.setPreBuiltBatches(batches);
        assertThat(requestBreaker.getUsed(), greaterThan(0L));

        BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertBusy(() -> assertThat(requestBreaker.getUsed(), equalTo(0L)));

        assertTrue(bulkResponse.hasFailures());
        for (int i = 0; i < itemKeys.size(); i++) {
            BulkItemResponse item = bulkResponse.getItems()[i];
            if (itemKeys.get(i).equals(owner)) {
                assertFalse("item " + i + " of the owning batch must succeed: " + item.getFailureMessage(), item.isFailed());
                assertThat(item.getIndex(), equalTo(index));
            } else {
                assertTrue("item " + i + " of the rejected batch must fail", item.isFailed());
                assertThat(item.getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));
                assertThat(item.getFailureMessage(), containsString("a bulk must carry a single batch for each index it writes to"));
                assertThat(item.getFailureMessage(), containsString("the pre-built batch for [" + owner + "]"));
            }
        }

        refresh(index);
        int ownerDocs = numDocsByKey.get(owner);
        assertResponse(prepareSearch(index).setTrackTotalHits(true).setSize(ownerDocs).addSort("value", SortOrder.ASC), response -> {
            assertNoFailures(response);
            assertThat(response.getHits().getTotalHits().value(), equalTo((long) ownerDocs));
            SearchHit[] hits = response.getHits().getHits();
            for (int i = 0; i < ownerDocs; i++) {
                assertThat("id of hit " + i, hits[i].getId(), equalTo(owner + "-" + i));
                Map<String, Object> source = hits[i].getSourceAsMap();
                assertThat("name of hit " + i, source.get("name"), equalTo(owner));
                assertThat("value of hit " + i, source.get("value"), equalTo(i));
            }
        });
        assertHitCount(prepareSearch(index).setSize(0).setQuery(QueryBuilders.termQuery("name", rejected)), 0);
    }

    /**
     * An x-content bulk whose items target two aliases and the index they both point to, interleaved, all resolving to the
     * same concrete index. The batch encoders are keyed by concrete index, so the three index abstractions share one batch
     * per shard: every shard request must carry a batch whose rows line up with its items, and every document must be
     * indexed with its own source, retrievable by id (so it was routed to the shard the row path would have chosen).
     */
    public void testXContentBulkWithSeveralAbstractionsOfOneIndex() throws Exception {
        String index = "test-batch-two-aliases";
        String aliasA = "test-batch-two-aliases-a";
        String aliasB = "test-batch-two-aliases-b";
        createBatchIndex(index, 3, 1);
        assertAcked(
            indicesAdmin().prepareAliases(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .addAliasAction(IndicesAliasesRequest.AliasActions.add().index(index).alias(aliasA))
                .addAliasAction(IndicesAliasesRequest.AliasActions.add().index(index).alias(aliasB))
        );
        String coordinatingNode = findCoordinatingNode();

        Set<String> shardRequestsWithoutBatch = ConcurrentCollections.newConcurrentSet();
        Set<String> shardRequestsMisaligned = ConcurrentCollections.newConcurrentSet();
        Set<String> indicesWithBatch = ConcurrentCollections.newConcurrentSet();
        for (String node : internalCluster().getNodeNames()) {
            MockTransportService.getInstance(node)
                .addRequestHandlingBehavior(TransportShardBulkAction.ACTION_NAME + "[p]", (handler, request, channel, task) -> {
                    // the primary action receives the request wrapped for its target allocation id
                    BulkShardRequest shardRequest = (BulkShardRequest) ((TransportReplicationAction.ConcreteShardRequest<?>) request)
                        .getRequest();
                    BulkShardBatch shardBatch = shardRequest.getBulkShardBatch();
                    if (shardBatch == null) {
                        shardRequestsWithoutBatch.add(shardRequest.shardId().toString());
                    } else {
                        indicesWithBatch.add(shardRequest.shardId().getIndexName());
                        int rows = shardBatch.getBatch().docCount();
                        if (rows != shardRequest.items().length) {
                            shardRequestsMisaligned.add(shardRequest.shardId() + ": " + rows + " rows for " + shardRequest.items().length);
                        }
                    }
                    handler.messageReceived(request, channel, task);
                });
        }

        List<String> targets = List.of(aliasA, aliasB, index);
        Map<String, String> targetById = new LinkedHashMap<>();
        int numDocs = randomIntBetween(20, 60);
        try {
            BulkRequestBuilder bulk = client(coordinatingNode).prepareBulk();
            for (int i = 0; i < numDocs; i++) {
                String id = "doc-" + i;
                // the first three items cover every target, the rest pick one at random
                String target = i < targets.size() ? targets.get(i) : randomFrom(targets);
                targetById.put(id, target);
                bulk.add(
                    new IndexRequest(target).id(id)
                        .opType(DocWriteRequest.OpType.CREATE)
                        .source(Map.of("name", target, "value", i, "message", "hello world " + i))
                );
            }
            BulkResponse response = bulk.get();
            assertNoFailures(response);
            for (BulkItemResponse item : response.getItems()) {
                assertThat(item.getIndex(), equalTo(index));
            }
        } finally {
            for (String node : internalCluster().getNodeNames()) {
                MockTransportService.getInstance(node).clearAllRules();
            }
        }

        assertThat("shard requests indexed from inline source", shardRequestsWithoutBatch, equalTo(Set.of()));
        assertThat("shard requests whose batch does not line up with their items", shardRequestsMisaligned, equalTo(Set.of()));
        assertThat(indicesWithBatch, equalTo(Set.of(index)));

        refresh(index);
        assertHitCount(prepareSearch(index).setSize(0).setTrackTotalHits(true), numDocs);
        MultiGetRequest multiGet = new MultiGetRequest();
        for (String id : targetById.keySet()) {
            multiGet.add(index, id);
        }
        MultiGetItemResponse[] gets = client().multiGet(multiGet).actionGet().getResponses();
        int i = 0;
        for (Map.Entry<String, String> entry : targetById.entrySet()) {
            MultiGetItemResponse get = gets[i];
            assertFalse("get of [" + entry.getKey() + "] failed", get.isFailed());
            assertTrue("[" + entry.getKey() + "] not found on the shard its id routes to", get.getResponse().isExists());
            Map<String, Object> source = get.getResponse().getSourceAsMap();
            assertThat("name of [" + entry.getKey() + "]", source.get("name"), equalTo(entry.getValue()));
            assertThat("value of [" + entry.getKey() + "]", source.get("value"), equalTo(i));
            assertThat("message of [" + entry.getKey() + "]", source.get("message"), equalTo("hello world " + i));
            i++;
        }
    }

    /**
     * Verifies that documents with empty-object fields left by an ingest pipeline do not disable batch indexing.
     * The ShardBatchMapper must not emit "batch indexing disabled: unmapped leaf [{}] under dynamic=TRUE parent"
     * for columns where every present row is an empty object.
     */
    public void testEmptyObjectColumnDoesNotDisableBatchIndexing() throws IOException {
        final String index = "test-batch-empty-object-column";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.startObject("properties");
                {
                    mapping.startObject("host").field("type", "keyword").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        String coordinatingNode = findCoordinatingNode();
        int numDocs = randomIntBetween(10, 30);
        BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            // "pipeline_artifact" simulates a field left empty by an ingest pipeline.
            bulkRequest.add(
                new IndexRequest(index).id("doc-" + i)
                    .source("{\"host\":\"srv-" + i + "\",\"pipeline_artifact\":{}}", XContentType.JSON)
                    .opType(DocWriteRequest.OpType.CREATE)
            );
        }

        final Logger mapperLogger = LogManager.getLogger(ShardBatchMapper.class);
        final Logger indexerLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origMapperLevel = mapperLogger.getLevel();
        final Level origIndexerLevel = indexerLogger.getLevel();
        Loggers.setLevel(mapperLogger, Level.DEBUG);
        Loggers.setLevel(indexerLogger, Level.TRACE);
        try (var mapperLog = MockLog.capture(ShardBatchMapper.class); var indexerLog = MockLog.capture(ShardBatchIndexer.class)) {
            mapperLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no empty-object disable",
                    ShardBatchMapper.class.getName(),
                    Level.DEBUG,
                    "batch indexing disabled"
                )
            );
            indexerLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            BulkResponse bulkResponse = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));

            mapperLog.assertAllExpectationsMatched();
            indexerLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(mapperLogger, origMapperLevel);
            Loggers.setLevel(indexerLogger, origIndexerLevel);
        }

        refresh(index);

        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });
    }

    private void putBatchDataStreamTemplate(String dataStream, int shards) throws IOException {
        String mapping = """
            {
                "properties": {
                    "@timestamp": { "type": "date" },
                    "host": { "type": "keyword" },
                    "value": { "type": "long" }
                }
            }
            """;
        var request = new TransportPutComposableIndexTemplateAction.Request(dataStream + "-template");
        request.indexTemplate(
            ComposableIndexTemplate.builder()
                .indexPatterns(List.of(dataStream + "*"))
                .template(
                    new Template(
                        Settings.builder().put("index.number_of_shards", shards).put("index.number_of_replicas", 0).build(),
                        CompressedXContent.fromJSON(mapping),
                        null
                    )
                )
                .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                .build()
        );
        assertAcked(client().execute(TransportPutComposableIndexTemplateAction.TYPE, request));
    }

    /**
     * A ColumNAR-encoded keyword column written by the batch path and by the row path, read back both ways.
     * The column's own format is what is under test: the values go through {@code StringBinaryPayload} on
     * either path, and the codec has to store and answer for them identically whichever one wrote them.
     *
     * <p>The two indices are created the same way and take the same documents; only {@code
     * indices.batch_indexing} differs between the two bulks, so the write path is the one thing that changed
     * and the row path is the oracle rather than a hand-written expectation.
     *
     * <p>Enough documents to fill more than one block, over a vocabulary of terms seen many times and terms
     * seen once, so the column is written over the shapes its layout is chosen from rather than one of them.
     */
    public void testColumnarCodecBatchMatchesRowPath() throws IOException {
        final String batched = "test-columnar-codec-batched";
        final String sequential = "test-columnar-codec-sequential";

        createColumnarCodecIndex(batched);
        createColumnarCodecIndex(sequential);

        final int numDocs = 500;
        final Map<String, String> sources = columnarSources(numDocs);
        final String coordinatingNode = findCoordinatingNode();

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            assertNoFailures(client(coordinatingNode).bulk(bulkOf(batched, sources)).actionGet());
            // Without this the test would pass just as well on the row path, proving nothing.
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        // The same documents again with batch indexing off, so this index is written a document at a time.
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false));
        try {
            assertNoFailures(client(coordinatingNode).bulk(bulkOf(sequential, sources)).actionGet());
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
        refresh(batched, sequential);

        // Synthetic source is rebuilt from the stored slots, so this reads the payload back for every document,
        // in the order its values were written.
        final MultiGetRequest batchGets = new MultiGetRequest();
        final MultiGetRequest rowGets = new MultiGetRequest();
        for (String id : sources.keySet()) {
            batchGets.add(batched, id);
            rowGets.add(sequential, id);
        }
        final MultiGetItemResponse[] fromBatch = client().multiGet(batchGets).actionGet().getResponses();
        final MultiGetItemResponse[] fromRow = client().multiGet(rowGets).actionGet().getResponses();
        assertThat(fromBatch.length, equalTo(fromRow.length));
        for (int i = 0; i < fromBatch.length; i++) {
            final String id = fromBatch[i].getId();
            // A payload the codec cannot decode fails the read rather than answering wrongly, so a failed item
            // is the shape a broken format takes here and it has to name itself.
            assertNull("batch path failed to read [" + id + "]: " + fromBatch[i].getFailure(), fromBatch[i].getFailure());
            assertNull("row path failed to read [" + id + "]: " + fromRow[i].getFailure(), fromRow[i].getFailure());
            assertTrue("batch path lost document [" + id + "]", fromBatch[i].getResponse().isExists());
            assertThat(
                "source of [" + id + "]",
                fromBatch[i].getResponse().getSourceAsMap(),
                equalTo(fromRow[i].getResponse().getSourceAsMap())
            );
        }

        // The dictionary side and the escape side of the column, read as doc values rather than as source.
        for (String term : List.of("repeated-0", "repeated-7", "once-3", "once-311")) {
            assertSameHits(batched, sequential, QueryBuilders.termQuery("f", term), "term [" + term + "]");
        }
        assertSameHits(batched, sequential, QueryBuilders.existsQuery("f"), "exists");

        // A terms aggregation reads the column through its ordinals, which is the path a plain fetch never takes.
        assertResponse(
            prepareSearch(batched).setQuery(QueryBuilders.matchAllQuery())
                .addAggregation(new TermsAggregationBuilder("f_terms").field("f").size(50))
                .setSize(0),
            batchResponse -> assertResponse(
                prepareSearch(sequential).setQuery(QueryBuilders.matchAllQuery())
                    .addAggregation(new TermsAggregationBuilder("f_terms").field("f").size(50))
                    .setSize(0),
                rowResponse -> {
                    final Terms batchTerms = batchResponse.getAggregations().get("f_terms");
                    final Terms rowTerms = rowResponse.getAggregations().get("f_terms");
                    assertThat("terms aggregation buckets", bucketCounts(batchTerms), equalTo(bucketCounts(rowTerms)));
                }
            )
        );
    }

    /**
     * Documents over a vocabulary of terms seen many times and terms seen once. Single-valued documents,
     * documents holding several values in an order that is not sorted, documents with a null among their
     * values, and documents without the field at all.
     */
    private static Map<String, String> columnarSources(int numDocs) {
        final Map<String, String> sources = new LinkedHashMap<>();
        for (int i = 0; i < numDocs; i++) {
            final String id = "doc-" + i;
            final String repeated = "repeated-" + (i % 8);
            final String once = "once-" + i;
            sources.put(id, switch (i % 5) {
                case 0 -> "{\"f\":\"" + repeated + "\"}";
                case 1 -> "{\"f\":\"" + once + "\"}";
                case 2 -> "{\"f\":[\"" + once + "\",\"" + repeated + "\"]}";
                case 3 -> "{\"f\":[\"" + repeated + "\",null,\"" + once + "\"]}";
                default -> "{\"g\":\"no-f-here\"}";
            });
        }
        return sources;
    }

    private void assertSameHits(String batched, String sequential, QueryBuilder query, String what) {
        assertResponse(
            prepareSearch(batched).setQuery(query).setSize(0).setTrackTotalHits(true),
            fromBatch -> assertResponse(
                prepareSearch(sequential).setQuery(query).setSize(0).setTrackTotalHits(true),
                fromRow -> assertThat(
                    "hits for " + what,
                    fromBatch.getHits().getTotalHits().value(),
                    equalTo(fromRow.getHits().getTotalHits().value())
                )
            )
        );
    }

    private static Map<String, Long> bucketCounts(Terms terms) {
        final Map<String, Long> counts = new LinkedHashMap<>();
        for (Terms.Bucket bucket : terms.getBuckets()) {
            counts.put(bucket.getKeyAsString(), bucket.getDocCount());
        }
        return counts;
    }

    /** A columnar index with the ColumNAR codec on. */
    private void createColumnarCodecIndex(String index) throws IOException {
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("f").field("type", "keyword").endObject();
                    mapping.startObject("g").field("type", "keyword").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                )
                .setMapping(mapping)
        );
        ensureGreen(index);
    }

    public void testKeywordNormalizerBatchMatchesRowPath() throws IOException {
        assertKeywordNormalizerBatchMatchesRowPath(IndexVersion.current(), false);
    }

    // Strictly columnar indices make ignore_above inert from IGNORE_ABOVE_NO_OP_IN_COLUMNAR, so this runs on the last version before it.
    public void testKeywordNormalizerWithIgnoreAboveBatchMatchesRowPath() throws IOException {
        assertKeywordNormalizerBatchMatchesRowPath(
            IndexVersionUtils.getPreviousVersion(IndexVersions.IGNORE_ABOVE_NO_OP_IN_COLUMNAR),
            true
        );
    }

    private void assertKeywordNormalizerBatchMatchesRowPath(IndexVersion indexVersion, boolean ignoreAboveActive) throws IOException {
        final String batched = "test-keyword-normalizer-batched";
        final String sequential = "test-keyword-normalizer-sequential";

        createKeywordNormalizerIndex(batched, indexVersion);
        createKeywordNormalizerIndex(sequential, indexVersion);

        final int numDocs = 200;
        final Map<String, String> sources = new LinkedHashMap<>();
        long cmdZeroDocs = 0;
        long tagOneDocs = 0;
        for (int i = 0; i < numDocs; i++) {
            final String cmd = "Cmd-" + (i % 8) + ".EXE";
            final String once = "Once-" + i + ".Exe";
            sources.put("doc-" + i, switch (i % 5) {
                case 0 -> "{\"name\":\"" + cmd + "\",\"tag\":\"Tag-" + (i % 4) + "\"}";
                case 1 -> "{\"name\":\"" + once + "\"}";
                case 2 -> "{\"name\":[\"PowerShell-" + (i % 8) + ".exe\",\"SvcHost.EXE\"],\"tag\":[\"ALPHA\",\"Beta-" + (i % 3) + "\"]}";
                case 3 -> "{\"name\":[\"" + cmd + "\",null,\"" + once + "\"],\"tag\":\"TAG-" + (i % 4) + "\"}";
                default -> "{\"other\":\"no-name-here\"}";
            });
            if (i % 5 == 0 || i % 5 == 3) {
                cmdZeroDocs += i % 8 == 0 ? 1 : 0;
                tagOneDocs += i % 4 == 1 ? 1 : 0;
            }
        }
        // Longer than ignore_above on the fields and on the sub-field, so all three ignore their value where ignore_above is active.
        final String longName = "LongName".repeat(200);
        final String longTag = "LongTag".repeat(200);
        sources.put("doc-long", "{\"name\":\"" + longName + "\",\"tag\":\"" + longTag + "\"}");
        final String coordinatingNode = findCoordinatingNode();

        final Logger indexerLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Logger mapperLogger = LogManager.getLogger(ShardBatchMapper.class);
        final Level origIndexerLevel = indexerLogger.getLevel();
        final Level origMapperLevel = mapperLogger.getLevel();
        Loggers.setLevel(indexerLogger, Level.TRACE);
        Loggers.setLevel(mapperLogger, Level.DEBUG);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            // Either fallback re-indexes the documents on the row path, which would make the comparison below prove nothing.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "normalizer does not disable batch mapping",
                    ShardBatchMapper.class.getName(),
                    Level.DEBUG,
                    "columnar batch mapping disabled*"
                )
            );
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no batch mapping fallback",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed*"
                )
            );
            assertNoFailures(client(coordinatingNode).bulk(bulkOf(batched, sources)).actionGet());
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(indexerLogger, origIndexerLevel);
            Loggers.setLevel(mapperLogger, origMapperLevel);
        }

        // The same documents again with batch indexing off, so the row path is the oracle.
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false));
        try {
            assertNoFailures(client(coordinatingNode).bulk(bulkOf(sequential, sources)).actionGet());
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
        refresh(batched, sequential);

        for (String index : List.of(batched, sequential)) {
            assertHitCount(prepareSearch(index).setQuery(QueryBuilders.termQuery("name.caseless", "cmd-0.exe")).setSize(0), cmdZeroDocs);
            // Only the sub-field is normalized: the field itself keeps the case of the value.
            assertHitCount(prepareSearch(index).setQuery(QueryBuilders.termQuery("name", "Cmd-0.EXE")).setSize(0), cmdZeroDocs);
            assertHitCount(prepareSearch(index).setQuery(QueryBuilders.termQuery("name", "cmd-0.exe")).setSize(0), 0);
            assertHitCount(prepareSearch(index).setQuery(QueryBuilders.termQuery("tag", "tag-1")).setSize(0), tagOneDocs);
            // An ignored value is not indexed, and its field is recorded in _ignored.
            final long longDocs = ignoreAboveActive ? 0 : 1;
            final long ignoredDocs = ignoreAboveActive ? 1 : 0;
            assertHitCount(prepareSearch(index).setQuery(QueryBuilders.termQuery("name", longName)).setSize(0), longDocs);
            assertHitCount(
                prepareSearch(index).setQuery(QueryBuilders.termQuery("name.caseless", longName.toLowerCase(Locale.ROOT))).setSize(0),
                longDocs
            );
            assertHitCount(
                prepareSearch(index).setQuery(QueryBuilders.termQuery("tag", longTag.toLowerCase(Locale.ROOT))).setSize(0),
                longDocs
            );
            for (String field : List.of("name", "name.caseless", "tag")) {
                assertHitCount(prepareSearch(index).setQuery(QueryBuilders.termQuery("_ignored", field)).setSize(0), ignoredDocs);
            }
        }
        assertSameHits(batched, sequential, QueryBuilders.termQuery("name.caseless", "svchost.exe"), "caseless term in an array");
        assertSameHits(batched, sequential, QueryBuilders.termQuery("tag", "alpha"), "tag term in an array");
        assertSameHits(batched, sequential, QueryBuilders.existsQuery("name.caseless"), "caseless exists");
        assertSameHits(batched, sequential, QueryBuilders.existsQuery("tag"), "tag exists");
        assertSameHits(batched, sequential, QueryBuilders.matchQuery("name.text", "svchost.exe"), "text sub-field match");

        for (String field : List.of("name.caseless", "tag")) {
            assertResponse(
                prepareSearch(batched).addAggregation(new TermsAggregationBuilder("terms").field(field).size(numDocs)).setSize(0),
                batchResponse -> assertResponse(
                    prepareSearch(sequential).addAggregation(new TermsAggregationBuilder("terms").field(field).size(numDocs)).setSize(0),
                    rowResponse -> {
                        final Map<String, Long> batchBuckets = bucketCounts(batchResponse.getAggregations().get("terms"));
                        final Map<String, Long> rowBuckets = bucketCounts(rowResponse.getAggregations().get("terms"));
                        assertThat("terms aggregation on [" + field + "]", batchBuckets, equalTo(rowBuckets));
                        for (String term : batchBuckets.keySet()) {
                            assertThat("doc value of [" + field + "]", term, equalTo(term.toLowerCase(Locale.ROOT)));
                        }
                    }
                )
            );
        }

        final MultiGetRequest batchGets = new MultiGetRequest();
        final MultiGetRequest rowGets = new MultiGetRequest();
        for (String id : sources.keySet()) {
            batchGets.add(batched, id);
            rowGets.add(sequential, id);
        }
        final MultiGetItemResponse[] fromBatch = client().multiGet(batchGets).actionGet().getResponses();
        final MultiGetItemResponse[] fromRow = client().multiGet(rowGets).actionGet().getResponses();
        assertThat(fromBatch.length, equalTo(fromRow.length));
        for (int i = 0; i < fromBatch.length; i++) {
            final String id = fromBatch[i].getId();
            assertNull("batch path failed to read [" + id + "]: " + fromBatch[i].getFailure(), fromBatch[i].getFailure());
            assertNull("row path failed to read [" + id + "]: " + fromRow[i].getFailure(), fromRow[i].getFailure());
            assertThat(
                "source of [" + id + "]",
                fromBatch[i].getResponse().getSourceAsMap(),
                equalTo(fromRow[i].getResponse().getSourceAsMap())
            );
            if (id.equals("doc-long")) {
                final Map<String, Object> source = fromBatch[i].getResponse().getSourceAsMap();
                assertThat(source.get("name"), equalTo(longName));
                // An ignored value comes back as it was sent. An indexed one comes back from the normalized doc values.
                assertThat(source.get("tag"), equalTo(ignoreAboveActive ? longTag : longTag.toLowerCase(Locale.ROOT)));
            }
        }
    }

    // The shape of process.name in the Elastic Endpoint mappings, and a field that has a normalizer of its own.
    private void createKeywordNormalizerIndex(String index, IndexVersion indexVersion) throws IOException {
        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("name").field("type", "keyword").field("ignore_above", 1024);
                    {
                        mapping.startObject("fields");
                        mapping.startObject("caseless")
                            .field("type", "keyword")
                            .field("normalizer", "lowercase")
                            .field("ignore_above", 1024)
                            .endObject();
                        mapping.startObject("text").field("type", "text").endObject();
                        mapping.endObject();
                    }
                    mapping.endObject();
                    mapping.startObject("tag")
                        .field("type", "keyword")
                        .field("normalizer", "lowercase")
                        .field("ignore_above", 1024)
                        .endObject();
                    mapping.startObject("other").field("type", "keyword").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexMetadata.SETTING_VERSION_CREATED, indexVersion)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);
    }

    /**
     * End-to-end test for columnar batch indexing of object-form geo_points. Bulk-indexes several
     * points into a {@link IndexMode#COLUMNAR} index, then asserts that {@code geo_bounding_box}
     * and {@code geo_distance} queries return the expected hits.
     * <p>
     * The field is left at its strict-columnar defaults ({@code index: false}, {@code doc_values: true}),
     * so queries fall through to the doc-values path ({@code LatLonDocValuesField.newSlowGeometryQuery})
     * — confirming that the packed-long encoding matches what the row path produces.
     */
    public void testColumnarGeoPointBatchMode() throws IOException {
        final String index = "test-columnar-geo-point";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("name").field("type", "keyword").endObject();
                    // geo_point without index=true: the columnar path emits a SORTED_NUMERIC DV column.
                    mapping.startObject("loc").field("type", "geo_point").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 2)
                        .put("index.number_of_replicas", 1)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        final String coordinatingNode = findCoordinatingNode();

        // Index a handful of well-known cities using object-form geo_points.
        final BulkRequest bulkRequest = new BulkRequest();
        bulkRequest.add(
            new IndexRequest(index).id("london")
                .source("{\"name\":\"London\",\"loc\":{\"lat\":51.5074,\"lon\":-0.1278}}", XContentType.JSON)
                .opType(DocWriteRequest.OpType.CREATE)
        );
        bulkRequest.add(
            new IndexRequest(index).id("paris")
                .source("{\"name\":\"Paris\",\"loc\":{\"lat\":48.8566,\"lon\":2.3522}}", XContentType.JSON)
                .opType(DocWriteRequest.OpType.CREATE)
        );
        bulkRequest.add(
            new IndexRequest(index).id("tokyo")
                .source("{\"name\":\"Tokyo\",\"loc\":{\"lat\":35.6762,\"lon\":139.6503}}", XContentType.JSON)
                .opType(DocWriteRequest.OpType.CREATE)
        );
        // One doc with the field absent — verifies sparse-column handling.
        bulkRequest.add(
            new IndexRequest(index).id("unknown").source("{\"name\":\"Unknown\"}", XContentType.JSON).opType(DocWriteRequest.OpType.CREATE)
        );

        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origLevel = batchLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "geo_point batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );

            final BulkResponse response = client(coordinatingNode).bulk(bulkRequest).actionGet();
            assertNoFailures(response);
            assertThat(response.getItems().length, equalTo(4));
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origLevel);
        }

        refresh(index);

        // geo_bounding_box over Europe: London and Paris, but not Tokyo or unknown.
        assertResponse(
            prepareSearch(index).setQuery(new GeoBoundingBoxQueryBuilder("loc").setCorners(55.0, -5.0, 45.0, 10.0)).setSize(10),
            searchResponse -> {
                assertNoFailures(searchResponse);
                final long hits = searchResponse.getHits().getTotalHits().value();
                assertThat("expected London and Paris within the bounding box", hits, equalTo(2L));
            }
        );

        // geo_distance: points within 200 km of Paris — only Paris itself.
        assertResponse(
            prepareSearch(index).setQuery(new GeoDistanceQueryBuilder("loc").point(48.8566, 2.3522).distance("200km")).setSize(10),
            searchResponse -> {
                assertNoFailures(searchResponse);
                assertThat("expected only Paris within 200 km", searchResponse.getHits().getTotalHits().value(), equalTo(1L));
                assertThat(searchResponse.getHits().getHits()[0].getId(), equalTo("paris"));
            }
        );
    }

    /**
     * Regression test for the columnar-column overlap hazard: a mixed bulk request containing both
     * object-form ({@code {"loc":{…}}}) and string-form ({@code {"loc":"lat,lon"}}) geo_points in the
     * same batch must not produce a hard Lucene failure. The batch falls back to the row path and all
     * documents are indexed correctly.
     */
    public void testColumnarGeoPointMixedShapesFallBackCleanly() throws IOException {
        final String index = "test-columnar-geo-point-mixed";

        XContentBuilder mapping = JsonXContent.contentBuilder();
        mapping.startObject();
        {
            mapping.startObject("_doc");
            {
                mapping.field("dynamic", "strict");
                mapping.startObject("properties");
                {
                    mapping.startObject("loc").field("type", "geo_point").endObject();
                }
                mapping.endObject();
            }
            mapping.endObject();
        }
        mapping.endObject();

        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);

        final String coordinatingNode = findCoordinatingNode();

        final BulkRequest bulkRequest = new BulkRequest();
        // Object form — encodes as loc.lat / loc.lon sub-leaves: goes to mapColumnGroupBatch.
        bulkRequest.add(
            new IndexRequest(index).id("obj")
                .source("{\"loc\":{\"lat\":51.5074,\"lon\":-0.1278}}", XContentType.JSON)
                .opType(DocWriteRequest.OpType.CREATE)
        );
        // String form — encodes as a STRING leaf at loc: goes to doMapColumnBatch, which throws UOE.
        // That causes the entire batch to fall back; both docs end up indexed by the row path.
        bulkRequest.add(
            new IndexRequest(index).id("str")
                .source("{\"loc\":\"48.8566,2.3522\"}", XContentType.JSON)
                .opType(DocWriteRequest.OpType.CREATE)
        );

        final BulkResponse response = client(coordinatingNode).bulk(bulkRequest).actionGet();
        assertNoFailures(response);
        assertThat(response.getItems().length, equalTo(2));

        refresh(index);
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat("both docs should be indexed after fallback", searchResponse.getHits().getTotalHits().value(), equalTo(2L));
        });
    }

    /**
     * A leaf array with more elements than fit in a sorted doc value ({@code IndexWriter.MAX_TERM_LENGTH} bytes of encoded
     * offsets) cannot be indexed through the columnar path: {@code ColumnarOffsetsBuilder} bails out, the batch falls back to
     * the row path, and only that document is rejected, with an explicit error instead of Lucene's. The other documents in
     * the bulk request are indexed by the row path, with their array order intact.
     */
    public void testColumnarOversizedArrayOffsetsRejectOnlyThatDocument() throws IOException {
        final String index = "test-columnar-oversized-offsets";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
                )
                .setMapping("""
                    {"dynamic":"strict","properties":{"n":{"type":"long"}}}""")
        );
        ensureGreen(index);
        final String coordinatingNode = findCoordinatingNode();

        final Map<String, String> sources = new LinkedHashMap<>();
        final int numDocs = between(3, 10);
        for (int i = 0; i < numDocs; i++) {
            // Out-of-order values with duplicates, so the offsets sidecar carries real ordering information.
            sources.put("doc-" + i, "{\"n\":[3,1,3,2," + i + "]}");
        }
        // One more slot than the limit guarantees the encoded offsets exceed it, since every slot takes at least one byte.
        final StringBuilder oversized = new StringBuilder("{\"n\":[");
        final int numSlots = IndexWriter.MAX_TERM_LENGTH + between(1, 500);
        for (int i = 0; i < numSlots; i++) {
            oversized.append(i == 0 ? "" : ",").append(randomInt(3));
        }
        oversized.append("]}");
        sources.put("oversized", oversized.toString());

        final BulkResponse response;
        try (var mockLog = MockLog.capture(ShardBatchMapper.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "columnar batch mapping bails out",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed on *, falling back"
                )
            );
            response = client(coordinatingNode).bulk(bulkOf(index, sources)).actionGet();
            mockLog.assertAllExpectationsMatched();
        }

        assertTrue(response.hasFailures());
        for (BulkItemResponse item : response.getItems()) {
            if (item.getId().equals("oversized")) {
                assertTrue("oversized array must be rejected, but got: " + item.getResponse(), item.isFailed());
                assertThat(item.getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));
                assertThat(item.getFailure().getMessage(), containsString("encoded offsets of field [n.offsets] are too large to store"));
                assertThat(item.getFailure().getMessage(), containsString("cannot be preserved in [_ignored_source]"));
            } else {
                assertFalse(item.getFailureMessage(), item.isFailed());
            }
        }

        refresh(index);
        assertResponse(prepareSearch(index).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), searchResponse -> {
            assertNoFailures(searchResponse);
            assertThat(searchResponse.getHits().getTotalHits().value(), equalTo((long) numDocs));
        });
        // A document the row path indexed after the fallback still reproduces its array order and duplicates.
        var getResponse = client().get(new GetRequest(index).id("doc-0")).actionGet();
        assertTrue(getResponse.isExists());
        assertThat(getResponse.getSourceAsMap().get("n"), equalTo(List.of(3, 1, 3, 2, 0)));
    }

    private static final List<String> MALFORMED_NUMBER_FIELDS = List.of("n_byte", "n_int", "n_long", "n_float", "n_half", "n_double");

    private void createMalformedNumbersIndex(String index) throws IOException {
        createMalformedNumbersIndex(index, false);
    }

    /**
     * With {@code recordOffsets}, the fields allow multiple values and so record offsets, which sends a malformed value to the row path.
     */
    private void createMalformedNumbersIndex(String index, boolean recordOffsets) throws IOException {
        final XContentBuilder mapping = JsonXContent.contentBuilder().startObject().startObject("_doc").field("dynamic", "strict");
        mapping.startObject("properties");
        final Map<String, String> types = Map.of(
            "n_byte",
            "byte",
            "n_int",
            "integer",
            "n_long",
            "long",
            "n_float",
            "float",
            "n_half",
            "half_float",
            "n_double",
            "double"
        );
        for (String field : MALFORMED_NUMBER_FIELDS) {
            mapping.startObject(field).field("type", types.get(field)).field("ignore_malformed", true).endObject();
        }
        mapping.endObject().endObject().endObject();
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                        .put(FieldMapper.DOC_VALUES_MULTI_VALUE_SETTING.getKey(), recordOffsets)
                )
                .setMapping(mapping)
        );
        ensureGreen(index);
    }

    /**
     * Malformed numbers in a columnar index are ignored by the batch path itself, not by a fallback to the row path: the same documents
     * indexed with batch indexing on and off agree on what is ignored, what is indexed and what synthetic {@code _source} gives back.
     * The fields see numbers, quoted numbers, text, values out of range and a number too large for a long, so that their columns are a
     * mix of the kinds the batch converts row by row.
     */
    public void testMalformedNumbersBatchMatchesRowPath() throws IOException {
        final String batched = "test-malformed-numbers-batched";
        final String sequential = "test-malformed-numbers-sequential";
        createMalformedNumbersIndex(batched);
        createMalformedNumbersIndex(sequential);

        final Map<String, String> sources = new LinkedHashMap<>();
        sources.put("valid", """
            {"n_byte":3,"n_int":2,"n_long":1,"n_float":1.5,"n_half":1.5,"n_double":1.5}""");
        sources.put("text", """
            {"n_byte":"z","n_int":"x","n_long":"N/A","n_float":"abc","n_half":"?","n_double":"junk"}""");
        sources.put("out_of_range", """
            {"n_byte":300,"n_int":3000000000,"n_long":1e30,"n_half":70000.5,"n_double":1.5}""");
        // The JSON path keeps what a float or half_float field ignores as a float, which loses it; the batch keeps the double, as the
        // fallback row path does. The batch indexing that is switched off below parses the JSON, so it is no oracle for this document.
        sources.put("exact_double", """
            {"n_float":1e50,"n_half":70000.123456789}""");
        sources.put("too_big_for_long", """
            {"n_long":9223372036854775808,"n_byte":1.5,"n_int":1e30}""");
        sources.put("quoted", """
            {"n_byte":"7","n_int":"6","n_long":"5","n_float":"2.5","n_half":"2.5","n_double":"3.5"}""");
        sources.put("one_field", """
            {"n_byte":4}""");
        final String coordinatingNode = findCoordinatingNode();

        final Logger indexerLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Logger mapperLogger = LogManager.getLogger(ShardBatchMapper.class);
        final Level origIndexerLevel = indexerLogger.getLevel();
        final Level origMapperLevel = mapperLogger.getLevel();
        Loggers.setLevel(indexerLogger, Level.TRACE);
        Loggers.setLevel(mapperLogger, Level.DEBUG);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            // A fallback would index the documents on the row path, which would make the comparison below prove nothing.
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "malformed numbers do not disable batch mapping",
                    ShardBatchMapper.class.getName(),
                    Level.DEBUG,
                    "columnar batch mapping disabled*"
                )
            );
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no batch mapping fallback",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed*"
                )
            );
            assertNoFailures(client(coordinatingNode).bulk(bulkOf(batched, sources)).actionGet());
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(indexerLogger, origIndexerLevel);
            Loggers.setLevel(mapperLogger, origMapperLevel);
        }

        // The same documents again with batch indexing off, so the row path is the oracle.
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false));
        try {
            assertNoFailures(client(coordinatingNode).bulk(bulkOf(sequential, sources)).actionGet());
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
        refresh(batched, sequential);

        // Something was ignored, so the comparison is not between two indices that ignored nothing.
        assertHitCount(prepareSearch(batched).setQuery(QueryBuilders.termQuery("_ignored", "n_long")).setSize(0), 3);
        for (String id : sources.keySet()) {
            if (id.equals("exact_double")) {
                continue;
            }
            final Map<String, Object> expected = new LinkedHashMap<>(sourceOf(sequential, id));
            if (id.equals("too_big_for_long")) {
                // The encoder holds a number too large for a long as a string, so the batch and the fallback row path give it back as
                // text where the JSON gives a number. Until the encoder tells the two apart
                // (https://github.com/elastic/elasticsearch/issues/169525), the value is compared by its digits.
                expected.computeIfPresent("n_long", (field, value) -> value.toString());
            }
            assertThat("_source of [" + id + "]", sourceOf(batched, id), equalTo(expected));
        }
        assertThat(sourceOf(batched, "exact_double"), equalTo(Map.of("n_float", 1e50, "n_half", 70000.123456789)));
        for (String field : MALFORMED_NUMBER_FIELDS) {
            assertSameHits(batched, sequential, QueryBuilders.termQuery("_ignored", field), "ignored " + field);
            assertSameHits(batched, sequential, QueryBuilders.existsQuery(field), "exists " + field);
            assertSameHits(batched, sequential, QueryBuilders.rangeQuery(field).gte(-100).lte(100), "range " + field);
        }
        assertSameHits(batched, sequential, QueryBuilders.termQuery("n_half", 1.5), "half_float term");
        assertSameHits(batched, sequential, QueryBuilders.termQuery("n_long", 5), "long term from a quoted number");
    }

    /**
     * The same malformed floating point numbers as {@code exact_double} of {@link #testMalformedNumbersBatchMatchesRowPath}, in a chunk
     * that really falls back, which is what the batch path is held to: the field records offsets, which a batch cannot record for a
     * malformed value, so the shard refuses the batch and indexes each document on the row path from its row. The fallback keeps the
     * numbers as doubles, where the JSON path would keep a float, which loses them.
     */
    public void testMalformedFloatsOnAFallbackAreKeptAsDoubles() throws IOException {
        final String index = "test-malformed-floats-fallback";
        createMalformedNumbersIndex(index, true);

        final Map<String, String> sources = new LinkedHashMap<>();
        sources.put("exact_double", """
            {"n_float":1e50,"n_half":70000.123456789}""");
        sources.put("text", """
            {"n_float":"abc","n_half":"?"}""");

        final Logger mapperLogger = LogManager.getLogger(ShardBatchMapper.class);
        final Level origMapperLevel = mapperLogger.getLevel();
        Loggers.setLevel(mapperLogger, Level.DEBUG);
        try (var mockLog = MockLog.capture(ShardBatchMapper.class)) {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "the batch is refused",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed on *, falling back"
                )
            );
            assertNoFailures(client(findCoordinatingNode()).bulk(bulkOf(index, sources)).actionGet());
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(mapperLogger, origMapperLevel);
        }
        refresh(index);

        assertThat(sourceOf(index, "exact_double"), equalTo(Map.of("n_float", 1e50, "n_half", 70000.123456789)));
        assertThat(sourceOf(index, "text"), equalTo(Map.of("n_float", "abc", "n_half", "?")));
        assertHitIds(index, QueryBuilders.termQuery("_ignored", "n_float"), "exact_double", "text");
        assertHitIds(index, QueryBuilders.termQuery("_ignored", "n_half"), "exact_double", "text");
    }

    /**
     * An index that is neither columnar nor time-series is not indexed by the columnar batch path, so the batch falls back to the row path,
     * which parses each document in place from its row with {@code SourceRowXContentParser}. That parser must treat a value a mapper
     * cannot use the way the JSON parser does: the mapper ignores it when it is a scalar, and the document is rejected when it is not.
     * The wrong answer was to hand the mapper a value left over from an earlier token, or a number wrapped around by a narrowing cast.
     * Every document is checked through the real bulk API with batch indexing on: what is ignored and indexed, and what {@code _source}
     * gives back for it.
     */
    public void testMalformedValuesOnTheRowPathAreIgnoredAsFromJson() throws IOException {
        final String index = "test-row-path-malformed";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put("index.mapping.source.mode", "synthetic")
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping("""
                    {
                      "dynamic": "strict",
                      "properties": {
                        "name": { "type": "keyword" },
                        "int_field": { "type": "integer", "ignore_malformed": true },
                        "short_field": { "type": "short", "ignore_malformed": true },
                        "double_field": { "type": "double", "ignore_malformed": true },
                        "bool_field": { "type": "boolean", "ignore_malformed": true }
                      }
                    }
                    """)
        );
        ensureGreen(index);

        final Map<String, String> sources = new LinkedHashMap<>();
        sources.put("valid", """
            {"name":"a","int_field":5,"short_field":7,"double_field":1.5,"bool_field":true}""");
        // A boolean where a number is expected.
        sources.put("bool_for_numbers", """
            {"name":"b","int_field":false,"double_field":true}""");
        // Numbers too big for the field, which a plain cast would have wrapped around into a value that is indexed.
        sources.put("too_big", """
            {"name":"c","int_field":3000000000,"short_field":70000}""");
        sources.put("text", """
            {"name":"d","int_field":"int garbage","bool_field":"bool garbage"}""");
        sources.put("number_for_bool", """
            {"name":"e","bool_field":5}""");
        // An object cannot be ignored. The second element is read while the parser has just left a number.
        sources.put("object", """
            {"name":"f","int_field":[7,{"x":1}]}""");

        final BulkResponse response = client(findCoordinatingNode()).bulk(bulkOf(index, sources)).actionGet();
        final Map<String, BulkItemResponse> items = new LinkedHashMap<>();
        for (BulkItemResponse item : response.getItems()) {
            items.put(item.getId(), item);
        }
        for (String id : List.of("valid", "bool_for_numbers", "too_big", "text", "number_for_bool")) {
            assertFalse("[" + id + "] failed: " + items.get(id).getFailureMessage(), items.get(id).isFailed());
        }
        assertTrue("an object where a number is expected is rejected", items.get("object").isFailed());
        assertThat(items.get("object").getFailureMessage(), containsString("failed to parse field [int_field] of type [integer]"));

        refresh(index);
        // Synthetic source gives back what was ignored as it was sent.
        assertThat(
            sourceOf(index, "valid"),
            equalTo(Map.of("name", "a", "int_field", 5, "short_field", 7, "double_field", 1.5, "bool_field", true))
        );
        assertThat(sourceOf(index, "bool_for_numbers"), equalTo(Map.of("name", "b", "int_field", false, "double_field", true)));
        assertThat(sourceOf(index, "too_big"), equalTo(Map.of("name", "c", "int_field", 3000000000L, "short_field", 70000)));
        assertThat(sourceOf(index, "text"), equalTo(Map.of("name", "d", "int_field", "int garbage", "bool_field", "bool garbage")));
        assertThat(sourceOf(index, "number_for_bool"), equalTo(Map.of("name", "e", "bool_field", 5)));

        // The valid document is indexed under its values, and none of the others are indexed under a value they did not have.
        assertHitIds(index, QueryBuilders.termQuery("int_field", 5), "valid");
        assertHitIds(index, QueryBuilders.termQuery("short_field", 7), "valid");
        assertHitIds(index, QueryBuilders.termQuery("bool_field", true), "valid");
        assertHitIds(index, QueryBuilders.rangeQuery("int_field").gte(Integer.MIN_VALUE).lte(Integer.MAX_VALUE), "valid");
        assertHitIds(index, QueryBuilders.rangeQuery("double_field").gte(-1e300).lte(1e300), "valid");
        assertHitIds(index, QueryBuilders.existsQuery("_ignored"), "bool_for_numbers", "too_big", "text", "number_for_bool");
    }

    /**
     * Without {@code ignore_malformed}, a value a numeric or boolean field cannot hold must reject the document with a parse error
     * (a 400), as it does from JSON. A field that is not mapped for columnar parsing, as every field of an index that is not in a
     * columnar or time series mode is not, is parsed from its row by {@code SourceRowXContentParser}, which used to narrow with a plain
     * cast: {@code 70000} became the short {@code 4464}, and the document was indexed under a value it never had. A boolean field given
     * an object did not consume it, so the document was rejected for the wrong reason (the object was taken for an unmapped field).
     * The valid document in the same bulk request is indexed.
     */
    public void testValuesThatDoNotFitAreRejectedOnTheRowPathNotWrappedAround() throws IOException {
        final String index = "test-row-path-no-wraparound";
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                )
                .setMapping("""
                    {
                      "dynamic": "strict",
                      "properties": {
                        "name": { "type": "keyword" },
                        "int_field": { "type": "integer" },
                        "short_field": { "type": "short" },
                        "long_field": { "type": "long" },
                        "bool_field": { "type": "boolean" }
                      }
                    }
                    """)
        );
        ensureGreen(index);

        final Map<String, String> sources = new LinkedHashMap<>();
        sources.put("valid", """
            {"name":"a","int_field":2147483647,"short_field":-32768,"long_field":9223372036854775807,"bool_field":true}""");
        // Each of these used to be indexed, as 4464, -1294967296 and Long.MAX_VALUE.
        sources.put("short_too_big", """
            {"name":"b","short_field":70000}""");
        sources.put("int_too_big", """
            {"name":"c","int_field":3000000000}""");
        sources.put("long_too_big", """
            {"name":"d","long_field":1.0E19}""");
        // A control: this was rejected correctly before, and must stay so.
        sources.put("bool_for_int", """
            {"name":"e","int_field":false}""");
        // Used to be rejected for the wrong reason: the object was not consumed, and was read as an unmapped field.
        sources.put("object_for_bool", """
            {"name":"f","bool_field":{"object":"wow"}}""");

        final BulkResponse response = client(findCoordinatingNode()).bulk(bulkOf(index, sources)).actionGet();
        final Map<String, BulkItemResponse> items = new LinkedHashMap<>();
        for (BulkItemResponse item : response.getItems()) {
            items.put(item.getId(), item);
        }
        assertFalse("[valid] failed: " + items.get("valid").getFailureMessage(), items.get("valid").isFailed());
        final Map<String, String> rejected = Map.of(
            "short_too_big",
            "failed to parse field [short_field] of type [short]",
            "int_too_big",
            "failed to parse field [int_field] of type [integer]",
            "long_too_big",
            "failed to parse field [long_field] of type [long]",
            "bool_for_int",
            "failed to parse field [int_field] of type [integer]",
            "object_for_bool",
            "failed to parse field [bool_field] of type [boolean]"
        );
        // Collect every difference, so that a failure shows which documents were handled wrongly.
        final List<String> problems = new ArrayList<>();
        rejected.forEach((id, expectedMessage) -> {
            final BulkItemResponse item = items.get(id);
            if (item.isFailed() == false) {
                problems.add("[" + id + "] was indexed, not rejected");
            } else if (item.getFailureMessage().contains(expectedMessage) == false
                || item.getFailure().getStatus() != RestStatus.BAD_REQUEST) {
                    problems.add("[" + id + "] failed with " + item.getFailure().getStatus() + ": " + item.getFailureMessage());
                }
        });
        assertThat(problems, equalTo(List.of()));

        refresh(index);
        assertHitIds(index, QueryBuilders.matchAllQuery(), "valid");
        // Nothing was indexed under the value a cast would have wrapped it to.
        assertHitIds(index, QueryBuilders.termQuery("short_field", 4464));
        assertHitIds(index, QueryBuilders.termQuery("int_field", -1294967296));
        assertHitIds(index, QueryBuilders.termQuery("long_field", Long.MAX_VALUE), "valid");
    }

    /**
     * A mapping with a {@code nested} field keeps batch indexing, for a batch that has nested values and for one that has none
     * (Phase 1 of elastic/elasticsearch#167077).
     */
    public void testNestedMappingTakesBatchMode() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR, IndexMode.VECTORDB_COLUMNAR);
        final SourceFieldMapper.Mode sourceMode = randomFrom(SourceFieldMapper.Mode.SYNTHETIC, SourceFieldMapper.Mode.COLUMNAR_STORED);
        final String withNested = "test-nested-batched-values";
        final String rootOnly = "test-nested-root-only";
        createNestedIndex(withNested, mode, sourceMode);
        createNestedIndex(rootOnly, mode, sourceMode);

        assertNestedBulkIsBatched(withNested, nestedSources(mode, 20));
        final Map<String, String> rootOnlySources = new LinkedHashMap<>();
        for (int i = 0; i < 20; i++) {
            rootOnlySources.put("doc-" + i, withTimestamp(mode, "\"host\":\"host-" + i + "\""));
        }
        assertNestedBulkIsBatched(rootOnly, rootOnlySources);

        refresh(withNested, rootOnly);
        assertResponse(prepareSearch(withNested).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), response -> {
            // Only the root documents count here: the search does not see the child documents.
            assertThat(response.getHits().getTotalHits().value(), equalTo(20L));
        });
        assertResponse(prepareSearch(rootOnly).setQuery(QueryBuilders.matchAllQuery()).setSize(0).setTrackTotalHits(true), response -> {
            assertThat(response.getHits().getTotalHits().value(), equalTo(20L));
        });
    }

    /**
     * What a nested mapping does on the sequential path, which the batch path must match once it takes nested values: {@code _source},
     * nested queries and {@code inner_hits}. The second index is written with batch indexing off, so the write path is the one thing
     * that changes between the two, and the sequential path is the oracle. The batch path must take the first index, which the test
     * asserts through its log.
     */
    public void testNestedBatchMatchesRowPath() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.LOGSDB_COLUMNAR, IndexMode.VECTORDB_COLUMNAR);
        final SourceFieldMapper.Mode sourceMode = randomFrom(SourceFieldMapper.Mode.SYNTHETIC, SourceFieldMapper.Mode.COLUMNAR_STORED);
        final String batched = "test-nested-batched";
        final String sequential = "test-nested-sequential";
        createNestedIndex(batched, mode, sourceMode);
        createNestedIndex(sequential, mode, sourceMode);

        final Map<String, String> sources = nestedSources(mode, 50);
        sources.put("doc-control", crossChildControlSource(mode));
        final String coordinatingNode = findCoordinatingNode();
        assertNestedBulkIsBatched(batched, sources);
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false));
        try {
            assertNoFailures(client(coordinatingNode).bulk(bulkOf(sequential, sources)).actionGet());
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }
        refresh(batched, sequential);

        for (String id : sources.keySet()) {
            assertThat("source of [" + id + "]", sourceOf(batched, id), equalTo(sourceOf(sequential, id)));
        }

        final QueryBuilder byAuthor = QueryBuilders.nestedQuery(
            "comments",
            QueryBuilders.termQuery("comments.author", "author-1"),
            ScoreMode.None
        );
        assertSameHits(batched, sequential, byAuthor, "nested term query");
        final QueryBuilder authorWithManyVotes = QueryBuilders.nestedQuery(
            "comments",
            QueryBuilders.boolQuery()
                .must(QueryBuilders.termQuery("comments.author", "author-1"))
                .must(QueryBuilders.rangeQuery("comments.votes").gte(2)),
            ScoreMode.None
        );
        assertSameHits(batched, sequential, authorWithManyVotes, "nested bool query within one child");

        // Comparing the two indices cannot tell if both are wrong in the same way. In "doc-control" no single child has author-1 and
        // at least 2 votes, although one child has the author and another child has the votes, so a predicate that is evaluated across
        // children matches it. It has to stay out of the hits on both indices, and its children have to be visible one by one.
        final QueryBuilder onlyControl = QueryBuilders.idsQuery().addIds("doc-control");
        final QueryBuilder authorWithFewVotes = QueryBuilders.nestedQuery(
            "comments",
            QueryBuilders.boolQuery()
                .must(QueryBuilders.termQuery("comments.author", "author-1"))
                .must(QueryBuilders.rangeQuery("comments.votes").lte(1)),
            ScoreMode.None
        );
        for (String index : List.of(batched, sequential)) {
            assertHitIds(index, QueryBuilders.boolQuery().must(authorWithManyVotes).filter(onlyControl));
            assertHitIds(index, QueryBuilders.boolQuery().must(authorWithFewVotes).filter(onlyControl), "doc-control");
        }
        assertSameHits(batched, sequential, QueryBuilders.termQuery("host", "host-3"), "root term query");
        assertSameHits(batched, sequential, QueryBuilders.matchAllQuery(), "match all");

        // inner_hits name the matching children by their position within the nested field, in source order.
        final QueryBuilder withInnerHits = QueryBuilders.nestedQuery(
            "comments",
            QueryBuilders.existsQuery("comments.author"),
            ScoreMode.None
        ).innerHit(new InnerHitBuilder().setSize(10).addSort(SortBuilders.fieldSort("comments.votes").order(SortOrder.ASC)));
        assertThat("inner_hits", innerHits(batched, withInnerHits), equalTo(innerHits(sequential, withInnerHits)));
    }

    /** An inner hit of a nested field: where the child sits within the nested field, and its {@code _source}. */
    private record InnerHit(String nestedField, int offset, Map<String, Object> source) {}

    /**
     * For every matching root document, its {@code comments} inner hits in the order they come back, each with its nested field and
     * offset, because the offset is the only difference between children with the same source.
     */
    private Map<String, List<InnerHit>> innerHits(String index, QueryBuilder query) {
        final Map<String, List<InnerHit>> result = new TreeMap<>();
        assertResponse(prepareSearch(index).setQuery(query).setSize(100), response -> {
            for (SearchHit hit : response.getHits().getHits()) {
                final List<InnerHit> children = new ArrayList<>();
                for (SearchHit inner : hit.getInnerHits().get("comments").getHits()) {
                    final SearchHit.NestedIdentity identity = inner.getNestedIdentity();
                    children.add(new InnerHit(identity.getField().string(), identity.getOffset(), inner.getSourceAsMap()));
                }
                result.put(hit.getId(), children);
            }
        });
        return result;
    }

    /**
     * In {@code logsdb_columnar}, which has an index sort, a bulk without nested values is written by {@code addBatch}, and a bulk with
     * nested values by {@code addDocuments} as blocks, into the same shard. A sorted merge of them must keep the blocks, which needs
     * the parent field on every root document. The twin index, written with batch indexing off, is the oracle.
     */
    public void testNestedBlocksAndFlatDocumentsSurviveASortedMerge() throws IOException {
        final IndexMode mode = IndexMode.LOGSDB_COLUMNAR;
        final SourceFieldMapper.Mode sourceMode = randomFrom(SourceFieldMapper.Mode.SYNTHETIC, SourceFieldMapper.Mode.COLUMNAR_STORED);
        final String batched = "test-nested-sorted-merge-batched";
        final String sequential = "test-nested-sorted-merge-sequential";
        createNestedIndex(batched, mode, sourceMode);
        createNestedIndex(sequential, mode, sourceMode);

        // The sort key is @timestamp, so each bulk gets timestamps that interleave with the other two: flat-a is every 4th second, flat-b
        // every 4th second plus 2, and the nested bulk the odd seconds. The segments are then not in order, and the merge reorders blocks.
        final Map<String, String> flatA = new LinkedHashMap<>();
        final Map<String, String> flatB = new LinkedHashMap<>();
        for (int i = 0; i < 10; i++) {
            final String host = "\"host\":\"host-" + (i % 7) + "\"";
            flatA.put("flat-a-" + i, withTimestamp(mode, host).replace(DEFAULT_TIMESTAMP, timestampAtSecond(4 * i)));
            flatB.put("flat-b-" + i, withTimestamp(mode, host).replace(DEFAULT_TIMESTAMP, timestampAtSecond(4 * i + 2)));
        }
        final Map<String, String> nested = new LinkedHashMap<>();
        int nestedIdx = 0;
        for (Map.Entry<String, String> doc : nestedSources(mode, 20).entrySet()) {
            nested.put(doc.getKey(), doc.getValue().replace(DEFAULT_TIMESTAMP, timestampAtSecond(2 * nestedIdx++ + 1)));
        }
        final List<Map<String, String>> bulks = List.of(flatA, nested, flatB);

        final String coordinatingNode = findCoordinatingNode();
        for (Map<String, String> bulk : bulks) {
            assertNestedBulkIsBatched(batched, bulk);
            refresh(batched);
        }
        updateClusterSettings(Settings.builder().put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), false));
        try {
            for (Map<String, String> bulk : bulks) {
                assertNoFailures(client(coordinatingNode).bulk(bulkOf(sequential, bulk)).actionGet());
                refresh(sequential);
            }
        } finally {
            updateClusterSettings(Settings.builder().putNull(BatchIndexingEnabled.BATCH_INDEXING.getKey()));
        }

        assertNoFailures(indicesAdmin().prepareForceMerge(batched, sequential).setMaxNumSegments(1).get());
        refresh(batched, sequential);

        final QueryBuilder byAuthor = QueryBuilders.nestedQuery(
            "comments",
            QueryBuilders.termQuery("comments.author", "author-1"),
            ScoreMode.None
        );
        assertSameHits(batched, sequential, byAuthor, "nested term query after the merge");
        assertSameHits(batched, sequential, QueryBuilders.matchAllQuery(), "match all after the merge");
        for (String id : nested.keySet()) {
            assertThat("source of [" + id + "]", sourceOf(batched, id), equalTo(sourceOf(sequential, id)));
        }
    }

    /** Bulk-indexes {@code sources} and asserts that the batch path indexed them, without a failed batch mapping. */
    private void assertNestedBulkIsBatched(String index, Map<String, String> sources) {
        final Logger indexerLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Level origIndexerLevel = indexerLogger.getLevel();
        Loggers.setLevel(indexerLogger, Level.TRACE);
        try (var mapperLog = MockLog.capture(ShardBatchMapper.class); var indexerLog = MockLog.capture(ShardBatchIndexer.class)) {
            mapperLog.addExpectation(
                new MockLog.UnseenEventExpectation(
                    "no failed batch mapping",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed*"
                )
            );
            indexerLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            final BulkResponse response = client(findCoordinatingNode()).bulk(bulkOf(index, sources)).actionGet();
            assertNoFailures(response);
            assertThat(response.getItems().length, equalTo(sources.size()));
            mapperLog.assertAllExpectationsMatched();
            indexerLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(indexerLogger, origIndexerLevel);
        }
    }

    private void createNestedIndex(String index, IndexMode mode, SourceFieldMapper.Mode sourceMode) {
        final String timestamp = mode == IndexMode.LOGSDB_COLUMNAR ? "\"@timestamp\": { \"type\": \"date\" }," : "";
        final String mapping = Strings.format("""
            {
                "properties": {
                    %s
                    "host": { "type": "keyword" },
                    "comments": {
                        "type": "nested",
                        "properties": {
                            "author": { "type": "keyword" },
                            "votes": { "type": "long" }
                        }
                    }
                }
            }
            """, timestamp);
        assertAcked(
            indicesAdmin().prepareCreate(index)
                .setSettings(
                    Settings.builder()
                        .put("index.number_of_shards", 1)
                        .put("index.number_of_replicas", 0)
                        .put(IndexSettings.MODE.getKey(), mode.getName())
                        .put(IndexSettings.INDEX_MAPPER_SOURCE_MODE_SETTING.getKey(), sourceMode.toString())
                )
                .setMapping(mapping)
        );
        ensureGreen(index);
    }

    /**
     * Documents with no, one and several comments, in the array spelling and in the object spelling, and with an empty array, so that
     * the children per document vary.
     */
    private static Map<String, String> nestedSources(IndexMode mode, int numDocs) {
        final Map<String, String> sources = new LinkedHashMap<>();
        for (int i = 0; i < numDocs; i++) {
            final String host = "\"host\":\"host-" + (i % 7) + "\"";
            final String comment = "{\"author\":\"author-" + (i % 3) + "\",\"votes\":" + (i % 5) + "}";
            sources.put("doc-" + i, withTimestamp(mode, switch (i % 5) {
                case 0 -> host;
                case 1 -> host + ",\"comments\":" + comment;
                case 2 -> host + ",\"comments\":[" + comment + "," + comment.replace("author-", "author-x") + "]";
                case 3 -> host + ",\"comments\":[]";
                default -> host + ",\"comments\":[" + comment + "," + comment + "," + comment + "]";
            }));
        }
        return sources;
    }

    /**
     * A document in which the author {@code author-1} and 2 or more votes sit in different children, so that no single child has both.
     * It is a negative control for a nested query that must match within one child.
     */
    private static String crossChildControlSource(IndexMode mode) {
        return withTimestamp(
            mode,
            "\"host\":\"host-0\",\"comments\":[{\"author\":\"author-1\",\"votes\":0},{\"author\":\"author-2\",\"votes\":4}]"
        );
    }

    private static final String DEFAULT_TIMESTAMP = "2025-01-01T00:00:00Z";

    private static String timestampAtSecond(int second) {
        return Strings.format("2025-01-01T00:00:%02dZ", second);
    }

    /** {@code members} as a JSON object, with an {@code @timestamp} where the index mode needs one. */
    private static String withTimestamp(IndexMode mode, String members) {
        return mode == IndexMode.LOGSDB_COLUMNAR ? "{\"@timestamp\":\"" + DEFAULT_TIMESTAMP + "\"," + members + "}" : "{" + members + "}";
    }

    private Map<String, Object> sourceOf(String index, String id) {
        return client().prepareGet(index, id).get().getSourceAsMap();
    }

    private void assertHitIds(String index, QueryBuilder query, String... expectedIds) {
        assertResponse(prepareSearch(index).setQuery(query).setSize(10), response -> {
            final Set<String> ids = new LinkedHashSet<>();
            for (SearchHit hit : response.getHits().getHits()) {
                ids.add(hit.getId());
            }
            assertThat(query.toString(), ids, equalTo(Set.of(expectedIds)));
        });
    }

    private static BulkRequest bulkOf(String index, Map<String, String> sources) {
        final BulkRequest request = new BulkRequest();
        sources.forEach(
            (id, source) -> request.add(
                new IndexRequest(index).id(id).source(source, XContentType.JSON).opType(DocWriteRequest.OpType.CREATE)
            )
        );
        return request;
    }
}
