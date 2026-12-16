/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.aggregatemetric.mapper;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.Build;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.admin.indices.template.put.TransportPutComposableIndexTemplateAction;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.ShardBatchIndexer;
import org.elasticsearch.action.datastreams.CreateDataStreamAction;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.ComposableIndexTemplate;
import org.elasticsearch.cluster.metadata.Template;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.datastreams.DataStreamsPlugin;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.IgnoredFieldMapper;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.RecoveryState;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.aggregatemetric.AggregateMetricMapperPlugin;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;

/**
 * End-to-end tests for {@link AggregateMetricDoubleFieldMapper} on the columnar batch-indexing path. The unit tests in
 * {@code AggregateMetricDoubleFieldMapperColumnarCompatibilityTests} compare the batch mapper with the row mapper in one process; these
 * cover what only a cluster shows: the replica path, translog replay, and the fallback to the row path after a failed primary item or
 * a chunk the mapper refuses.
 * <p>
 * Each test indexes the same documents into a batch-enabled index and into a twin index with batch indexing disabled, and compares
 * the synthetic source of every document, which is rebuilt from the metrics' doc values, on each shard copy.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 2, numClientNodes = 1)
public class BatchBulkAggregateMetricDoubleIT extends ESIntegTestCase {

    private static final List<String> ALL_METRICS = List.of("min", "max", "sum", "value_count");

    // A data stream's time-series backing index accepts timestamps around the time it is created; a 6000-document bulk at 100ms
    // apart stays well inside that range.
    private final long baseTimestamp = System.currentTimeMillis() - TimeValue.timeValueMinutes(30).millis();

    /** The metrics {@code m} is mapped with, and so the ones every document carries: the row path rejects a value missing any. */
    private List<String> metrics;

    /** The deprecated {@code default_metric} of {@code m}, or {@code null} to leave it unset; it changes queries, not indexing. */
    @Nullable
    private String defaultMetric;

    @Before
    public void pickMetrics() {
        metrics = randomNonEmptySubsetOf(ALL_METRICS);
        defaultMetric = randomBoolean() ? randomFrom(metrics) : null;
    }

    @ClassRule
    public static TestRule snapshotBuildRule = (base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeTrue("batch indexing requires snapshot builds", Build.current().isSnapshot());
            base.evaluate();
        }
    };

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return List.of(AggregateMetricMapperPlugin.class, DataStreamsPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true)
            .build();
    }

    /**
     * Valid metrics into {@code COLUMNAR} and {@code TIME_SERIES} indices with a replica: the primary and the replica both map the
     * batch, and each must hold what the row path writes for the same documents.
     */
    public void testBatchMatchesRowPathOnPrimaryAndReplica() throws IOException {
        for (IndexMode mode : List.of(IndexMode.COLUMNAR, IndexMode.TIME_SERIES)) {
            final String batched = "test-batched-" + mode.getName();
            final String sequential = "test-sequential-" + mode.getName();
            createMetricIndex(batched, mode, 1, true, false);
            createMetricIndex(sequential, mode, 1, false, false);

            final List<String> sources = new ArrayList<>();
            final int numDocs = randomIntBetween(20, 200);
            for (int n = 0; n < numDocs; n++) {
                sources.add(source(mode, n, randomBoolean() ? null : randomMetrics()));
            }

            final BulkResponse fromBatch = withBatchLogging(mockLog -> {
                expectBatchIndexedOnPrimary(mockLog);
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation("no batch fallback", ShardBatchMapper.class.getName(), Level.DEBUG, "*disabled*")
                );
                mockLog.addExpectation(
                    new MockLog.UnseenEventExpectation("no chunk fallback", ShardBatchMapper.class.getName(), Level.WARN, "*")
                );
                return bulk(batched, mode, sources);
            });
            assertNoFailures(fromBatch);
            assertNoFailures(bulk(sequential, mode, sources));

            assertCopiesMatchRowPath(batched, sequential, numDocs);
        }
    }

    /**
     * Metrics spelled with dotted keys, such as {@code "m.min":1.0}, rather than as one {@code m} object. The batch path could join
     * the leaves into one value, but the row path parses each key on its own. {@code ShardBatchMapper#resolveMappers} sends such a
     * batch to the row path, so both indices must end up with the same item outcomes and the same documents.
     */
    public void testSplitDottedKeysMatchRowPath() throws IOException {
        final IndexMode mode = IndexMode.TIME_SERIES;
        final String batched = "test-split-batched";
        final String sequential = "test-split-sequential";
        createMetricIndex(batched, mode, 1, true, false);
        createMetricIndex(sequential, mode, 1, false, false);

        final List<String> sources = new ArrayList<>();
        final int numDocs = randomIntBetween(10, 50);
        for (int n = 0; n < numDocs; n++) {
            sources.add(source(mode, n, randomBoolean() ? splitDottedMetrics() : randomMetrics()));
        }

        final BulkResponse fromBatch = bulk(batched, mode, sources);
        final BulkResponse fromRow = bulk(sequential, mode, sources);
        assertSameItemOutcomes(fromBatch, fromRow);

        assertCopiesMatchRowPath(batched, sequential, successCount(fromRow));
    }

    /**
     * The translog stores a batch as rows, so local recovery replays batch-indexed documents through the row path. Every acknowledged
     * document must survive that replay unchanged: those of a batch-indexed bulk, and those with split dotted keys, which are indexed
     * in a bulk of their own because a single dotted key sends its whole bulk to the row path.
     */
    public void testTranslogRecoveryKeepsAcknowledgedDocuments() throws Exception {
        final IndexMode mode = IndexMode.TIME_SERIES;
        final String index = "test-translog";
        // No replica, so failing the primary recovers it from its own store and translog rather than from a peer.
        createMetricIndex(index, mode, 0, true, false);

        final List<String> batchedSources = new ArrayList<>();
        final int numBatched = randomIntBetween(20, 200);
        for (int n = 0; n < numBatched; n++) {
            batchedSources.add(source(mode, n, randomMetrics()));
        }
        final BulkResponse fromBatch = withBatchLogging(mockLog -> {
            expectBatchIndexedOnPrimary(mockLog);
            return bulk(index, mode, batchedSources);
        });
        assertNoFailures(fromBatch);

        // Continue the document numbers, so that the timestamps, and with them the _ids, stay distinct.
        final List<String> dottedSources = new ArrayList<>();
        final int numDotted = randomIntBetween(1, 20);
        for (int n = numBatched; n < numBatched + numDotted; n++) {
            dottedSources.add(source(mode, n, splitDottedMetrics()));
        }
        final int acknowledged = numBatched + successCount(bulk(index, mode, dottedSources, numBatched));
        refresh(index);
        final List<Map<String, Object>> before = sources(index, null, acknowledged);

        final IndexShard failed = indexShard(shardRoutingTable(index).primaryShard());
        failed.failShard("test", new IOException("simulated"));
        // Failing the shard is asynchronous, and the recovered primary keeps the allocation id of its in-sync copy, so wait for a new
        // shard instance to have started instead.
        assertBusy(() -> {
            final ShardRouting primary = shardRoutingTable(index).primaryShard();
            assertTrue(primary.assignedToNode());
            final IndexShard recovered = indexShard(primary);
            assertNotNull(recovered);
            assertNotSame(failed, recovered);
            assertThat(recovered.state(), equalTo(IndexShardState.STARTED));
        });
        ensureGreen(index);

        final RecoveryState recovery = indexShard(shardRoutingTable(index).primaryShard()).recoveryState();
        assertThat(recovery.getRecoverySource().getType(), equalTo(RecoverySource.Type.EXISTING_STORE));
        assertThat("recovery must replay the translog", recovery.getTranslog().recoveredOperations(), greaterThan(0));

        refresh(index);
        assertThat(sources(index, null, acknowledged), equalTo(before));
    }

    /**
     * A create version conflict in the middle of a bulk of valid metrics. The primary maps the whole batch, but the replica can only
     * batch the run before the failed item and indexes the rest on the row path; both copies must still match each other and the row
     * path.
     */
    public void testReplicaAfterFailedPrimaryItem() throws IOException {
        final IndexMode mode = IndexMode.COLUMNAR;
        final String batched = "test-conflict-batched";
        final String sequential = "test-conflict-sequential";
        createMetricIndex(batched, mode, 1, true, false);
        createMetricIndex(sequential, mode, 1, false, false);

        final int numDocs = randomIntBetween(20, 200);
        final int conflictAt = randomIntBetween(1, numDocs - 2);
        final List<String> sources = new ArrayList<>();
        for (int n = 0; n < numDocs; n++) {
            sources.add(source(mode, n, randomMetrics()));
        }
        // Index the conflicting id up front, in both indices, so that the bulk's create for it fails.
        for (String index : List.of(batched, sequential)) {
            assertNoFailures(
                client().bulk(new BulkRequest().add(indexRequest(index, mode, conflictAt, sources.get(conflictAt)))).actionGet()
            );
        }

        final BulkResponse fromBatch = withBatchLogging(mockLog -> {
            expectBatchIndexedOnPrimary(mockLog);
            return bulk(batched, mode, sources);
        });
        final BulkResponse fromRow = bulk(sequential, mode, sources);
        for (BulkResponse response : List.of(fromBatch, fromRow)) {
            for (BulkItemResponse item : response.getItems()) {
                if (item.getItemId() == conflictAt) {
                    assertTrue("create of the existing id must fail", item.isFailed());
                    assertThat(item.getFailure().getStatus(), equalTo(RestStatus.CONFLICT));
                } else {
                    assertFalse(item.getFailureMessage(), item.isFailed());
                }
            }
        }

        assertCopiesMatchRowPath(batched, sequential, numDocs);
    }

    /**
     * One malformed value, with {@code ignore_malformed: true}, in a large bulk. The mapper refuses the chunk, which falls back to the
     * row path; the result must match the row path, with the malformed field recorded in {@code _ignored}.
     */
    public void testMalformedMetricsFallBackUnderIgnoreMalformed() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.TIME_SERIES);
        final String batched = "test-malformed-batched";
        final String sequential = "test-malformed-sequential";
        createMetricIndex(batched, mode, 1, true, true);
        createMetricIndex(sequential, mode, 1, false, true);

        final int numDocs = randomIntBetween(500, 2000);
        final int malformedAt = randomIntBetween(0, numDocs - 1);
        final List<String> sources = new ArrayList<>();
        for (int n = 0; n < numDocs; n++) {
            sources.add(source(mode, n, n == malformedAt ? malformedMetrics() : randomMetrics()));
        }

        final BulkResponse fromBatch = withBatchLogging(mockLog -> {
            // TODO: a mapper refusing a chunk is an expected fallback, so it should not be logged as a WARN with a stack trace.
            // Once ShardBatchMapper#mapColumnBatch stops doing so, assert that no such WARN appears.
            // Issue: https://github.com/elastic/elasticsearch/issues/169212
            expectChunkFallback(mockLog);
            return bulk(batched, mode, sources);
        });
        assertNoFailures(fromBatch);
        assertNoFailures(bulk(sequential, mode, sources));

        assertCopiesMatchRowPath(batched, sequential, numDocs);
        for (String index : List.of(batched, sequential)) {
            assertIgnoredMetricsIn(index, malformedAt);
        }
    }

    /**
     * A bulk larger than {@link ShardBatchIndexer#BATCH_CHUNK_SIZE} with one malformed value in a later chunk. The earlier chunks are
     * batch-indexed, the refused chunk falls back to the row path, which fails just the malformed item.
     */
    public void testMalformedMetricsInLaterChunk() throws IOException {
        final IndexMode mode = randomFrom(IndexMode.COLUMNAR, IndexMode.TIME_SERIES);
        final String batched = "test-chunk-batched";
        final String sequential = "test-chunk-sequential";
        createMetricIndex(batched, mode, 1, true, false);
        createMetricIndex(sequential, mode, 1, false, false);

        final int numDocs = ShardBatchIndexer.BATCH_CHUNK_SIZE + randomIntBetween(1, 1000);
        final int malformedAt = randomIntBetween(ShardBatchIndexer.BATCH_CHUNK_SIZE, numDocs - 1);
        final List<String> sources = new ArrayList<>();
        for (int n = 0; n < numDocs; n++) {
            sources.add(source(mode, n, n == malformedAt ? malformedMetrics() : randomMetrics()));
        }

        final BulkResponse fromBatch = withBatchLogging(mockLog -> {
            expectBatchIndexedOnPrimary(mockLog);
            expectChunkFallback(mockLog);
            return bulk(batched, mode, sources);
        });
        final BulkResponse fromRow = bulk(sequential, mode, sources);
        for (BulkResponse response : List.of(fromBatch, fromRow)) {
            for (BulkItemResponse item : response.getItems()) {
                if (item.getItemId() == malformedAt) {
                    assertTrue("the malformed value must fail", item.isFailed());
                    assertThat(item.getFailure().getStatus(), equalTo(RestStatus.BAD_REQUEST));
                } else {
                    assertFalse(item.getFailureMessage(), item.isFailed());
                }
            }
        }

        assertCopiesMatchRowPath(batched, sequential, numDocs - 1);
    }

    /**
     * A valid value with each mapped metric, in random key order, as the {@code "m":{...}} field of the document source. The min and
     * max are integers or doubles at random, so that a bulk mixes both in one column.
     */
    private String randomMetrics() {
        final Map<String, String> values = new HashMap<>();
        if (randomBoolean()) {
            final int min = randomIntBetween(-100, 100);
            values.put("min", Integer.toString(min));
            values.put("max", Integer.toString(min + randomIntBetween(0, 100)));
        } else {
            final double min = randomDoubleBetween(-100, 100, true);
            values.put("min", Double.toString(min));
            values.put("max", Double.toString(min + randomDoubleBetween(0, 100, true)));
        }
        values.put("sum", Double.toString(randomDoubleBetween(-1000, 1000, true)));
        values.put("value_count", Integer.toString(randomIntBetween(0, 1000)));
        return metricsObject(values);
    }

    /**
     * A value the row path rejects as malformed but that is well-formed as columns, so that only the mapper's own validation can
     * refuse its chunk: a max below the min, a negative value count, or a metric given as a string, whichever the mapped metrics allow.
     */
    private String malformedMetrics() {
        final Map<String, String> values = new HashMap<>(Map.of("min", "1.0", "max", "2.0", "sum", "3.0", "value_count", "2"));
        final List<Runnable> malformations = new ArrayList<>();
        if (metrics.contains("min") && metrics.contains("max")) {
            malformations.add(() -> {
                values.put("min", "2.0");
                values.put("max", "1.0");
            });
        }
        if (metrics.contains("value_count")) {
            malformations.add(() -> values.put("value_count", "-1"));
        }
        malformations.add(() -> values.put(randomFrom(metrics), "\"1.0\""));
        randomFrom(malformations).run();
        return metricsObject(values);
    }

    /** The mapped metrics' {@code values}, in random key order, as the {@code "m":{...}} field of the document source. */
    private String metricsObject(Map<String, String> values) {
        final List<String> fields = new ArrayList<>(metrics.size());
        for (String metric : metrics) {
            fields.add("\"" + metric + "\":" + values.get(metric));
        }
        Collections.shuffle(fields, random());
        return "\"m\":{" + String.join(",", fields) + "}";
    }

    /** The mapped metrics spelled as separate dotted keys of the document source, such as {@code "m.min":1.0}, not as one object. */
    private String splitDottedMetrics() {
        final List<String> fields = new ArrayList<>(metrics.size());
        for (String metric : metrics) {
            fields.add("\"m." + metric + "\":" + (metric.equals("value_count") ? "2" : "1.0"));
        }
        return String.join(",", fields);
    }

    /**
     * Creates {@code target}, with one shard and {@code replicas} replicas. A {@code TIME_SERIES} target is a data stream: a time-series
     * index created directly needs a {@code routing_path}, which takes it off the batch path, whereas a data stream derives its tsid from
     * the dimensions in the mapping.
     */
    private void createMetricIndex(String target, IndexMode mode, int replicas, boolean batchIndexing, boolean ignoreMalformed)
        throws IOException {
        final Settings settings = Settings.builder()
            .put("index.number_of_shards", 1)
            .put("index.number_of_replicas", replicas)
            .put(IndexSettings.MODE.getKey(), mode.getName())
            .put(IndexSettings.BATCH_INDEXING.getKey(), batchIndexing)
            .put(IndexSettings.RECOVERY_USE_SYNTHETIC_SOURCE_SETTING.getKey(), true)
            .build();
        // A long dimension, as the batch path does not yet take keyword dimensions.
        final String timeSeriesFields = mode == IndexMode.TIME_SERIES ? """
            "@timestamp": { "type": "date" },
            "series_id": { "type": "long", "time_series_dimension": true },
            """ : "";
        final String mapping = Strings.format(
            """
                {
                  "dynamic": "strict",
                  "properties": {
                    %s
                    "n": { "type": "long" },
                    "m": {
                      "type": "aggregate_metric_double",
                      "metrics": [ %s ],%s
                      "ignore_malformed": %s
                    }
                  }
                }
                """,
            timeSeriesFields,
            metrics.stream().map(metric -> "\"" + metric + "\"").collect(Collectors.joining(", ")),
            defaultMetric == null ? "" : "\n\"default_metric\": \"" + defaultMetric + "\",",
            ignoreMalformed
        );
        if (mode == IndexMode.TIME_SERIES) {
            final var template = new TransportPutComposableIndexTemplateAction.Request(target + "-template");
            template.indexTemplate(
                ComposableIndexTemplate.builder()
                    .indexPatterns(List.of(target))
                    .template(new Template(settings, CompressedXContent.fromJSON(mapping), null))
                    .dataStreamTemplate(new ComposableIndexTemplate.DataStreamTemplate())
                    .build()
            );
            assertAcked(client().execute(TransportPutComposableIndexTemplateAction.TYPE, template));
            assertAcked(
                client().execute(
                    CreateDataStreamAction.INSTANCE,
                    new CreateDataStreamAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, target)
                )
            );
        } else {
            assertAcked(prepareCreate(target).setSettings(settings).setMapping(mapping));
        }
        ensureGreen(target);
    }

    /**
     * The JSON source of document {@code n}, with {@code metricFields} spliced in, or without metrics if that is {@code null}.
     * A time-series document gets a timestamp unique to {@code n}, so that its {@code _id} is too.
     */
    private String source(IndexMode mode, int n, @Nullable String metricFields) {
        final StringBuilder source = new StringBuilder("{\"n\":").append(n);
        if (mode == IndexMode.TIME_SERIES) {
            source.append(",\"@timestamp\":").append(baseTimestamp + n * 100L).append(",\"series_id\":1");
        }
        if (metricFields != null) {
            source.append(',').append(metricFields);
        }
        return source.append('}').toString();
    }

    private static IndexRequest indexRequest(String index, IndexMode mode, int n, String source) {
        final IndexRequest request = new IndexRequest(index).opType(DocWriteRequest.OpType.CREATE).source(source, XContentType.JSON);
        // A time-series index derives the _id from the dimensions and the timestamp, and refuses one set by the client.
        return mode == IndexMode.TIME_SERIES ? request : request.id("d" + n);
    }

    /** Bulk-indexes {@code sources} into {@code index} through the coordinating-only node, in order, so item {@code n} is document n. */
    private BulkResponse bulk(String index, IndexMode mode, List<String> sources) {
        return bulk(index, mode, sources, 0);
    }

    /** Like {@link #bulk(String, IndexMode, List)}, but item {@code i} is document {@code firstDoc + i}. */
    private BulkResponse bulk(String index, IndexMode mode, List<String> sources, int firstDoc) {
        final BulkRequest request = new BulkRequest();
        for (int i = 0; i < sources.size(); i++) {
            request.add(indexRequest(index, mode, firstDoc + i, sources.get(i)));
        }
        return client(coordinatingNode()).bulk(request).actionGet();
    }

    private String coordinatingNode() {
        for (String nodeName : internalCluster().getNodeNames()) {
            if (internalCluster().clusterService(nodeName).localNode().canContainData() == false
                && internalCluster().clusterService(nodeName).localNode().isMasterNode() == false) {
                return nodeName;
            }
        }
        return internalCluster().getNodeNames()[internalCluster().getNodeNames().length - 1];
    }

    /**
     * Asserts that the primary and the replica of {@code batched} each hold the same {@code expectedDocs} documents as
     * {@code sequential}, the twin index written by the row path.
     */
    private void assertCopiesMatchRowPath(String batched, String sequential, int expectedDocs) {
        refresh(batched, sequential);
        final List<Map<String, Object>> expected = sources(sequential, null, expectedDocs);
        final IndexShardRoutingTable routing = shardRoutingTable(batched);
        assertThat("primary of [" + batched + "]", sources(batched, onlyNode(routing.primaryShard()), expectedDocs), equalTo(expected));
        for (ShardRouting replica : routing.replicaShards()) {
            assertThat("replica of [" + batched + "]", sources(batched, onlyNode(replica), expectedDocs), equalTo(expected));
        }
    }

    /** The synthetic source of every document in {@code index}, in document order, asserting there are {@code expectedDocs}. */
    private List<Map<String, Object>> sources(String index, @Nullable String preference, int expectedDocs) {
        final List<Map<String, Object>> sources = new ArrayList<>();
        assertResponse(
            prepareSearch(index).setPreference(preference).setSize(expectedDocs + 1).setTrackTotalHits(true).addSort("n", SortOrder.ASC),
            response -> {
                assertNoFailures(response);
                assertThat("documents in [" + index + "]", response.getHits().getTotalHits().value(), equalTo((long) expectedDocs));
                for (SearchHit hit : response.getHits().getHits()) {
                    sources.add(hit.getSourceAsMap());
                }
            }
        );
        return sources;
    }

    /** Asserts that document {@code n} is the only one in {@code index} whose {@code m} is listed in {@code _ignored}. */
    private void assertIgnoredMetricsIn(String index, int n) {
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.termQuery(IgnoredFieldMapper.NAME, "m")).setTrackTotalHits(true),
            response -> {
                assertNoFailures(response);
                assertThat("documents with [m] in [_ignored] in [" + index + "]", response.getHits().getTotalHits().value(), equalTo(1L));
                assertThat(response.getHits().getAt(0).getSourceAsMap().get("n"), equalTo(n));
            }
        );
    }

    private static void assertSameItemOutcomes(BulkResponse fromBatch, BulkResponse fromRow) {
        assertThat(fromBatch.getItems().length, equalTo(fromRow.getItems().length));
        for (int i = 0; i < fromRow.getItems().length; i++) {
            final BulkItemResponse batchItem = fromBatch.getItems()[i];
            final BulkItemResponse rowItem = fromRow.getItems()[i];
            assertThat("item [" + i + "] failed: " + batchItem.getFailureMessage(), batchItem.isFailed(), equalTo(rowItem.isFailed()));
            if (rowItem.isFailed()) {
                assertThat("status of item [" + i + "]", batchItem.getFailure().getStatus(), equalTo(rowItem.getFailure().getStatus()));
            }
        }
    }

    private static int successCount(BulkResponse response) {
        return (int) Arrays.stream(response.getItems()).filter(item -> item.isFailed() == false).count();
    }

    private IndexShardRoutingTable shardRoutingTable(String target) {
        return clusterService().state().routingTable().index(concreteIndex(target)).shard(0);
    }

    /** {@code target} itself, or its backing index if it is a data stream. */
    private String concreteIndex(String target) {
        return clusterService().state().routingTable().hasIndex(target) ? target : getDataStreamBackingIndexNames(target).getFirst();
    }

    private IndexShard indexShard(ShardRouting shard) {
        return internalCluster().getInstance(IndicesService.class, nodeName(shard)).getShardOrNull(shard.shardId());
    }

    private String nodeName(ShardRouting shard) {
        return clusterService().state().nodes().get(shard.currentNodeId()).getName();
    }

    private static String onlyNode(ShardRouting shard) {
        return "_only_nodes:" + shard.currentNodeId();
    }

    private static void expectBatchIndexedOnPrimary(MockLog mockLog) {
        mockLog.addExpectation(
            new MockLog.SeenEventExpectation(
                "batch indexed on primary",
                ShardBatchIndexer.class.getName(),
                Level.TRACE,
                "batch indexed * operations on primary shard *"
            )
        );
    }

    private static void expectChunkFallback(MockLog mockLog) {
        mockLog.addExpectation(
            new MockLog.SeenEventExpectation(
                "chunk refused by the aggregate_metric_double mapper",
                ShardBatchMapper.class.getName(),
                Level.WARN,
                "columnar batch mapping failed on [*], falling back"
            )
        );
    }

    /**
     * Runs {@code body} with the batch indexer's TRACE and the batch mapper's DEBUG logging on, then asserts the expectations it added
     * to the {@link MockLog} it is given.
     */
    private static <T> T withBatchLogging(Function<MockLog, T> body) {
        final Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        final Logger mapperLogger = LogManager.getLogger(ShardBatchMapper.class);
        final Level origBatchLevel = batchLogger.getLevel();
        final Level origMapperLevel = mapperLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        Loggers.setLevel(mapperLogger, Level.DEBUG);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            final T result = body.apply(mockLog);
            mockLog.assertAllExpectationsMatched();
            return result;
        } finally {
            Loggers.setLevel(batchLogger, origBatchLevel);
            Loggers.setLevel(mapperLogger, origMapperLevel);
        }
    }
}
