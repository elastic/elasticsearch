/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.unsignedlong;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.Build;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.ShardBatchIndexer;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Strings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.IgnoredFieldMapper;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchHit;
import org.elasticsearch.search.sort.SortOrder;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xcontent.XContentType;
import org.junit.ClassRule;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import java.math.BigInteger;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.function.Function;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertResponse;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;

/**
 * End-to-end tests for {@link UnsignedLongFieldMapper} on the columnar batch-indexing path. Lives here rather than in
 * {@code BatchBulkIT} because the server module has no dependency on this plugin.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 2, numClientNodes = 1)
public class BatchBulkUnsignedLongIT extends ESIntegTestCase {

    private static final String FIELD = "file.Ext.monotonic_id";
    private static final BigInteger TWO_POW_63 = BigInteger.ONE.shiftLeft(63);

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
        return List.of(UnsignedLongMapperPlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            .put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true)
            .build();
    }

    public void testUnsignedLongColumnarBatchMode() {
        assertColumnarBatchMode("test-unsigned-long-columnar", false);
    }

    // Columnar mode does not index by default, so only an explicit index: true writes points.
    public void testIndexedUnsignedLongColumnarBatchMode() {
        assertColumnarBatchMode("test-unsigned-long-columnar-indexed", true);
    }

    private void assertColumnarBatchMode(String index, boolean indexed) {
        createUnsignedLongIndex(index, indexed, false);

        // Small integers and integers above Long.MAX_VALUE in one batch make the source column a union.
        final int numDocs = randomIntBetween(30, 100);
        final BigInteger[] sent = new BigInteger[numDocs];
        final BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            sent[i] = switch (i % 4) {
                case 0 -> BigInteger.valueOf(randomIntBetween(0, 1000));
                case 1 -> TWO_POW_63.add(BigInteger.valueOf(randomNonNegativeLong()));
                case 2 -> null;
                case 3 -> BigInteger.valueOf(randomNonNegativeLong());
                default -> throw new AssertionError("unreachable");
            };
            // A document without a value either leaves the field out or sends an explicit null.
            final String value = sent[i] == null ? (randomBoolean() ? null : "null") : sent[i].toString();
            bulkRequest.add(indexRequest(index, i, value));
        }

        withBatchLogging(mockLog -> {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "batch indexed on primary",
                    ShardBatchIndexer.class.getName(),
                    Level.TRACE,
                    "batch indexed * operations on primary shard *"
                )
            );
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no batch fallback", ShardBatchMapper.class.getName(), Level.DEBUG, "*disabled*")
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
            final BulkResponse bulkResponse = client(coordinatingNode()).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));
            return bulkResponse;
        });

        refresh(index);
        final IndexShardRoutingTable routing = clusterService().state().routingTable(ProjectId.DEFAULT).index(index).shard(0);
        assertCopyHolds(index, onlyNode(routing.primaryShard()), sent);
        for (ShardRouting replica : routing.replicaShards()) {
            assertCopyHolds(index, onlyNode(replica), sent);
        }
    }

    public void testMalformedValueFallsBackToRowPath() {
        final String index = "test-unsigned-long-malformed";
        createUnsignedLongIndex(index, randomBoolean(), true);

        final int numDocs = randomIntBetween(20, 50);
        final int malformed = randomInt(numDocs - 1);
        final BulkRequest bulkRequest = new BulkRequest();
        for (int i = 0; i < numDocs; i++) {
            bulkRequest.add(indexRequest(index, i, i == malformed ? "-1" : Integer.toString(i)));
        }

        withBatchLogging(mockLog -> {
            mockLog.addExpectation(
                new MockLog.SeenEventExpectation(
                    "chunk refused by the unsigned_long mapper",
                    ShardBatchMapper.class.getName(),
                    Level.WARN,
                    "columnar batch mapping failed on [*], falling back"
                )
            );
            final BulkResponse bulkResponse = client(coordinatingNode()).bulk(bulkRequest).actionGet();
            assertNoFailures(bulkResponse);
            assertThat(bulkResponse.getItems().length, equalTo(numDocs));
            return bulkResponse;
        });

        refresh(index);
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.termQuery(IgnoredFieldMapper.NAME, FIELD)).setTrackTotalHits(true),
            response -> {
                assertNoFailures(response);
                assertThat(response.getHits().getTotalHits().value(), equalTo(1L));
                assertThat(response.getHits().getAt(0).getId(), equalTo("doc-" + malformed));
            }
        );
        assertResponse(
            prepareSearch(index).setQuery(QueryBuilders.rangeQuery(FIELD).gte(0)).setSize(0).setTrackTotalHits(true),
            response -> {
                assertNoFailures(response);
                assertThat(response.getHits().getTotalHits().value(), equalTo((long) numDocs - 1));
            }
        );
    }

    private void createUnsignedLongIndex(String index, boolean indexed, boolean ignoreMalformed) {
        final String mapping = Strings.format("""
            {
              "dynamic": "strict",
              "properties": {
                "host": { "type": "keyword" },
                "file": {
                  "properties": {
                    "Ext": {
                      "properties": {
                        "monotonic_id": { "type": "unsigned_long", "index": %s, "ignore_malformed": %s }
                      }
                    }
                  }
                }
              }
            }
            """, indexed, ignoreMalformed);
        // One shard, so that the whole bulk is one batch.
        assertAcked(
            prepareCreate(index).setSettings(
                Settings.builder()
                    .put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName())
                    .put(IndexSettings.BATCH_INDEXING.getKey(), true)
                    .put("index.number_of_shards", 1)
                    .put("index.number_of_replicas", 1)
            ).setMapping(mapping)
        );
        ensureGreen(index);
    }

    // value is the JSON text of the value; null leaves the field out.
    private static IndexRequest indexRequest(String index, int i, @Nullable String value) {
        final String source = value == null
            ? "{\"host\":\"host-" + (i % 5) + "\"}"
            : "{\"host\":\"host-" + (i % 5) + "\",\"file\":{\"Ext\":{\"monotonic_id\":" + value + "}}}";
        return new IndexRequest(index).id("doc-" + i).opType(DocWriteRequest.OpType.CREATE).source(source, XContentType.JSON);
    }

    // Reads the shard copy that preference selects: each document has the value that was sent, in unsigned order.
    private void assertCopyHolds(String index, String preference, BigInteger[] sent) {
        assertResponse(
            prepareSearch(index).setPreference(preference)
                .setSize(sent.length)
                .setTrackTotalHits(true)
                .addDocValueField(FIELD)
                .addSort(FIELD, SortOrder.ASC),
            response -> {
                assertNoFailures(response);
                assertThat(response.getHits().getTotalHits().value(), equalTo((long) sent.length));
                BigInteger previous = BigInteger.ZERO;
                boolean seenMissing = false;
                for (SearchHit hit : response.getHits().getHits()) {
                    final BigInteger expected = sent[Integer.parseInt(hit.getId().substring("doc-".length()))];
                    final var field = hit.field(FIELD);
                    if (expected == null) {
                        assertTrue(hit.getId(), field == null || field.getValues().isEmpty());
                        seenMissing = true;
                    } else {
                        assertNotNull(hit.getId(), field);
                        assertThat(hit.getId(), field.getValues().size(), equalTo(1));
                        assertThat(hit.getId(), new BigInteger(field.getValue().toString()), equalTo(expected));
                        assertFalse("a document without the field sorts before " + hit.getId(), seenMissing);
                        assertThat(hit.getId(), expected, greaterThanOrEqualTo(previous));
                        previous = expected;
                    }
                }
            }
        );
        final long upperHalf = Arrays.stream(sent).filter(v -> v != null && v.compareTo(TWO_POW_63) >= 0).count();
        assertResponse(
            prepareSearch(index).setPreference(preference)
                .setQuery(QueryBuilders.rangeQuery(FIELD).gte(TWO_POW_63.toString()))
                .setSize(0)
                .setTrackTotalHits(true),
            response -> {
                assertNoFailures(response);
                assertThat(response.getHits().getTotalHits().value(), equalTo(upperHalf));
            }
        );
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

    private static String onlyNode(ShardRouting shard) {
        return "_only_nodes:" + shard.currentNodeId();
    }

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
