/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.logging.log4j.Level;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.action.bulk.ShardBatchIndexer;
import org.elasticsearch.action.index.IndexRequestBuilder;
import org.elasticsearch.common.logging.Loggers;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexingPressure;
import org.elasticsearch.index.mapper.ShardBatchMapper;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;

/**
 * Checks that {@code INTO} writes a column whose first multi-value comes in a later page of the same bulk through batch
 * indexing, rather than falling back to indexing the rows one by one. Unlike {@link IntoIT}, which pins small bulks so that its
 * tests get several, this keeps bulks large, so that one bulk holds many pages.
 */
public class IntoBatchPathIT extends AbstractEsqlIntegTestCase {

    private static final String SOURCE = "src-into-batch";
    private static final String DESTINATION = "dest-into-batch";
    private static final String MAPPING = """
        {
          "dynamic": "strict",
          "properties": {
            "n": { "type": "long" },
            "l": { "type": "long" },
            "d": { "type": "double" }
          }
        }
        """;
    private static final int ROWS = 100;
    private static final int PAGE_SIZE = 10;

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the cluster before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        // The size of the bulks that INTO sends comes from these settings, which the test cluster randomizes: pin them large, so that
        // all rows go in one bulk.
        settings.put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK.getKey(), "64MB");
        settings.put(IndexingPressure.SPLIT_BULK_LOW_WATERMARK_SIZE.getKey(), "4MB");
        return settings.build();
    }

    @Before
    public void checkEnabled() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    /**
     * A long and a double column with single values, multi-values and nulls, whose first multi-values come in the fifth and
     * seventh page. Their pages go in one bulk, and each column is mapped as one column, so the rows are batch indexed and read
     * back as they were.
     */
    public void testMultiValueInALaterPageIsBatchIndexed() {
        assertAcked(indicesAdmin().prepareCreate(SOURCE).setSettings(indexSettings(1, 0)).setMapping(MAPPING));
        // Only the fields of a columnar index are batch indexed: in other index modes every bulk takes the row path.
        assertAcked(
            indicesAdmin().prepareCreate(DESTINATION)
                .setSettings(indexSettings(1, 0).put(IndexSettings.MODE.getKey(), IndexMode.COLUMNAR.getName()))
                .setMapping(MAPPING)
        );
        List<IndexRequestBuilder> docs = new ArrayList<>();
        for (int n = 0; n < ROWS; n++) {
            IndexRequestBuilder doc = client().prepareIndex(SOURCE);
            List<Object> fields = new ArrayList<>(List.of("n", n));
            if (n % 9 != 0) {
                fields.addAll(List.of("l", n >= 40 && n % 5 == 0 ? List.of(n, n + 1) : n));
            }
            if (n % 7 != 0) {
                fields.addAll(List.of("d", n >= 60 && n % 4 == 0 ? List.of(n + 0.5, n + 1.5) : n + 0.5));
            }
            docs.add(doc.setSource(fields.toArray()));
        }
        indexRandom(true, docs);

        EsqlQueryRequest request = syncEsqlQueryRequest("FROM " + SOURCE + " | SORT n | LIMIT " + ROWS + " | INTO " + DESTINATION);
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.PAGE_SIZE.getKey(), PAGE_SIZE).build()));
        request.acceptedPragmaRisks(true);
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
            mockLog.addExpectation(
                new MockLog.UnseenEventExpectation("no chunk fallback", ShardBatchMapper.class.getName(), Level.WARN, "*")
            );
            try (EsqlQueryResponse response = run(request)) {
                assertThat(getValuesList(response).getFirst().subList(0, 2), equalTo(List.of((long) ROWS, (long) ROWS)));
            }
        });

        refresh(DESTINATION);
        String readBack = " | SORT n | KEEP n, l, d | LIMIT " + ROWS;
        try (
            EsqlQueryResponse expected = run("FROM " + SOURCE + readBack);
            EsqlQueryResponse actual = run("FROM " + DESTINATION + readBack)
        ) {
            assertThat(getValuesList(actual), equalTo(getValuesList(expected)));
        }
    }

    private static void withBatchLogging(Consumer<MockLog> body) {
        Logger batchLogger = LogManager.getLogger(ShardBatchIndexer.class);
        Logger mapperLogger = LogManager.getLogger(ShardBatchMapper.class);
        Level origBatchLevel = batchLogger.getLevel();
        Level origMapperLevel = mapperLogger.getLevel();
        Loggers.setLevel(batchLogger, Level.TRACE);
        Loggers.setLevel(mapperLogger, Level.DEBUG);
        try (var mockLog = MockLog.capture(ShardBatchIndexer.class, ShardBatchMapper.class)) {
            body.accept(mockLog);
            mockLog.assertAllExpectationsMatched();
        } finally {
            Loggers.setLevel(batchLogger, origBatchLevel);
            Loggers.setLevel(mapperLogger, origMapperLevel);
        }
    }
}
