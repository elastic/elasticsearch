/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.LongSummaryStatistics;
import java.util.Map;
import java.util.stream.LongStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * {@code INTO} with a dataset as its source. The rows of the dataset are read by one node or by several, depending on how the
 * splits are distributed, and each of them writes what it reads. So every case runs with each way of distributing the splits,
 * and checks that every row is in the destination once.
 */
@ESIntegTestCase.ClusterScope(numDataNodes = 2)
public class IntoExternalSourceIT extends AbstractExternalDataSourceIT {

    private static final int FILES = 8;
    private static final int ROWS_PER_FILE = 2_000;
    private static final long ROWS = FILES * ROWS_PER_FILE;
    private static final String INDEX = "local_rows";
    private static final int INDEX_DOCS = 10;

    /** The pragma values for the distribution of the splits; empty leaves the choice to the default strategy. */
    private static final List<String> DISTRIBUTIONS = List.of("", "coordinator_only", "round_robin", "weighted_round_robin");

    private int destinations = 0;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        Settings.Builder settings = Settings.builder().put(super.nodeSettings(nodeOrdinal, otherSettings));
        if (BatchIndexingEnabled.FEATURE_FLAG.isEnabled()) {
            // The setting is rejected while the feature flag is off, which would fail the cluster before the tests can be skipped.
            settings.put(BatchIndexingEnabled.BATCH_INDEXING.getKey(), true);
        }
        return settings.build();
    }

    @Before
    public void requiresInto() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
    }

    /** Files of {@code {id, name, value}} rows, where the ids of the dataset are {@code 0..ROWS-1}. */
    private String registerDataset(String name) throws IOException {
        Path dir = createTempDir().resolve(name);
        Files.createDirectories(dir);
        String schema = "message test { required int64 id; required binary name (UTF8); required int32 value; }";
        for (int file = 0; file < FILES; file++) {
            int base = file * ROWS_PER_FILE;
            writeParquet(dir.resolve("part-" + file + ".parquet"), schema, ROWS_PER_FILE, 1024, (group, row) -> {
                group.add("id", (long) base + row);
                group.add("name", "row_" + (base + row));
                group.add("value", (base + row) % 10);
            });
        }
        String uri = StoragePath.fileUri(dir);
        return registerDataset(name, (uri.endsWith("/") ? uri : uri + "/") + "*.parquet", Map.of());
    }

    public void testEveryRowIsWrittenOnce() throws Exception {
        String dataset = registerDataset("ds_into_all");
        for (String distribution : DISTRIBUTIONS) {
            String destination = into("FROM " + dataset, distribution, ROWS);
            assertDestination(destination, distribution, LongStream.range(0, ROWS));
        }
    }

    public void testRowsAreFilteredAndEvaluatedBeforeTheWrite() throws Exception {
        String dataset = registerDataset("ds_into_filtered");
        long kept = ROWS / 10 * 3;
        for (String distribution : DISTRIBUTIONS) {
            String destination = into("FROM " + dataset + " | WHERE value < 3 | EVAL id = id + 1 | KEEP id, value", distribution, kept);
            assertDestination(destination, distribution, LongStream.range(0, ROWS).filter(id -> id % 10 < 3).map(id -> id + 1));
        }
    }

    public void testAggregatedAndLimitedRowsAreWritten() throws Exception {
        String dataset = registerDataset("ds_into_reduced");
        for (String distribution : DISTRIBUTIONS) {
            String stats = into("FROM " + dataset + " | STATS id = MAX(id) BY value", distribution, 10);
            assertDestination(stats, distribution, LongStream.range(ROWS - 10, ROWS));
            // A LIMIT that cuts nothing: every split is read, and the write is above the LIMIT, outside the fragment.
            String uncut = into("FROM " + dataset + " | LIMIT " + (ROWS + 1) + " | KEEP id", distribution, ROWS);
            assertDestination(uncut, distribution, LongStream.range(0, ROWS));
            // A LIMIT alone keeps arbitrary rows, so only their number is known.
            String anyRows = into("FROM " + dataset + " | LIMIT 150 | KEEP id", distribution, 150);
            try (EsqlQueryResponse response = run(syncEsqlQueryRequest("FROM " + anyRows + " | STATS c = COUNT(*)"), TIMEOUT)) {
                assertThat("distribution [" + distribution + "]", getValuesList(response), equalTo(List.of(List.of(150L))));
            }
            String limited = into("FROM " + dataset + " | SORT id | LIMIT 100 | KEEP id", distribution, 100);
            assertDestination(limited, distribution, LongStream.range(0, 100));
        }
    }

    public void testDatasetAndIndexAreWrittenTogether() throws Exception {
        String dataset = registerDataset("ds_into_mixed");
        assertAcked(indicesAdmin().prepareCreate(INDEX).setMapping("id", "type=long"));
        for (int i = 0; i < INDEX_DOCS; i++) {
            prepareIndex(INDEX).setSource("id", ROWS + i).get();
        }
        refresh(INDEX);
        long rows = ROWS + INDEX_DOCS;
        for (String distribution : DISTRIBUTIONS) {
            String destination = into("FROM " + dataset + ", " + INDEX + " | KEEP id", distribution, rows);
            assertDestination(destination, distribution, LongStream.range(0, rows));
        }
    }

    /** Runs {@code query | INTO} a new destination, checks the rows it reports, and returns the destination. */
    private String into(String query, String distribution, long rows) {
        String destination = "into_external_" + destinations++;
        assertAcked(indicesAdmin().prepareCreate(destination).setMapping("id", "type=long"));
        EsqlQueryRequest request = syncEsqlQueryRequest(query + " | INTO " + destination);
        if (distribution.isEmpty() == false) {
            request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), distribution).build()));
            request.acceptedPragmaRisks(true);
        }
        try (EsqlQueryResponse response = run(request, TIMEOUT)) {
            List<List<Object>> stats = getValuesList(response);
            assertThat(stats, hasSize(1));
            assertThat("distribution [" + distribution + "]", stats.getFirst().subList(0, 5), equalTo(List.of(rows, rows, 0L, 0L, 0L)));
        }
        refresh(destination);
        return destination;
    }

    /**
     * Checks that the destination holds the {@code ids}, each of them once: by how many rows it has, and by the sum, the lowest and
     * the highest of their ids, so that a row that is missing or was written twice shows.
     */
    private void assertDestination(String destination, String distribution, LongStream ids) {
        LongSummaryStatistics expected = ids.summaryStatistics();
        String query = "FROM " + destination + " | STATS c = COUNT(*), s = SUM(id), low = MIN(id), high = MAX(id)";
        try (EsqlQueryResponse response = run(syncEsqlQueryRequest(query), TIMEOUT)) {
            assertThat(
                "distribution [" + distribution + "]",
                getValuesList(response),
                equalTo(List.of(List.of(expected.getCount(), expected.getSum(), expected.getMin(), expected.getMax())))
            );
        }
    }
}
