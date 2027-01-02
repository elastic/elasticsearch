/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.bulk.BatchIndexingEnabled;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.singleValue;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * {@code INTO} reads an external dataset like it reads an index: the write runs on the nodes that scan the splits and the
 * coordinator merges their counts. An {@code INTO} that lost a split must fail, since the rows of that split were never written.
 */
@ESIntegTestCase.ClusterScope(minNumDataNodes = 2)
public class IntoExternalSourceIT extends AbstractExternalDataSourceIT {

    private static final String DESTINATION = "dest-into-external";
    private static final List<String> DISTRIBUTION_MODES = List.of("coordinator_only", "round_robin", "adaptive");

    private final Map<String, Path> dirs = new HashMap<>();

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), MockTransportService.TestPlugin.class);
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
    public void createDestination() {
        assumeTrue("INTO command required", EsqlCapabilities.Cap.INTO_COMMAND.isEnabled());
        assumeTrue("INTO writes through batch indexing", BatchIndexingEnabled.FEATURE_FLAG.isEnabled());
        IndexMode mode = randomFrom(IndexMode.STANDARD, IndexMode.COLUMNAR);
        assertAcked(
            indicesAdmin().prepareCreate(DESTINATION)
                .setSettings(Settings.builder().put(IndexSettings.MODE.getKey(), mode.getName()))
                .setMapping("""
                    {
                      "dynamic": "strict",
                      "properties": {
                        "id":    { "type": "long" },
                        "name":  { "type": "keyword" },
                        "value": { "type": "integer" }
                      }
                    }
                    """)
        );
    }

    public void testEverySplitIsWritten() throws Exception {
        List<Integer> rowsPerFile = writeFiles("every_split");
        String dataset = registerDataset("into_every_split", glob("every_split"), Map.of());

        try (var response = run(request("FROM " + dataset + " | INTO " + DESTINATION))) {
            assertStats(response, total(rowsPerFile), total(rowsPerFile));
        }

        refresh(DESTINATION);
        try (var response = run(request("FROM " + DESTINATION + " | STATS c = COUNT(*), v = SUM(value)"))) {
            // Every file holds ids 0..n-1 and value = id * 10, so the sum over the files is known without reading them back.
            long sum = 0;
            for (int rows : rowsPerFile) {
                sum += 10L * rows * (rows - 1) / 2;
            }
            assertThat(singleValue(getValuesList(response)), equalTo(List.of(total(rowsPerFile), sum)));
        }
    }

    public void testRowsAfterCommandsAreWritten() throws Exception {
        List<Integer> rowsPerFile = writeFiles("with_commands");
        String dataset = registerDataset("into_with_commands", glob("with_commands"), Map.of());
        long expected = rowsPerFile.stream().mapToLong(rows -> Math.max(0, rows - 1)).sum();

        try (var response = run(request("FROM " + dataset + " | WHERE id > 0 | EVAL value = value + 1 | INTO " + DESTINATION))) {
            assertStats(response, expected, expected);
        }

        refresh(DESTINATION);
        try (var response = run(request("FROM " + DESTINATION + " | STATS c = COUNT(*), m = MIN(value)"))) {
            assertThat(singleValue(getValuesList(response)), equalTo(List.of(expected, 11)));
        }
    }

    public void testLimitBeforeInto() throws Exception {
        List<Integer> rowsPerFile = writeFiles("limited");
        String dataset = registerDataset("into_limited", glob("limited"), Map.of());
        long limit = randomLongBetween(1, total(rowsPerFile));

        try (var response = run(request("FROM " + dataset + " | LIMIT " + limit + " | INTO " + DESTINATION))) {
            assertStats(response, limit, limit);
        }
    }

    /** The limit is shared by the drivers of the scan, so the write after it runs once and its counts are one row. */
    public void testLargeLimitBeforeIntoReturnsOneRow() throws Exception {
        Path dir = dir("large_limit");
        dirs.put("large_limit", dir);
        int files = 10;
        int rowsPerFile = 2_000;
        for (int f = 0; f < files; f++) {
            writeParquet(dir.resolve("part_" + f + ".parquet"), rowsPerFile, 1024);
        }
        String dataset = registerDataset("into_large_limit", glob("large_limit"), Map.of());
        long limit = randomLongBetween(files * rowsPerFile / 4, files * rowsPerFile / 2);

        for (String mode : DISTRIBUTION_MODES) {
            String pipe = randomFrom("", " | WHERE id >= 0", " | EVAL value = value + 1", " | KEEP id, name");
            try (var response = run(request("FROM " + dataset + pipe + " | LIMIT " + limit + " | INTO " + DESTINATION, mode))) {
                assertStats(response, limit, limit);
            }
        }
    }

    /** More files than one page of the listing, so the scan continues past its first splits. */
    public void testManyFilesAreAllWritten() throws Exception {
        Path dir = dir("many");
        dirs.put("many", dir);
        Path template = writeParquet(dir.resolve("part_0.parquet"), 3, 1024);
        int files = randomIntBetween(1_100, 1_300);
        for (int f = 1; f < files; f++) {
            Files.copy(template, dir.resolve("part_" + f + ".parquet"));
        }
        String dataset = registerDataset("into_many", glob("many"), Map.of());

        try (var response = run(request("FROM " + dataset + " | INTO " + DESTINATION))) {
            assertStats(response, 3L * files, 3L * files);
        }
    }

    /** A scan that stays on the coordinator runs several drivers, whose counts are still gathered into the one result row. */
    public void testCoordinatorOnlyReturnsOneRow() throws Exception {
        List<Integer> rowsPerFile = writeFiles("coordinator_only");
        String dataset = registerDataset("into_coordinator_only", glob("coordinator_only"), Map.of());

        try (var response = run(request("FROM " + dataset + " | INTO " + DESTINATION, "coordinator_only"))) {
            assertStats(response, total(rowsPerFile), total(rowsPerFile));
        }
    }

    /** The control for the failures below: the same dataset without the unreadable file reads fine. */
    public void testReadableDatasetSucceedsWithPartialResultsRequested() throws Exception {
        List<Integer> rowsPerFile = writeFiles("partial_requested");
        String dataset = registerDataset("into_partial_requested", glob("partial_requested"), Map.of());

        try (var response = run(request("FROM " + dataset + " | INTO " + DESTINATION).allowPartialResults(true))) {
            assertStats(response, total(rowsPerFile), total(rowsPerFile));
        }
    }

    public void testUnreadableSplitFailsInto() throws Exception {
        writeFiles("unreadable");
        writeUnreadable("unreadable");
        String dataset = registerDataset("into_unreadable", glob("unreadable"), Map.of());

        var e = expectThrows(Exception.class, () -> run(request("FROM " + dataset + " | INTO " + DESTINATION)).close());
        assertThat(e.getMessage(), containsString("Failed to read column"));
    }

    /**
     * A query that does not write may return what it read from the other splits when it allows partial results. INTO must not:
     * the answer would report a complete write that left rows out.
     */
    public void testUnreadableSplitFailsIntoWhenPartialResultsAreAllowed() throws Exception {
        writeFiles("unreadable_partial");
        writeUnreadable("unreadable_partial");
        String dataset = registerDataset("into_unreadable_partial", glob("unreadable_partial"), Map.of());

        var e = expectThrows(
            Exception.class,
            () -> run(request("FROM " + dataset + " | INTO " + DESTINATION).allowPartialResults(true)).close()
        );
        assertThat(e.getMessage(), containsString("Failed to read column"));
    }

    /**
     * A worker that was sent the write and then leaves may have written rows, so its splits are not handed to another worker the way
     * a read hands them over: a second worker would write the same rows again. The query fails instead.
     */
    public void testWorkerLostAfterTheWriteWasSentFailsInto() throws Exception {
        int files = 16;
        Path dir = dir("worker_lost");
        dirs.put("worker_lost", dir);
        for (int f = 0; f < files; f++) {
            writeParquet(dir.resolve("part_" + f + ".parquet"), randomIntBetween(1, 100), 1024);
        }
        String dataset = registerDataset("into_worker_lost", glob("worker_lost"), Map.of());
        List<String> started = internalCluster().startDataOnlyNodes(3);
        // The destination stays off these nodes, so the victim holds none of its shards.
        updateIndexSettings(Settings.builder().put("index.routing.allocation.exclude._name", String.join(",", started)), DESTINATION);
        ensureGreen(DESTINATION);
        String coordinator = started.get(0);
        List<String> workers = started.subList(1, started.size());

        String victim = null;
        var probe = roundRobin("FROM " + dataset + " | STATS s = SUM(id)");
        probe.profile(true);
        try (var response = client(coordinator).execute(EsqlQueryAction.INSTANCE, probe).actionGet(TIMEOUT)) {
            for (String worker : workers) {
                if (externalScanNodeNames(response).contains(worker)) {
                    victim = worker;
                    break;
                }
            }
        }
        assertNotNull("a worker started here must be assigned splits", victim);

        CountDownLatch received = new CountDownLatch(1);
        var victimTransport = MockTransportService.getInstance(victim);
        victimTransport.addRequestHandlingBehavior(ComputeService.DATA_ACTION_NAME, (handler, request, channel, task) -> {
            received.countDown();
            // Left unanswered: the node is about to leave, and answering would let it write.
        });
        ActionFuture<EsqlQueryResponse> future = client(coordinator).execute(
            EsqlQueryAction.INSTANCE,
            roundRobin("FROM " + dataset + " | INTO " + DESTINATION)
        );
        try {
            safeAwait(received, TIMEOUT);
            assertTrue(internalCluster().stopNode(victim));
        } finally {
            victimTransport.clearAllRules();
        }
        expectThrows(Exception.class, () -> future.actionGet(TIMEOUT).close());
    }

    private EsqlQueryRequest roundRobin(String query) {
        var request = syncEsqlQueryRequest(query);
        request.pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), "round_robin").build()));
        request.acceptedPragmaRisks(true);
        return request;
    }

    private static long total(List<Integer> rowsPerFile) {
        return rowsPerFile.stream().mapToLong(Integer::longValue).sum();
    }

    private static void assertStats(EsqlQueryResponse response, long total, long created) {
        List<Object> row = singleValue(getValuesList(response));
        assertThat(row.subList(0, 5), equalTo(List.of(total, created, 0L, 0L, 0L)));
    }

    private EsqlQueryRequest request(String query) {
        return request(query, randomFrom(DISTRIBUTION_MODES));
    }

    private EsqlQueryRequest request(String query, String mode) {
        Settings pragmas = Settings.builder().put(QueryPragmas.EXTERNAL_DISTRIBUTION.getKey(), mode).build();
        var request = syncEsqlQueryRequest(query);
        request.pragmas(new QueryPragmas(pragmas));
        request.acceptedPragmaRisks(true);
        return request;
    }

    private Path dir(String name) throws Exception {
        Path dir = createTempDir().resolve(name);
        Files.createDirectories(dir);
        return dir;
    }

    private String glob(String name) {
        return StoragePath.fileUri(dirs.get(name)) + "/*.parquet";
    }

    /** Writes Parquet files with a random number of rows and returns the row count of each. */
    private List<Integer> writeFiles(String name) throws Exception {
        Path dir = dir(name);
        dirs.put(name, dir);
        int files = randomIntBetween(1, 6);
        List<Integer> rowsPerFile = new ArrayList<>();
        for (int f = 0; f < files; f++) {
            int rows = randomIntBetween(2, 400);
            writeParquet(dir.resolve("part_" + f + ".parquet"), rows, 1024);
            rowsPerFile.add(rows);
        }
        return rowsPerFile;
    }

    /**
     * A file whose footer is intact, so that planning reads it, and whose first page header is not, so that scanning its split fails.
     * It sorts after the readable files.
     */
    private void writeUnreadable(String name) throws Exception {
        Path file = writeParquet(dirs.get(name).resolve("part_z.parquet"), 100, 1024);
        byte[] bytes = Files.readAllBytes(file);
        // The first page header follows the 4-byte magic.
        Arrays.fill(bytes, 4, 64, (byte) 0xFF);
        Files.write(file, bytes);
    }
}
