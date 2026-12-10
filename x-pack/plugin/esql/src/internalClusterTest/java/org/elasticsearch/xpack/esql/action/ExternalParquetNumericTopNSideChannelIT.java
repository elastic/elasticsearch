/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetReaderStatus;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.IntFunction;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class ExternalParquetNumericTopNSideChannelIT extends AbstractExternalDataSourceIT {

    private static final TimeValue LONG_TIMEOUT = TimeValue.timeValueMinutes(2);

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testRowGroupSkipAscendingMonotonicData() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC", 10);
            assertIds(result, 0, 10);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testRowGroupSkipDescendingMonotonicData() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> 999L - i);
        try {
            QueryResult result = runTopN(file, "id DESC", 10);
            assertDescendingIds(result, 999, 10);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testPageLevelSkipWithinSingleRowGroup() throws Exception {
        Path file = writeParquetFile(2_000, 64L * 1024 * 1024, 64, i -> (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC", 10);
            assertIds(result, 0, 10);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testSinglePageRowGroupNegativeControlReadsWholeGroup() throws Exception {
        Path file = writeParquetFile(2_000, 64L * 1024 * 1024, 2 * 1024 * 1024, i -> (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC", 10);
            assertIds(result, 0, 10);
            assertThat(result.documentsFound(), greaterThan(1_500L));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testNullsFirstEarlyTermination() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> i < 100 ? null : (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC NULLS FIRST", 50);
            assertEquals(50, result.ids().size());
            for (Long id : result.ids()) {
                assertNull(id);
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testNullsLastDoesNotTriggerEarlyTermination() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> i < 100 ? null : (long) i);
        try {
            QueryResult result = runTopN(file, "id ASC NULLS LAST", 10);
            assertIds(result, 100, 10);
            assertThat(result.documentsFound(), greaterThan(10L));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testOverlappingRowGroupsKeepCorrectness() throws Exception {
        Path file = writeParquetFile(500, 1L, 2 * 1024 * 1024, i -> (long) ((i * 37) % 1_000));
        try {
            QueryResult result = runTopN(file, "id ASC", 50);
            List<Long> expected = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                expected.add((long) ((i * 37) % 1_000));
            }
            expected.sort(Long::compareTo);
            assertEquals(expected.subList(0, 50), result.ids());
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testStatsByLimitSingleFileCollapsedPathSkipsRowGroups() throws Exception {
        int totalRows = 2_000;
        Path file = createTempDir().resolve("single_collapsed_stats.parquet");
        writeStatsParquetFile(file, 512L, 0, totalRows, i -> {
            if (i < 20) {
                return null;
            }
            if (i < 83) {
                return (long) ((i - 20) / 7);
            }
            if (i < 153) {
                return 9L;
            }
            return 10L + (i - 153) / 10;
        }, i -> {
            if (i < 20) {
                return i % 2 == 0 ? null : "g_null";
            }
            if (i < 83) {
                long id = (i - 20) / 7;
                return id == 2 ? null : "g_" + id;
            }
            if (i < 153) {
                return "g_9";
            }
            long id = 10L + (i - 153) / 10;
            return id % 3 == 0 ? null : "g_" + id;
        });

        try {
            String dataset = registerDataset("single_collapsed_stats_sc", StoragePath.fileUri(file), Map.of());
            QueryPragmas boundedPragmas = canUseQueryPragmas()
                ? new QueryPragmas(
                    Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()
                )
                : null;

            String query = "FROM " + dataset + " | STATS c = COUNT(*) BY id, grp | LIMIT 10";
            var request = syncEsqlQueryRequest(query).profile(true);
            if (boundedPragmas != null) {
                request.pragmas(boundedPragmas).acceptedPragmaRisks(true);
            }
            try (var response = run(request, LONG_TIMEOUT)) {
                List<List<Object>> rows = getValuesList(response);
                assertEquals(10, rows.size());
                for (int i = 0; i < 9; i++) {
                    assertEquals(7L, ((Number) rows.get(i).get(0)).longValue());
                    assertEquals((long) i, ((Number) rows.get(i).get(1)).longValue());
                    String expectedGrp = i == 2 ? null : "g_" + i;
                    assertEquals(expectedGrp, rows.get(i).get(2) == null ? null : bytesRefToString(rows.get(i).get(2)));
                }
                assertEquals(70L, ((Number) rows.get(9).get(0)).longValue());
                assertEquals(9L, ((Number) rows.get(9).get(1)).longValue());
                assertEquals("g_9", bytesRefToString(rows.get(9).get(2)));
                if (boundedPragmas != null) {
                    assertThat(
                        "expected row-group skipping on single-file collapsed path",
                        response.documentsFound(),
                        lessThan((long) totalRows)
                    );
                }
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testStatsByLimitMultiFileSkipsExternalSplitsAndRowGroups() throws Exception {
        Path dir = createTempDir();
        int fileCount = 16;
        int rowsPerFile = 300;
        int totalRows = fileCount * rowsPerFile;
        writeShuffledMultiFileStatsDataset(dir, fileCount, rowsPerFile);

        String dataset = registerDataset("multi_stats_asc_sc", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        QueryPragmas boundedPragmas = canUseQueryPragmas()
            ? new QueryPragmas(
                Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()
            )
            : null;

        String query = "FROM " + dataset + " | STATS c = COUNT(*) BY id, grp | LIMIT 10";
        var boundedRequest = syncEsqlQueryRequest(query).profile(true);
        if (boundedPragmas != null) {
            boundedRequest.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(boundedRequest, LONG_TIMEOUT)) {
            assertAscStatsTop10(getValuesList(response));
            if (boundedPragmas != null) {
                ProfileStats stats = extractProfileStats(response);
                assertThat("expected split-queue threshold pruning", stats.splitsProcessed(), lessThan(fileCount));
                assertThat("expected Parquet reader rows emitted < total rows", stats.readerRowsEmitted(), lessThan((long) totalRows));
                assertThat("expected documentsFound < total rows", response.documentsFound(), lessThan((long) totalRows));
            }
        }

        // Also run with default parallel drivers and assert exact counts.
        try (var response = run(syncEsqlQueryRequest(query), LONG_TIMEOUT)) {
            assertAscStatsTop10(getValuesList(response));
        }
    }

    public void testStatsBySortDescNullsLastLimitSkipsExternalSplits() throws Exception {
        Path dir = createTempDir();
        int fileCount = 16;
        int rowsPerFile = 300;
        int totalRows = fileCount * rowsPerFile;
        writeShuffledMultiFileStatsDataset(dir, fileCount, rowsPerFile);

        String dataset = registerDataset("multi_stats_desc_sc", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        QueryPragmas boundedPragmas = canUseQueryPragmas()
            ? new QueryPragmas(
                Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()
            )
            : null;

        String query = "FROM " + dataset + " | STATS c = COUNT(*) BY id, grp | SORT id DESC NULLS LAST | LIMIT 10";
        var request = syncEsqlQueryRequest(query).profile(true);
        if (boundedPragmas != null) {
            request.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(request, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertEquals(10, rows.size());
            for (int i = 0; i < 10; i++) {
                long expectedId = 454L - i;
                assertEquals(10L, ((Number) rows.get(i).get(0)).longValue());
                assertEquals(expectedId, ((Number) rows.get(i).get(1)).longValue());
                String expectedGrp = expectedId % 4 == 0 ? null : "g_" + expectedId;
                assertEquals(expectedGrp, rows.get(i).get(2) == null ? null : bytesRefToString(rows.get(i).get(2)));
            }
            if (boundedPragmas != null) {
                ProfileStats stats = extractProfileStats(response);
                assertThat("expected split-queue threshold pruning", stats.splitsProcessed(), lessThan(fileCount));
                assertThat("expected documentsFound < total rows", response.documentsFound(), lessThan((long) totalRows));
            }
        }
    }

    private static void assertAscStatsTop10(List<List<Object>> rows) {
        assertEquals(10, rows.size());
        for (int i = 0; i < 9; i++) {
            assertEquals(20L, ((Number) rows.get(i).get(0)).longValue());
            assertEquals((long) i, ((Number) rows.get(i).get(1)).longValue());
            String expectedGrp = i == 3 ? null : "g_" + i;
            assertEquals(expectedGrp, rows.get(i).get(2) == null ? null : bytesRefToString(rows.get(i).get(2)));
        }
        assertEquals(150L, ((Number) rows.get(9).get(0)).longValue());
        assertEquals(9L, ((Number) rows.get(9).get(1)).longValue());
        assertEquals("g_9", bytesRefToString(rows.get(9).get(2)));
    }

    private void writeShuffledMultiFileStatsDataset(Path dir, int fileCount, int rowsPerFile) throws IOException {
        int[] order = new int[fileCount];
        for (int i = 0; i < fileCount; i++) {
            order[i] = i;
        }
        for (int i = 0; i < fileCount; i++) {
            int swap = (i * 11 + 5) % fileCount;
            int tmp = order[i];
            order[i] = order[swap];
            order[swap] = tmp;
        }
        for (int i = 0; i < fileCount; i++) {
            int start = order[i] * rowsPerFile;
            writeStatsParquetFile(
                dir.resolve(String.format(Locale.ROOT, "part_%02d.parquet", i)),
                512L,
                start,
                start + rowsPerFile,
                row -> {
                    if (row < 20) {
                        return null;
                    }
                    if (row < 200) {
                        return (long) ((row - 20) / 20);
                    }
                    if (row < 350) {
                        return 9L;
                    }
                    return 10L + (row - 350) / 10;
                },
                row -> {
                    if (row < 20) {
                        return row % 2 == 0 ? null : "g_null";
                    }
                    if (row < 200) {
                        long id = (row - 20) / 20;
                        return id == 3 ? null : "g_" + id;
                    }
                    if (row < 350) {
                        return "g_9";
                    }
                    long id = 10L + (row - 350) / 10;
                    return id % 4 == 0 ? null : "g_" + id;
                }
            );
        }
    }

    private void writeStatsParquetFile(
        Path target,
        long rowGroupSize,
        int startInclusive,
        int endExclusive,
        IntFunction<Long> idForRow,
        IntFunction<String> grpForRow
    ) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("message test { optional int64 id; optional binary grp (UTF8); }");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(rowGroupSize)
                .withPageSize(2 * 1024 * 1024)
                .build()
        ) {
            for (int i = startInclusive; i < endExclusive; i++) {
                Group group = factory.newGroup();
                Long id = idForRow.apply(i);
                if (id != null) {
                    group.add("id", id);
                }
                String grp = grpForRow.apply(i);
                if (grp != null) {
                    group.add("grp", grp);
                }
                writer.write(group);
            }
        }
        Files.write(target, baos.toByteArray());
    }

    private static ProfileStats extractProfileStats(EsqlQueryResponse response) {
        int splitsProcessed = 0;
        long readerRowsEmitted = 0L;
        if (response.profile() != null) {
            for (var driver : response.profile().drivers()) {
                for (var op : driver.operators()) {
                    if (op.status() instanceof AsyncExternalSourceOperator.Status extStatus) {
                        splitsProcessed += extStatus.splitsProcessed();
                        if (extStatus.formatReader() instanceof ParquetReaderStatus parquetStatus) {
                            readerRowsEmitted += parquetStatus.rowsEmitted();
                        } else {
                            readerRowsEmitted += extStatus.rowsEmitted();
                        }
                    }
                }
            }
        }
        return new ProfileStats(splitsProcessed, readerRowsEmitted);
    }

    private record ProfileStats(int splitsProcessed, long readerRowsEmitted) {}

    private QueryResult runTopN(Path file, String order, int limit) throws IOException {
        String dataset = registerDataset("numeric_topn_sc", StoragePath.fileUri(file), Map.of());
        String query = "FROM " + dataset + " | SORT " + order + " | LIMIT " + limit + " | KEEP id, payload";
        var request = syncEsqlQueryRequest(query);
        request.profile(true);
        try (var response = run(request, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            List<Long> ids = new ArrayList<>(rows.size());
            for (List<Object> row : rows) {
                ids.add(row.get(0) == null ? null : ((Number) row.get(0)).longValue());
                Long id = ids.get(ids.size() - 1);
                if (id != null) {
                    assertEquals(payload(id), bytesRefToString(row.get(1)));
                }
            }
            return new QueryResult(ids, response.documentsFound());
        }
    }

    private static void assertIds(QueryResult result, long startInclusive, int count) {
        assertEquals(count, result.ids().size());
        for (int i = 0; i < count; i++) {
            assertEquals(startInclusive + i, result.ids().get(i).longValue());
        }
    }

    private static void assertDescendingIds(QueryResult result, long startInclusive, int count) {
        assertEquals(count, result.ids().size());
        for (int i = 0; i < count; i++) {
            assertEquals(startInclusive - i, result.ids().get(i).longValue());
        }
    }

    private Path writeParquetFile(int rowCount, long rowGroupSize, int pageSize, IntFunction<Long> valueForPosition) throws IOException {
        Path tempFile = createTempDir().resolve("numeric_topn_side_channel.parquet");
        MessageType schema = MessageTypeParser.parseMessageType("message test { optional int64 id; required binary payload (UTF8); }");
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .withRowGroupSize(rowGroupSize)
                .withPageSize(pageSize)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Long id = valueForPosition.apply(i);
                Group group = factory.newGroup();
                if (id != null) {
                    group.add("id", id);
                    group.add("payload", payload(id));
                } else {
                    group.add("payload", "payload_null_" + i);
                }
                writer.write(group);
            }
        }
        Files.write(tempFile, baos.toByteArray());
        return tempFile;
    }

    private static String bytesRefToString(Object cell) {
        if (cell instanceof BytesRef br) {
            return br.utf8ToString();
        }
        return String.valueOf(cell);
    }

    private static String payload(long id) {
        return "payload_" + id;
    }

    private record QueryResult(List<Long> ids, long documentsFound) {}
}
