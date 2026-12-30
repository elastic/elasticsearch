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
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.topn.TopNOperatorStatus;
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
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.function.IntFunction;
import java.util.function.IntToLongFunction;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlCapabilities.Cap.EXTERNAL_COMMAND;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.lessThan;

/**
 * End-to-end coverage for the {@code BYTES_REF} TopN side-channel: a single keyword sort key over an
 * external Parquet source publishes its competitive string bound to the format reader, which prunes
 * row groups that cannot contain a globally competitive row. This is the string counterpart to
 * {@link ExternalParquetNumericTopNSideChannelIT}.
 */
@ESIntegTestCase.ClusterScope(scope = ESIntegTestCase.Scope.SUITE, numDataNodes = 1)
public class ExternalParquetStringTopNSideChannelIT extends AbstractExternalDataSourceIT {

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
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, ExternalParquetStringTopNSideChannelIT::key);
        try {
            // Whether any row group is physically skipped in a tiny single file depends on async
            // prefetch racing the bound, so reduced-read metrics are non-deterministic on 1 small
            // file; deterministic row-group pruning is proven by OptimizedParquetDynamicThresholdTests.
            // We still assert that TopN published a competitive bound in the profile.
            QueryResult result = runTopN(file, "name ASC", 10);
            assertNames(result, 0, 10);
            assertThat(result.minCompetitiveUpdates(), greaterThan(0));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testRowGroupSkipDescendingMonotonicData() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, ExternalParquetStringTopNSideChannelIT::key);
        try {
            QueryResult result = runTopN(file, "name DESC", 10);
            assertDescendingNames(result, 999, 10);
            assertThat(result.minCompetitiveUpdates(), greaterThan(0));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testSinglePageRowGroupNegativeControlReadsWholeGroup() throws Exception {
        Path file = writeParquetFile(2_000, 64L * 1024 * 1024, 2 * 1024 * 1024, ExternalParquetStringTopNSideChannelIT::key);
        try {
            QueryResult result = runTopN(file, "name ASC", 10);
            assertNames(result, 0, 10);
            assertThat(result.documentsFound(), greaterThan(1_500L));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testNullsFirstEarlyTermination() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> i < 100 ? null : key(i));
        try {
            QueryResult result = runTopN(file, "name ASC NULLS FIRST", 50);
            assertEquals(50, result.names().size());
            for (String name : result.names()) {
                assertNull(name);
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testNullsLastDoesNotTriggerEarlyTermination() throws Exception {
        Path file = writeParquetFile(1_000, 1L, 2 * 1024 * 1024, i -> i < 100 ? null : key(i));
        try {
            QueryResult result = runTopN(file, "name ASC NULLS LAST", 10);
            assertNames(result, 100, 10);
            assertThat(result.documentsFound(), greaterThan(10L));
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public void testOverlappingRowGroupsKeepCorrectness() throws Exception {
        Path file = writeParquetFile(500, 1L, 2 * 1024 * 1024, i -> key((i * 37) % 1_000));
        try {
            QueryResult result = runTopN(file, "name ASC", 50);
            List<String> expected = new ArrayList<>();
            for (int i = 0; i < 500; i++) {
                expected.add(key((i * 37) % 1_000));
            }
            expected.sort(String::compareTo);
            assertEquals(expected.subList(0, 50), result.names());
        } finally {
            Files.deleteIfExists(file);
        }
    }

    /**
    * Regression for : sorting a {@code UTF8}-annotated Parquet column that actually
     * holds malformed UTF-8 (e.g. Spark output) must not throw {@link ArrayIndexOutOfBoundsException}
     * from the TopN Utf8 encoder. The reader sanitizes such bytes to {@code U+FFFD} on read, so the sort
     * completes and every returned value is well-formed UTF-8.
     */
    public void testSortOverInvalidUtf8DoesNotCrash() throws Exception {
        assumeTrue("requires EXTERNAL command capability", EXTERNAL_COMMAND.isEnabled());
        byte[][] names = {
            { (byte) 0xF8, (byte) 0xFF },              // lead bytes that index past the 248-entry table
            { (byte) 0xC3, (byte) 0x28 },              // truncated 2-byte sequence
            "valid".getBytes(java.nio.charset.StandardCharsets.UTF_8),
            { (byte) 0xED, (byte) 0xA0, (byte) 0x80 }, // surrogate half
        };
        Path file = writeParquetFileRawNames(names);
        try {
            String query = "EXTERNAL \"" + StoragePath.fileUri(file) + "\" | SORT name ASC | LIMIT 100 | KEEP name";
            try (var response = run(syncEsqlQueryRequest(query), LONG_TIMEOUT)) {
                // Reaching this point at all is the regression check: the malformed lead bytes previously
                // threw ArrayIndexOutOfBoundsException from the TopN Utf8 encoder before any rows returned.
                List<List<Object>> rows = getValuesList(response);
                assertEquals(names.length, rows.size());
                List<String> values = new ArrayList<>(rows.size());
                for (List<Object> row : rows) {
                    values.add(row.get(0) == null ? null : bytesRefToString(row.get(0)));
                }
                assertTrue("valid value must round-trip unchanged", values.contains("valid"));
                // Every malformed input surfaces sanitized, carrying the replacement character.
                long sanitized = values.stream().filter(v -> v != null && v.indexOf('\uFFFD') >= 0).count();
                assertEquals(names.length - 1L, sanitized);
            }
        } finally {
            Files.deleteIfExists(file);
        }
    }

    private Path writeParquetFileRawNames(byte[][] names) throws IOException {
        Path tempFile = createTempDir().resolve("invalid_utf8_names.parquet");
        MessageType schema = MessageTypeParser.parseMessageType(
            "message test { optional binary name (UTF8); required binary payload (UTF8); }"
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < names.length; i++) {
                Group group = factory.newGroup();
                group.add("name", Binary.fromConstantByteArray(names[i]));
                group.add("payload", "payload_" + i);
                writer.write(group);
            }
        }
        Files.write(tempFile, baos.toByteArray());
        return tempFile;
    }

    public void testFilteredNumericAndMultiKeyTopNAcrossRowGroupsAndFiles() throws Exception {
        Path dir = createTempDir();
        // Write 16 files in shuffled range order covering 0..4799 (300 rows each, multiple row groups
        // per file), with ties on `grp` (grp = i / 5) and null `grp` rows for i < 20.
        int fileCount = 16;
        int rowsPerFile = 300;
        int totalRows = fileCount * rowsPerFile;
        int[] order = new int[fileCount];
        for (int i = 0; i < fileCount; i++) {
            order[i] = i;
        }
        // Deterministic shuffle so best-first ordering must reorder the queue.
        for (int i = 0; i < fileCount; i++) {
            int swap = (i * 11 + 5) % fileCount;
            int tmp = order[i];
            order[i] = order[swap];
            order[swap] = tmp;
        }
        for (int i = 0; i < fileCount; i++) {
            int start = order[i] * rowsPerFile;
            writeMultiColParquet(dir.resolve(String.format(Locale.ROOT, "part_%02d.parquet", i)), 512L, start, start + rowsPerFile);
        }

        String dataset = registerDataset("multi_topn_sc", StoragePath.fileUri(dir) + "/*.parquet", Map.of());
        // Pin concurrency to 1 and page_size to 10 so the single driver fills its 10-page buffer
        // (100 rows < 300 rows in split 0) and pauses for TopN to publish a bound before split 1 is
        // claimed — keeping skip assertions deterministic regardless of host CPU count.
        QueryPragmas boundedPragmas = canUseQueryPragmas()
            ? new QueryPragmas(
                Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 10).build()
            )
            : null;

        // 1. WHERE + numeric SORT DESC LIMIT (exercises generic TopNOperator + numeric SharedMinCompetitive)
        String q1 = "FROM " + dataset + " | WHERE keep_flag == true | SORT id DESC | LIMIT 10 | KEEP id, name";
        var req1 = syncEsqlQueryRequest(q1).profile(true);
        if (boundedPragmas != null) {
            req1.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(req1, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertEquals(10, rows.size());
            // keep_flag == true for even ids, largest in 0..4799 are 4798, 4796, ..., 4780
            for (int i = 0; i < 10; i++) {
                assertEquals((totalRows - 2L) - 2L * i, ((Number) rows.get(i).get(0)).longValue());
            }
            ProfileStats stats = extractProfileStats(response);
            assertThat("expected TopN to publish competitive bound updates", stats.minCompetitiveUpdates(), greaterThan(0));
            if (boundedPragmas != null) {
                assertThat(
                    "expected split-queue threshold pruning (splitsProcessed < fileCount)",
                    stats.splitsProcessed(),
                    lessThan(fileCount)
                );
                assertThat(
                    "expected Parquet reader rows emitted to be less than total rows",
                    stats.readerRowsEmitted(),
                    lessThan((long) totalRows)
                );
                assertThat(response.documentsFound(), lessThan((long) totalRows));
            }
        }

        // 2. Narrow projection (< 3 columns) with WHERE + numeric SORT ASC LIMIT
        String q2 = "FROM " + dataset + " | WHERE id >= 50 | SORT id ASC | LIMIT 5 | KEEP id";
        var req2 = syncEsqlQueryRequest(q2).profile(true);
        if (boundedPragmas != null) {
            req2.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(req2, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertEquals(5, rows.size());
            for (int i = 0; i < 5; i++) {
                assertEquals(50L + i, ((Number) rows.get(i).get(0)).longValue());
            }
            ProfileStats stats = extractProfileStats(response);
            assertThat("expected TopN to publish competitive bound updates", stats.minCompetitiveUpdates(), greaterThan(0));
            if (boundedPragmas != null) {
                assertThat(
                    "expected split-queue threshold pruning (splitsProcessed < fileCount)",
                    stats.splitsProcessed(),
                    lessThan(fileCount)
                );
                assertThat(
                    "expected Parquet reader rows emitted to be less than total rows",
                    stats.readerRowsEmitted(),
                    lessThan((long) totalRows)
                );
                assertThat(response.documentsFound(), lessThan((long) totalRows));
            }
        }

        // 3. Multi-key SORT with ties across row groups/files
        String q3 = "FROM " + dataset + " | SORT grp ASC NULLS LAST, id DESC | LIMIT 12 | KEEP grp, id";
        var req3 = syncEsqlQueryRequest(q3).profile(true);
        if (boundedPragmas != null) {
            req3.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(req3, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertEquals(12, rows.size());
            // Non-null grp values start at id=20 (grp = 4), 5 rows per grp:
            // grp=4 -> ids 24,23,22,21,20; grp=5 -> ids 29,28,27,26,25; grp=6 -> ids 34,33
            long[] expectedGrps = { 4, 4, 4, 4, 4, 5, 5, 5, 5, 5, 6, 6 };
            long[] expectedIds = { 24, 23, 22, 21, 20, 29, 28, 27, 26, 25, 34, 33 };
            for (int i = 0; i < 12; i++) {
                assertEquals(expectedGrps[i], ((Number) rows.get(i).get(0)).longValue());
                assertEquals(expectedIds[i], ((Number) rows.get(i).get(1)).longValue());
            }
            ProfileStats stats = extractProfileStats(response);
            assertThat("expected TopN to publish competitive bound updates", stats.minCompetitiveUpdates(), greaterThan(0));
            if (boundedPragmas != null) {
                assertThat(
                    "expected split-queue threshold pruning (splitsProcessed < fileCount)",
                    stats.splitsProcessed(),
                    lessThan(fileCount)
                );
                assertThat(
                    "expected Parquet reader rows emitted to be less than total rows",
                    stats.readerRowsEmitted(),
                    lessThan((long) totalRows)
                );
                assertThat(response.documentsFound(), lessThan((long) totalRows));
            }
        }

        // 4. Multi-key NULLS FIRST: more than LIMIT nulls exist (ids 0..19 -> 20 nulls),
        // secondary key (id DESC) MUST still pick ids 19..10 without premature markNoFurtherCandidates()!
        String q4 = "FROM " + dataset + " | SORT grp ASC NULLS FIRST, id DESC | LIMIT 10 | KEEP grp, id";
        var req4 = syncEsqlQueryRequest(q4).profile(true);
        if (boundedPragmas != null) {
            req4.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(req4, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertEquals(10, rows.size());
            for (int i = 0; i < 10; i++) {
                assertNull(rows.get(i).get(0));
                assertEquals(19L - i, ((Number) rows.get(i).get(1)).longValue());
            }
            ProfileStats stats = extractProfileStats(response);
            assertThat("expected TopN to publish competitive bound updates", stats.minCompetitiveUpdates(), greaterThan(0));
        }
    }

    public void testUnionByNameMixedDatetimeAndDateNanosTopN() throws Exception {
        Path dir = createTempDir();
        // Name the older DATE_NANOS file first so it is scanned before the DATETIME file and
        // publishes a nanosecond bound into TopN before the DATETIME file opens.
        long olderBaseMicros = 1767225600_000_000L; // 2026-01-01T00:00:00Z
        writeTimestampParquet(
            dir.resolve("part_00_date_nanos.parquet"),
            "TIMESTAMP(MICROS,true)",
            20,
            i -> olderBaseMicros + i * 60_000_000L,
            i -> (long) i
        );
        // File 2: DATETIME (TIMESTAMP(MILLIS)) with newer timestamps (2026-01-02T00:00:00Z + i minutes).
        long newerBaseMillis = 1767312000000L; // 2026-01-02T00:00:00Z
        writeTimestampParquet(
            dir.resolve("part_01_datetime.parquet"),
            "TIMESTAMP(MILLIS,true)",
            10,
            i -> newerBaseMillis + i * 60_000L,
            i -> 100L + i
        );

        String dataset = registerDataset(
            "ubn_mixed_ts_topn",
            StoragePath.fileUri(dir) + "/*.parquet",
            Map.of("schema_resolution", "union_by_name")
        );
        QueryPragmas boundedPragmas = canUseQueryPragmas()
            ? new QueryPragmas(
                Settings.builder().put(QueryPragmas.TASK_CONCURRENCY.getKey(), 1).put(QueryPragmas.PAGE_SIZE.getKey(), 5).build()
            )
            : null;

        // Multi-key SORT ts DESC, id ASC | LIMIT 5: File 2 (DATETIME) rows are newer and must win
        // even when File 1 (DATE_NANOS) is scanned first.
        String multiKey = "FROM " + dataset + " | SORT ts DESC, id ASC | LIMIT 5 | KEEP id";
        var multiReq = syncEsqlQueryRequest(multiKey);
        if (boundedPragmas != null) {
            multiReq.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(multiReq, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertEquals(5, rows.size());
            for (int i = 0; i < 5; i++) {
                assertEquals(109L - i, ((Number) rows.get(i).get(0)).longValue());
            }
        }

        // Single-key SORT ts DESC | LIMIT 5 (NumericTopNOperator path): same requirement.
        String singleKey = "FROM " + dataset + " | SORT ts DESC | LIMIT 5 | KEEP ts";
        var singleReq = syncEsqlQueryRequest(singleKey);
        if (boundedPragmas != null) {
            singleReq.pragmas(boundedPragmas).acceptedPragmaRisks(true);
        }
        try (var response = run(singleReq, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            assertEquals(5, rows.size());
            for (int i = 0; i < 5; i++) {
                Instant expected = Instant.ofEpochMilli(newerBaseMillis + (9 - i) * 60_000L);
                assertEquals(expected, Instant.parse(rows.get(i).get(0).toString()));
            }
        }
    }

    private void writeTimestampParquet(
        Path target,
        String timestampLogicalType,
        int rowCount,
        IntToLongFunction tsForRow,
        IntToLongFunction idForRow
    ) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message test { required int64 ts (" + timestampLogicalType + "); required int64 id; }"
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group group = factory.newGroup();
                group.add("ts", tsForRow.applyAsLong(i));
                group.add("id", idForRow.applyAsLong(i));
                writer.write(group);
            }
        }
        Files.write(target, baos.toByteArray());
    }

    private void writeMultiColParquet(Path target, long rowGroupSize, int startInclusive, int endExclusive) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message test { required int64 id; optional int64 grp; required boolean keep_flag; required binary name (UTF8); }"
        );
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
                group.add("id", (long) i);
                if (i >= 20) {
                    group.add("grp", (long) (i / 5));
                }
                group.add("keep_flag", (i & 1) == 0);
                group.add("name", key(i));
                writer.write(group);
            }
        }
        Files.write(target, baos.toByteArray());
    }

    private QueryResult runTopN(Path file, String order, int limit) throws IOException {
        String dataset = registerDataset("string_topn_sc", StoragePath.fileUri(file), Map.of());
        String query = "FROM " + dataset + " | SORT " + order + " | LIMIT " + limit + " | KEEP name, payload";
        var request = syncEsqlQueryRequest(query);
        request.profile(true);
        try (var response = run(request, LONG_TIMEOUT)) {
            List<List<Object>> rows = getValuesList(response);
            List<String> names = new ArrayList<>(rows.size());
            for (List<Object> row : rows) {
                String name = row.get(0) == null ? null : bytesRefToString(row.get(0));
                names.add(name);
                if (name != null) {
                    assertEquals(payload(name), bytesRefToString(row.get(1)));
                }
            }
            ProfileStats stats = extractProfileStats(response);
            return new QueryResult(names, response.documentsFound(), stats.minCompetitiveUpdates());
        }
    }

    private static ProfileStats extractProfileStats(EsqlQueryResponse response) {
        int minCompetitiveUpdates = 0;
        int splitsProcessed = 0;
        long readerRowsEmitted = 0L;
        if (response.profile() != null) {
            for (var driver : response.profile().drivers()) {
                for (var op : driver.operators()) {
                    if (op.status() instanceof TopNOperatorStatus topNStatus && topNStatus.minCompetitiveUpdateCount() != null) {
                        minCompetitiveUpdates += topNStatus.minCompetitiveUpdateCount();
                    }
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
        return new ProfileStats(minCompetitiveUpdates, splitsProcessed, readerRowsEmitted);
    }

    private static void assertNames(QueryResult result, int startInclusive, int count) {
        assertEquals(count, result.names().size());
        for (int i = 0; i < count; i++) {
            assertEquals(key(startInclusive + i), result.names().get(i));
        }
    }

    private static void assertDescendingNames(QueryResult result, int startInclusive, int count) {
        assertEquals(count, result.names().size());
        for (int i = 0; i < count; i++) {
            assertEquals(key(startInclusive - i), result.names().get(i));
        }
    }

    private Path writeParquetFile(int rowCount, long rowGroupSize, int pageSize, IntFunction<String> valueForPosition) throws IOException {
        Path tempFile = createTempDir().resolve("string_topn_side_channel.parquet");
        MessageType schema = MessageTypeParser.parseMessageType(
            "message test { optional binary name (UTF8); required binary payload (UTF8); }"
        );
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
                String name = valueForPosition.apply(i);
                Group group = factory.newGroup();
                if (name != null) {
                    group.add("name", name);
                    group.add("payload", payload(name));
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

    private static String key(int position) {
        return String.format(Locale.ROOT, "key%06d", position);
    }

    private static String payload(String name) {
        return "payload_" + name;
    }

    private record QueryResult(List<String> names, long documentsFound, int minCompetitiveUpdates) {}

    private record ProfileStats(int minCompetitiveUpdates, int splitsProcessed, long readerRowsEmitted) {}
}
