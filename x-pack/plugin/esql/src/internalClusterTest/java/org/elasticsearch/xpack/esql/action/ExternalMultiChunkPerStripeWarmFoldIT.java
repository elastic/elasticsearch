/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.compute.operator.exchange.ExchangeService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.xpack.esql.datasource.csv.CsvDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.gzip.GzipDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.AsyncExternalSourceOperator;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheTestAccess;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.execution.PlanExecutor;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.notNullValue;

/**
 * Warm short-circuit regression coverage for the <b>parallel multiple-chunks-per-stripe</b> read geometry, for
 * EVERY row format. The sibling fold ITs leave a hole this test closes:
 * <ul>
 *   <li>{@link ExternalMultiFileWarmAggregateFoldIT} writes files below the segment-size chunking threshold, so
 *       each file is read whole (one authoritative summary) and never parallel-chunked.</li>
 *   <li>{@link ExternalNdJsonMultiStripeFoldIT} pins parallelism to 1 (again a whole-file read), and uses a 64kb
 *       stripe far smaller than a read chunk, so a chunk spans MANY stripes.</li>
 * </ul>
 * Neither exercises the bench shape: a file large enough to split into several real read chunks, with a stripe
 * grid LARGER than a chunk so each stripe is stitched together from MULTIPLE parallel chunks via the coordinator's
 * per-stripe byte-range interval-cover fold. That is exactly the geometry where NDJSON's retired page-capped
 * striping used to leave the fold incomplete and warm {@code COUNT(*)}/{@code MIN}/{@code MAX} re-scanned the file
 * while CSV/TSV short-circuited. Any reader that stops committing per-stripe stats for this realistic shape (or
 * regresses the whole-file EOF marker so the {@code 0..K} fold never closes) must fail this test. The geometry
 * itself is asserted from the cold profile's captured contributions ({@link #assertMultiChunkPerStripeGeometry}),
 * so a silent degradation fails loudly instead of passing vacuously (a whole-file summary is authoritative and
 * would still short-circuit warm).
 * <p>
 * What that assertion can see is bounded by the staging of a stripe's pieces. A stripe reaches the coordinator
 * as ONE contribution spanning its whole grid cell, carrying the geometry of the piece that owns each edge, so
 * the number of chunks that built it is not visible here — which is the model working rather than a gap, since
 * a stripe's content is defined to be independent of how the read was chunked. The assertion therefore checks
 * the tiling the fold depends on: every contribution is a chunked
 * one, the grid is the pinned one, each stripe is staged exactly once, starts land on grid lines, every stripe
 * but the last covers its whole cell, and exactly one is terminal. That catches a whole-file degradation, a grid
 * that stops subdividing, a cover left with a hole in it, and an EOF marker that never closes. It does NOT
 * catch a read that used one chunk per stripe, because such a read produces byte-identical contributions; the
 * several-chunks-per-stripe shape is held by the settings pinned below -- a stripe grid larger than the read
 * segment -- and by {@code StripeStatsStagingTests}, where the pieces still exist to be counted.
 * <p>
 * Each file is ~12 MB (well over the default 4 MB segment size, so the parallel-parse path yields ~3 chunks per file), the
 * stripe grid is pinned to 6 MB (larger than a 4 MB chunk, so every stripe spans a chunk boundary), and the
 * dataset spans multiple files. Columns cover a LONG stats column and a temporal (DATETIME) stats column — the
 * bench {@code EventDate} shape — so both {@code MIN}/{@code MAX} over a plain integer and over a date short-circuit.
 * Runs for CSV, NDJSON, and gzip-compressed NDJSON (which drives the sibling {@code StreamingParallelParsingCoordinator}
 * over the decompressed stream); TSV shares the CSV reader's stripe path.
 */
public class ExternalMultiChunkPerStripeWarmFoldIT extends AbstractExternalDataSourceIT {

    private static final int FILE_COUNT = 2;
    /** Twice the files, so each file keeps at least two parser threads when both are read at once on one node. */
    private static final int PROCESSORS = 2 * FILE_COUNT;
    private static final int ROWS_PER_FILE = 120_000; // ~12 MB/file once padded -> 3 chunks at the 4 MB segment size
    private static final long TOTAL = (long) FILE_COUNT * ROWS_PER_FILE;
    private static final long TS_BASE_MILLIS = 1_577_836_800_000L; // 2020-01-01T00:00:00Z
    /** The stripe grid the node settings pin, larger than a read segment so every stripe spans a chunk boundary. */
    private static final long STRIPE_BYTES = 6L * 1024 * 1024;

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(CsvDataSourcePlugin.class, NdJsonDataSourcePlugin.class, GzipDataSourcePlugin.class);
    }

    /**
     * Registers {@link InternalExchangePlugin} so the short inactive-sink reap interval below is a known
     * node setting. Without it the reaper runs at its 5-minute default and a data-node exchange sink whose
     * async post-query cleanup lags the test's teardown window is not removed in time — the CI-only
     * "Leftover exchanges" / "Request breaker not reset" teardown failure the sibling multi-file fold IT hit.
     */
    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), InternalExchangePlugin.class);
    }

    @Override
    protected Settings nodeSettings(int nodeOrdinal, Settings otherSettings) {
        return Settings.builder()
            .put(super.nodeSettings(nodeOrdinal, otherSettings))
            // Stripe (6 MB) LARGER than the default 4 MB read segment: every stripe spans a chunk boundary, so
            // the per-stripe interval-cover must stitch fragments from more than one parallel chunk. This is the
            // "multiple chunks per stripe" geometry the sibling fold ITs (64kb stripe, or parallelism 1) never hit.
            .put("esql.external.cache.stripe.size", "6mb")
            // Empty-pragma parse width is node.processors shared between the splits read at once. InternalTestCluster
            // randomizes node.processors 1–4, and the snapshot-only external_parsing_parallelism pragma cannot pin
            // release ITs, so lock processors at 4 (capped by host CPUs): the FILE_COUNT files then get at least 2
            // parser threads each even when both are read side by side on one node, and the parallel-chunk path runs.
            .put(EsExecutors.NODE_PROCESSORS_SETTING.getKey(), Math.min(PROCESSORS, EsExecutors.allocatedProcessors(Settings.EMPTY)))
            // Reap inactive exchange sinks within a few seconds (default is 5 minutes) so a data-node sink whose
            // async cleanup trails the query response is released well inside the exchange/breaker teardown checks.
            .put(ExchangeService.INACTIVE_SINKS_INTERVAL_SETTING, TimeValue.timeValueMillis(between(3000, 4000)))
            .build();
    }

    /**
     * Pins every query to one coordinator: the reconciled schema cache is per-coordinator, so the cold scan and
     * the warm short-circuit must hit the same node (mirrors {@link ExternalMultiFileWarmAggregateFoldIT}).
     */
    @Override
    public EsqlQueryResponse run(EsqlQueryRequest request, TimeValue timeout) {
        try {
            return client(internalCluster().getMasterName()).execute(EsqlQueryAction.INSTANCE, request).actionGet(timeout);
        } catch (ElasticsearchTimeoutException e) {
            throw new AssertionError("timeout", e);
        }
    }

    public void testCsvMultiChunkPerStripeWarmShortCircuit() throws Exception {
        assertWarmAggregatesShortCircuit(writeAndRegister("csv"));
    }

    public void testNdjsonMultiChunkPerStripeWarmShortCircuit() throws Exception {
        assertWarmAggregatesShortCircuit(writeAndRegister("ndjson"));
    }

    /**
     * gzip-compressed NDJSON drives {@code StreamingParallelParsingCoordinator} (the decompressed-stream parallel
     * path) instead of {@code ParallelParsingCoordinator}. It is a stream-only source, so it is read as a single
     * serial decompressing stream cut into record-aligned chunks; the per-stripe fold must still reach whole-file
     * completeness over the decompressed byte grid for the warm aggregate to short-circuit.
     */
    public void testGzipNdjsonMultiChunkPerStripeWarmShortCircuit() throws Exception {
        assertWarmAggregatesShortCircuit(writeAndRegister("ndjson.gz"));
    }

    /**
     * Cold-then-warm for COUNT(*), MIN/MAX over a LONG column, and MIN/MAX over a DATETIME column. Each warm pass
     * must short-circuit ({@code documentsFound == 0}), proving the per-stripe fold reached whole-file completeness
     * across chunks and files. COUNT(*) runs first so its row-count-only per-file entries are in place before
     * MIN/MAX, reproducing the production ordering.
     */
    private void assertWarmAggregatesShortCircuit(DatasetFiles under) {
        String dataset = under.dataset();
        // The multi-chunk-per-stripe geometry requires the parallel-parse path (external_parsing_parallelism > 1). That
        // pragma is snapshot-only (rejected in release builds), so this test relies on node.processors pinned in
        // nodeSettings (PROCESSORS, or host CPUs if lower) and skips on a runner with too few processors to give each
        // of the FILE_COUNT files more than one parser thread, where the read would be a whole-file sequential scan
        // and the geometry would not be exercised.
        assumeTrue(
            "multi-chunk-per-stripe geometry needs more than one parser thread per file (node.processors > FILE_COUNT)",
            EsExecutors.allocatedProcessors(Settings.EMPTY) > FILE_COUNT
        );
        String countQuery = "FROM " + dataset + " | STATS c = COUNT(*)";
        Map<String, List<Map<String, Object>>> coldContributions;
        try (var response = runProfiled(countQuery)) {
            assertSingleLong(response, TOTAL);
            assertThat("cold COUNT(*) reads every row", response.documentsFound(), equalTo(TOTAL));
            coldContributions = capturedContributionsByPath(response);
        }
        ExternalSourceCacheService cacheService = internalCluster().getInstance(PlanExecutor.class, internalCluster().getMasterName())
            .cacheService();
        // Zero documents scanned does not say the per-file records answered: over a glob the dataset aggregate
        // short-circuits the count either way, so a contribution refused for some files and accepted for others
        // passes every value assertion here while leaving those files cold forever. Two signals separate the
        // cases — every file carrying a harvested count, and the aggregate fallback not firing.
        assertThat(
            "every file the cold scan read must carry a harvested row count",
            ExternalSourceCacheTestAccess.enrichedPerFileEntries(cacheService, under.marker()),
            equalTo(FILE_COUNT)
        );
        long fallbacksBefore = ExternalSourceCacheTestAccess.datasetAggregateFallbacks(cacheService);
        try (var response = runProfiled(countQuery)) {
            assertSingleLong(response, TOTAL);
            assertThat("warm COUNT(*) must short-circuit across multi-chunk-per-stripe files", response.documentsFound(), equalTo(0L));
        }
        assertThat(
            "the warm count must come from the per-file records, not from the dataset-aggregate fallback",
            ExternalSourceCacheTestAccess.datasetAggregateFallbacks(cacheService),
            equalTo(fallbacksBefore)
        );
        // Only meaningful AFTER the warm assertion: the warm serve firing proves the cold profile's
        // contribution snapshot was the complete reconcile input (see capturedContributionsByPath),
        // so the geometry read below cannot race the producer-completion async hop.
        assertMultiChunkPerStripeGeometry(coldContributions);

        String longQuery = "FROM " + dataset + " | STATS lo = MIN(value), hi = MAX(value)";
        try (var response = runProfiled(longQuery)) {
            assertMinMax(response, 0L, TOTAL - 1);
            assertThat("cold MIN/MAX(long) reads every row", response.documentsFound(), equalTo(TOTAL));
        }
        try (var response = runProfiled(longQuery)) {
            assertMinMax(response, 0L, TOTAL - 1);
            assertThat("warm MIN/MAX(long) must short-circuit across multi-chunk-per-stripe files", response.documentsFound(), equalTo(0L));
        }

        // Temporal (DATETIME) stats column — the bench EventDate shape. MIN/MAX over a date must short-circuit AND
        // serve the true extrema. The cold full scan is authoritative; the warm serve must return the identical row
        // (representation-agnostic — the DATETIME rendering is whatever the cold scan produced), not just fire.
        String dateQuery = "FROM " + dataset + " | STATS lo = MIN(ts), hi = MAX(ts)";
        List<Object> coldDateExtrema;
        try (var response = runProfiled(dateQuery)) {
            coldDateExtrema = getValuesList(response).get(0);
            assertThat("cold MIN/MAX(date) reads every row", response.documentsFound(), equalTo(TOTAL));
        }
        try (var response = runProfiled(dateQuery)) {
            assertThat("warm MIN/MAX(date) must serve the cold extrema", getValuesList(response).get(0), equalTo(coldDateExtrema));
            assertThat("warm MIN/MAX(date) must short-circuit across multi-chunk-per-stripe files", response.documentsFound(), equalTo(0L));
        }
    }

    /**
     * Runs {@code query} with profiling on. {@code external_parsing_parallelism} is NOT pinned here: it is a
     * snapshot-only pragma (a request carrying it is rejected in release builds), so the parallel-parse path
     * relies on {@code node.processors} pinned in {@link #nodeSettings}, which the {@code assumeTrue} in
     * {@link #assertWarmAggregatesShortCircuit} requires the host to support above {@code FILE_COUNT}.
     */
    private EsqlQueryResponse runProfiled(String query) {
        return run(syncEsqlQueryRequest(query).profile(true), TimeValue.timeValueMinutes(5));
    }

    private static void assertSingleLong(EsqlQueryResponse response, long expected) {
        List<List<Object>> rows = getValuesList(response);
        assertThat(rows.size(), equalTo(1));
        assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(expected));
    }

    private static void assertMinMax(EsqlQueryResponse response, long expectedMin, long expectedMax) {
        List<List<Object>> rows = getValuesList(response);
        assertThat(rows.size(), equalTo(1));
        assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo(expectedMin));
        assertThat(((Number) rows.get(0).get(1)).longValue(), equalTo(expectedMax));
    }

    /**
     * The scan's per-file stats contributions, read off the query profile's
     * {@link AsyncExternalSourceOperator.Status#capturedSourceMetadata()}. This is the exact payload the
     * coordinator reconciled into the schema cache: the driver captures each operator's status ONCE at
     * close, and both the response profile and {@code DriverCompletionInfo} (the reconcile input) read
     * that same snapshot. The snapshot is only guaranteed complete once the producer has drained — the
     * async hop {@link ExternalSourceProfileIT} documents — which the caller proves by asserting the warm
     * short-circuit BEFORE interrogating this map: the warm serve can only fire if the reconcile saw the
     * complete stripe cover, and the reconcile input IS this snapshot.
     */
    private static Map<String, List<Map<String, Object>>> capturedContributionsByPath(EsqlQueryResponse response) {
        assertThat("query must run with profile(true) to read the scan's contributions", response.profile(), notNullValue());
        Map<String, List<Map<String, Object>>> byPath = new HashMap<>();
        for (var driver : response.profile().drivers()) {
            for (var op : driver.operators()) {
                if (op.status() instanceof AsyncExternalSourceOperator.Status status) {
                    for (var e : status.capturedSourceMetadata().entrySet()) {
                        byPath.computeIfAbsent(e.getKey(), k -> new ArrayList<>()).addAll(e.getValue());
                    }
                }
            }
        }
        return byPath;
    }

    /**
     * Asserts the cold read actually exercised the read geometry this test exists for. The warm assertions
     * alone cannot see it: a read that silently degrades to a whole-file pass still short-circuits warm — a
     * whole-file summary is authoritative — so the coverage this suite adds over the sibling fold ITs would
     * evaporate invisibly on a config or reader change.
     * <p>
     * It asserts the tiling the fold depends on, and not the chunk count behind a stripe, which staging makes
     * unobservable here (see the class note): every contribution is a chunked one, the grid is the pinned one,
     * each stripe is staged exactly once, every start lands on its grid line, every stripe but the last covers
     * its whole cell, and exactly one is terminal. That catches a whole-file degradation, a grid that stops
     * subdividing, a cover left with a hole in it, and an EOF marker that never closes.
     */
    private static void assertMultiChunkPerStripeGeometry(Map<String, List<Map<String, Object>>> contributionsByPath) {
        assertThat("every file must contribute captured stats", contributionsByPath.keySet(), hasSize(FILE_COUNT));
        for (Map.Entry<String, List<Map<String, Object>>> file : contributionsByPath.entrySet()) {
            String path = file.getKey();
            Map<Long, long[]> cellByStripe = new HashMap<>();
            long terminal = 0;
            for (Map<String, Object> contribution : file.getValue()) {
                assertTrue(
                    "file [" + path + "] must be read as parallel chunks, not a whole-file pass",
                    Boolean.TRUE.equals(contribution.get(ExternalStats.PARTIAL_CHUNK_KEY))
                );
                assertThat(
                    "file [" + path + "] must address its stripes on the pinned grid",
                    ((Number) contribution.get(ExternalStats.STRIPE_SIZE_KEY)).longValue(),
                    equalTo(STRIPE_BYTES)
                );
                long ordinal = ((Number) contribution.get(ExternalStats.STRIPE_ORDINAL_KEY)).longValue();
                long start = ((Number) contribution.get(ExternalStats.COVERAGE_START_KEY)).longValue();
                long end = ((Number) contribution.get(ExternalStats.COVERAGE_END_KEY)).longValue();
                assertNull(
                    "file [" + path + "] staged stripe [" + ordinal + "] more than once, so its cover has a hole in it",
                    cellByStripe.put(ordinal, new long[] { start, end })
                );
                assertThat(
                    "file [" + path + "] stripe [" + ordinal + "] must start on its grid line",
                    start,
                    equalTo(ordinal * STRIPE_BYTES)
                );
                assertTrue("file [" + path + "] stripe [" + ordinal + "] must cover bytes", end > start);
                if (Boolean.TRUE.equals(contribution.get(ExternalStats.COVERAGE_IS_LAST_KEY))) {
                    terminal++;
                }
            }
            long stripes = cellByStripe.size();
            assertThat(
                "file [" + path + "] must span several stripes, or the pinned grid is not subdividing it: " + cellByStripe.keySet(),
                stripes,
                greaterThan(1L)
            );
            for (long ordinal = 0; ordinal < stripes - 1; ordinal++) {
                long[] cell = cellByStripe.get(ordinal);
                assertNotNull("file [" + path + "] is missing stripe [" + ordinal + "]", cell);
                assertThat(
                    "file [" + path + "] stripe [" + ordinal + "] must cover its whole grid cell, not stop short of it",
                    cell[1],
                    equalTo((ordinal + 1) * STRIPE_BYTES)
                );
            }
            assertThat("file [" + path + "] must mark exactly one stripe terminal", terminal, equalTo(1L));
        }
    }

    /**
     * A registered dataset together with the substring that isolates its per-file cache entries from every other
     * test's: the cluster is shared across methods, so the format suffix alone would also match a sibling's files.
     */
    private record DatasetFiles(String dataset, String marker) {}

    /** Writes {@code FILE_COUNT} files of the given format into a directory and registers the glob as a dataset. */
    private DatasetFiles writeAndRegister(String format) throws IOException {
        Path dir = createTempDir();
        long v = 0;
        for (int f = 0; f < FILE_COUNT; f++) {
            Path file = dir.resolve("part-" + f + "." + format);
            v = switch (format) {
                case "csv" -> writeCsvFile(file, v);
                case "ndjson" -> writeNdjsonFile(file, v, false);
                case "ndjson.gz" -> writeNdjsonFile(file, v, true);
                default -> throw new IllegalArgumentException("unknown format: " + format);
            };
        }
        String dirUri = StoragePath.fileUri(dir);
        if (dirUri.endsWith("/") == false) {
            dirUri += "/";
        }
        return new DatasetFiles(registerDataset("multichunk_" + format, dirUri + "*." + format, Map.of()), dir.getFileName().toString());
    }

    // ~50 bytes of padding per row so a 120k-row file clears the 4 MB segment*2 chunking threshold with margin.
    private static final String PAD = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";

    /** Writes a CSV file; {@code value} runs from {@code base}. Returns the next global value. */
    private static long writeCsvFile(Path file, long base) throws IOException {
        StringBuilder sb = new StringBuilder("id,value,ts,pad\n");
        long v = base;
        for (int i = 0; i < ROWS_PER_FILE; i++, v++) {
            sb.append(v)
                .append(',')
                .append(v)
                .append(',')
                .append(Instant.ofEpochMilli(TS_BASE_MILLIS + v * 1000L))
                .append(',')
                .append(PAD)
                .append('\n');
        }
        Files.writeString(file, sb.toString(), StandardCharsets.UTF_8);
        return v;
    }

    /**
     * Writes an NDJSON file (optionally gzip-compressed); {@code value} runs from {@code base}. Returns the next
     * global value. When {@code gzip} the file exceeds the chunk size in DECOMPRESSED bytes, so the streaming
     * coordinator still cuts several chunks over the inflated stream.
     */
    private static long writeNdjsonFile(Path file, long base, boolean gzip) throws IOException {
        StringBuilder sb = new StringBuilder();
        long v = base;
        for (int i = 0; i < ROWS_PER_FILE; i++, v++) {
            sb.append("{\"id\":")
                .append(v)
                .append(",\"value\":")
                .append(v)
                .append(",\"ts\":\"")
                .append(Instant.ofEpochMilli(TS_BASE_MILLIS + v * 1000L))
                .append("\",\"pad\":\"")
                .append(PAD)
                .append("\"}\n");
        }
        if (gzip) {
            writeGzipped(file, sb.toString());
        } else {
            Files.writeString(file, sb.toString(), StandardCharsets.UTF_8);
        }
        return v;
    }
}
