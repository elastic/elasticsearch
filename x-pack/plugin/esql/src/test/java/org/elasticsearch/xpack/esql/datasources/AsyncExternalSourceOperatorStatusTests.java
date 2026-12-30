/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.Writeable;
import org.elasticsearch.test.AbstractWireSerializingTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.TransportVersionUtils;
import org.elasticsearch.xpack.esql.datasource.csv.CsvReaderStatus;
import org.elasticsearch.xpack.esql.datasource.ndjson.NdJsonReaderStatus;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReaderStatus;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

public class AsyncExternalSourceOperatorStatusTests extends AbstractWireSerializingTestCase<AsyncExternalSourceOperator.Status> {

    @Override
    protected NamedWriteableRegistry getNamedWriteableRegistry() {
        // The typed format_reader payload is a NamedWriteable contributed by each format module; the
        // csv + ndjson modules are on the unit-test classpath, so register their entries here.
        return new NamedWriteableRegistry(List.of(NdJsonReaderStatus.ENTRY, CsvReaderStatus.ENTRY));
    }

    @Override
    protected Writeable.Reader<AsyncExternalSourceOperator.Status> instanceReader() {
        return AsyncExternalSourceOperator.Status::new;
    }

    @Override
    protected AsyncExternalSourceOperator.Status createTestInstance() {
        return new AsyncExternalSourceOperator.Status(
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeLong(),
            0,
            randomNonNegativeLong(),
            null,
            randomNonNegativeLong(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeInt(),
            randomNonNegativeLong(),
            ExternalReadCounters.fromCounters(randomNonNegativeLong(), randomNonNegativeLong()),
            randomFormatReader(),
            randomCapturedSourceMetadata(),
            randomBoolean(),
            randomNonNegativeLong(),
            randomNonNegativeLong()
        );
    }

    private static Map<String, List<Map<String, Object>>> randomCapturedSourceMetadata() {
        if (randomBoolean()) {
            return Map.of();
        }
        Map<String, List<Map<String, Object>>> out = new HashMap<>();
        int files = between(1, 2);
        for (int f = 0; f < files; f++) {
            List<Map<String, Object>> contributions = new ArrayList<>();
            int n = between(1, 2);
            for (int i = 0; i < n; i++) {
                Map<String, Object> stats = new HashMap<>();
                stats.put("_stats.row_count", randomNonNegativeLong());
                contributions.add(stats);
            }
            out.put("file-" + f + "-" + randomAlphaOfLength(4), contributions);
        }
        return out;
    }

    private static FormatReaderStatus randomFormatReader() {
        return switch (between(0, 2)) {
            case 0 -> null;
            case 1 -> new NdJsonReaderStatus(randomNonNegativeLong(), randomNonNegativeLong());
            case 2 -> new CsvReaderStatus(randomFrom("csv", "tsv"), randomNonNegativeLong(), randomNonNegativeLong(), randomBoolean());
            default -> throw new UnsupportedOperationException();
        };
    }

    @Override
    protected AsyncExternalSourceOperator.Status mutateInstance(AsyncExternalSourceOperator.Status instance) throws IOException {
        int pagesWaiting = instance.pagesWaiting();
        int pagesEmitted = instance.pagesEmitted();
        long rowsEmitted = instance.rowsEmitted();
        long bytesBuffered = instance.bytesBuffered();
        long processNanos = instance.processNanos();
        int splitsProcessed = instance.splitsProcessed();
        int splitsTotal = instance.splitsTotal();
        int currentSplit = instance.currentSplit();
        long bytesRead = instance.bytesRead();
        FormatReaderStatus formatReader = instance.formatReader();
        Map<String, List<Map<String, Object>>> capturedSourceMetadata = instance.capturedSourceMetadata();
        boolean partial = instance.partial();
        long requestCount = instance.requestCount();
        long retryCount = instance.retryCount();
        switch (between(0, 13)) {
            case 0 -> pagesWaiting = randomValueOtherThan(pagesWaiting, ESTestCase::randomNonNegativeInt);
            case 1 -> pagesEmitted = randomValueOtherThan(pagesEmitted, ESTestCase::randomNonNegativeInt);
            case 2 -> rowsEmitted = randomValueOtherThan(rowsEmitted, ESTestCase::randomNonNegativeLong);
            case 3 -> bytesBuffered = randomValueOtherThan(bytesBuffered, ESTestCase::randomNonNegativeLong);
            case 4 -> processNanos = randomValueOtherThan(processNanos, ESTestCase::randomNonNegativeLong);
            case 5 -> splitsProcessed = randomValueOtherThan(splitsProcessed, ESTestCase::randomNonNegativeInt);
            case 6 -> splitsTotal = randomValueOtherThan(splitsTotal, ESTestCase::randomNonNegativeInt);
            case 7 -> currentSplit = randomValueOtherThan(currentSplit, ESTestCase::randomNonNegativeInt);
            case 8 -> bytesRead = randomValueOtherThan(bytesRead, ESTestCase::randomNonNegativeLong);
            case 9 -> formatReader = randomValueOtherThan(formatReader, AsyncExternalSourceOperatorStatusTests::randomFormatReader);
            case 10 -> capturedSourceMetadata = randomValueOtherThan(
                capturedSourceMetadata,
                AsyncExternalSourceOperatorStatusTests::randomCapturedSourceMetadata
            );
            case 11 -> partial = partial == false;
            case 12 -> requestCount = randomValueOtherThan(requestCount, ESTestCase::randomNonNegativeLong);
            case 13 -> retryCount = randomValueOtherThan(retryCount, ESTestCase::randomNonNegativeLong);
            default -> throw new UnsupportedOperationException();
        }
        return new AsyncExternalSourceOperator.Status(
            pagesWaiting,
            pagesEmitted,
            rowsEmitted,
            0,
            bytesBuffered,
            null,
            processNanos,
            splitsProcessed,
            splitsTotal,
            currentSplit,
            bytesRead,
            ExternalReadCounters.NOOP,
            formatReader,
            capturedSourceMetadata,
            partial,
            requestCount,
            retryCount
        );
    }

    public void testToXContent() {
        assertThat(
            Strings.toString(
                new AsyncExternalSourceOperator.Status(
                    5,
                    10,
                    111,
                    0,
                    2048,
                    null,
                    1_000_000L,
                    2,
                    4,
                    3,
                    8192L,
                    ExternalReadCounters.NOOP,
                    new NdJsonReaderStatus(7L, 0L),
                    Map.of(),
                    false
                )
            ),
            equalTo(
                "{\"pages_waiting\":5,\"pages_emitted\":10,\"rows_emitted\":111,\"bytes_decoded\":0,\"bytes_buffered\":2048,"
                    + "\"process_nanos\":1000000,\"splits_processed\":2,\"splits_total\":4,\"current_split\":3,"
                    + "\"bytes_read\":8192,\"request_count\":0,\"retry_count\":0,\"read_nanos\":0,\"read_cpu_nanos\":0,"
                    + "\"stripes_committed\":0,\"partial\":false,"
                    + "\"format_reader\":{\"format\":\"ndjson\",\"rows_emitted\":7,\"parse_errors\":0}}"
            )
        );
    }

    /**
     * The cold-harvest vs miss signal: {@code stripesCommitted()} counts only stripe-addressed
     * contributions (those carrying both {@code _stats.stripe_ordinal} and {@code _stats.stripe_size}),
     * across all files, including sibling fragments of the same stripe. A whole-file contribution (no
     * stripe ordinal) does not count.
     */
    public void testStripesCommittedCountsStripeAddressedContributions() {
        Map<String, List<Map<String, Object>>> captured = new HashMap<>();
        List<Map<String, Object>> fileA = new ArrayList<>();
        fileA.add(stripeContribution(0));
        fileA.add(stripeContribution(1));
        fileA.add(wholeFileContribution()); // not stripe-addressed, must not count
        List<Map<String, Object>> fileB = new ArrayList<>();
        fileB.add(stripeContribution(0));
        captured.put("a.csv", fileA);
        captured.put("b.csv", fileB);

        AsyncExternalSourceOperator.Status warm = statusWithCaptured(captured);
        assertThat(warm.stripesCommitted(), equalTo(3L));

        AsyncExternalSourceOperator.Status miss = statusWithCaptured(Map.of());
        assertThat("a scan that harvested nothing reports zero", miss.stripesCommitted(), equalTo(0L));
    }

    private static AsyncExternalSourceOperator.Status statusWithCaptured(Map<String, List<Map<String, Object>>> captured) {
        return new AsyncExternalSourceOperator.Status(
            0,
            0,
            0,
            0,
            0,
            null,
            0L,
            0,
            0,
            0,
            0L,
            ExternalReadCounters.NOOP,
            null,
            captured,
            false
        );
    }

    private static Map<String, Object> stripeContribution(long ordinal) {
        Map<String, Object> m = new HashMap<>();
        m.put(ExternalStats.STRIPE_SIZE_KEY, 1024L);
        m.put(ExternalStats.STRIPE_ORDINAL_KEY, ordinal);
        m.put(ExternalStats.PARTIAL_CHUNK_KEY, Boolean.TRUE);
        return m;
    }

    private static Map<String, Object> wholeFileContribution() {
        Map<String, Object> m = new HashMap<>();
        m.put("_stats.row_count", 100L);
        return m;
    }

    public void testToXContentWithFailure() {
        assertThat(
            Strings.toString(
                new AsyncExternalSourceOperator.Status(
                    5,
                    10,
                    111,
                    0,
                    2048,
                    new RuntimeException("boom"),
                    0L,
                    0,
                    0,
                    0,
                    0L,
                    ExternalReadCounters.NOOP,
                    null,
                    Map.of(),
                    true
                )
            ),
            equalTo(
                "{\"pages_waiting\":5,\"pages_emitted\":10,\"rows_emitted\":111,\"bytes_decoded\":0,\"bytes_buffered\":2048,"
                    + "\"process_nanos\":0,\"splits_processed\":0,\"splits_total\":0,\"current_split\":0,"
                    + "\"bytes_read\":0,\"request_count\":0,\"retry_count\":0,\"read_nanos\":0,\"read_cpu_nanos\":0,"
                    + "\"stripes_committed\":0,\"partial\":true,"
                    + "\"format_reader\":{},\"failure\":\"boom\"}"
            )
        );
    }

    public void testReadFromBwcVersionPriorToProfile() throws IOException {
        AsyncExternalSourceOperator.Status original = new AsyncExternalSourceOperator.Status(
            5,
            10,
            111,
            0,
            2048,
            null,
            1_000_000L,
            2,
            4,
            3,
            8192L,
            ExternalReadCounters.NOOP,
            new NdJsonReaderStatus(7L, 0L),
            Map.of(),
            true
        );
        TransportVersion preProfile = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_external_source_profile"));
        AsyncExternalSourceOperator.Status copy = copyInstance(original, preProfile);
        // Pre-profile fields round-trip
        assertThat(copy.pagesWaiting(), equalTo(5));
        assertThat(copy.pagesEmitted(), equalTo(10));
        assertThat(copy.rowsEmitted(), equalTo(111L));
        assertThat(copy.bytesBuffered(), equalTo(2048L));
        // Profile fields default to zero / null on the receiving end
        assertThat(copy.processNanos(), equalTo(0L));
        assertThat(copy.splitsProcessed(), equalTo(0));
        assertThat(copy.splitsTotal(), equalTo(0));
        assertThat(copy.currentSplit(), equalTo(0));
        assertThat(copy.bytesRead(), equalTo(0L));
        assertThat(copy.formatReader(), nullValue());
        // partial is gated by an even newer version, so it also defaults to false on the receiving end
        assertThat(copy.partial(), equalTo(false));
    }

    public void testReadFromBwcVersionPriorToPartial() throws IOException {
        AsyncExternalSourceOperator.Status original = new AsyncExternalSourceOperator.Status(
            5,
            10,
            111,
            0,
            2048,
            null,
            1_000_000L,
            2,
            4,
            3,
            8192L,
            ExternalReadCounters.NOOP,
            new NdJsonReaderStatus(7L, 0L),
            Map.of(),
            true
        );
        TransportVersion prePartial = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_external_partial_results"));
        AsyncExternalSourceOperator.Status copy = copyInstance(original, prePartial);
        // profile fields still round-trip at this version
        assertThat(copy.bytesRead(), equalTo(8192L));
        // partial was not yet on the wire, so it defaults to false
        assertThat(copy.partial(), equalTo(false));
    }

    public void testReadFromBwcVersionPriorToReadCpuNanos() throws IOException {
        AsyncExternalSourceOperator.Status original = new AsyncExternalSourceOperator.Status(
            5,
            10,
            111,
            0,
            2048,
            null,
            1_000_000L,
            2,
            4,
            3,
            8192L,
            ExternalReadCounters.fromCounters(42_000L, 777L),
            new NdJsonReaderStatus(7L, 0L),
            Map.of(),
            false
        );
        TransportVersion preReadCpuNanos = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_read_cpu_nanos"));
        AsyncExternalSourceOperator.Status copy = copyInstance(original, preReadCpuNanos);
        // readNanos still round-trips (ESQL_EXTERNAL_SOURCE_PROFILE predates ESQL_READ_CPU_NANOS)
        assertThat(copy.readNanos(), equalTo(42_000L));
        // readCpuNanos was not on the wire yet, defaults to 0
        assertThat(copy.readCpuNanos(), equalTo(0L));
    }

    public void testReadFromBwcVersionPriorToRequestCounts() throws IOException {
        AsyncExternalSourceOperator.Status original = new AsyncExternalSourceOperator.Status(
            5,
            10,
            111,
            0,
            2048,
            null,
            1_000_000L,
            2,
            4,
            3,
            8192L,
            ExternalReadCounters.NOOP,
            new NdJsonReaderStatus(7L, 0L),
            Map.of(),
            true,
            9L,
            4L
        );
        TransportVersion preCounts = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_external_planning_io"));
        AsyncExternalSourceOperator.Status copy = copyInstance(original, preCounts);
        assertThat(copy.bytesRead(), equalTo(8192L));
        assertThat(copy.partial(), equalTo(true));
        assertThat(copy.requestCount(), equalTo(0L));
        assertThat(copy.retryCount(), equalTo(0L));
    }

    public void testTypedFormatReaderRoundTrip() throws IOException {
        AsyncExternalSourceOperator.Status original = new AsyncExternalSourceOperator.Status(
            1,
            2,
            3L,
            0,
            4L,
            null,
            5L,
            6,
            7,
            8,
            9L,
            ExternalReadCounters.fromCounters(10L, 3L),
            new CsvReaderStatus("tsv", 42L, 3L, true),
            Map.of(),
            true
        );
        AsyncExternalSourceOperator.Status copy = copyInstance(original);
        assertThat(copy.formatReader(), equalTo(new CsvReaderStatus("tsv", 42L, 3L, true)));
        assertThat(copy.partial(), equalTo(true));
    }

    public void testReadFromBwcVersionPriorToDiskCacheStats() throws IOException {
        Map<String, Object> cache = Map.of("data", Map.of("hits", 3L, "bytes_from_cache", 4096L));
        AsyncExternalSourceOperator.Status original = new AsyncExternalSourceOperator.Status(
            1,
            2,
            3L,
            0L,
            4L,
            null,
            5L,
            6,
            7,
            8,
            9L,
            ExternalReadCounters.NOOP,
            new NdJsonReaderStatus(7L, 0L),
            Map.of(),
            true,
            11L,
            2L,
            cache
        );
        TransportVersion preCache = TransportVersionUtils.getPreviousVersion(TransportVersion.fromName("esql_external_disk_cache_profile"));
        AsyncExternalSourceOperator.Status copy = copyInstance(original, preCache);
        assertThat(copy.requestCount(), equalTo(11L));
        assertThat(copy.retryCount(), equalTo(2L));
        assertThat(copy.cache(), equalTo(Map.of()));
    }

    public void testDiskCacheStatsMapRoundTripPreservesFutureKeysAndXContent() throws IOException {
        Map<String, Object> cache = Map.of(
            "data",
            Map.of("hits", 2L, "bytes_from_cache", 2048L, "misses", 1L, "bytes_from_source", 1024L, "future_key", 99L)
        );
        AsyncExternalSourceOperator.Status original = new AsyncExternalSourceOperator.Status(
            1,
            2,
            3L,
            0L,
            4L,
            null,
            5L,
            6,
            7,
            8,
            9L,
            ExternalReadCounters.NOOP,
            new NdJsonReaderStatus(7L, 0L),
            Map.of(),
            false,
            1L,
            0L,
            cache
        );
        TransportVersion current = TransportVersion.fromName("esql_external_disk_cache_profile");
        AsyncExternalSourceOperator.Status copy = copyInstance(original, current);
        assertThat(copy.cache(), equalTo(cache));
        String json = Strings.toString(copy);
        assertTrue(json.contains("\"cache\":{"));
        assertTrue(json.contains("\"future_key\":99"));

        AsyncExternalSourceOperator.Status empty = new AsyncExternalSourceOperator.Status(
            1,
            2,
            3L,
            0L,
            4L,
            null,
            5L,
            6,
            7,
            8,
            9L,
            ExternalReadCounters.NOOP,
            new NdJsonReaderStatus(7L, 0L),
            Map.of(),
            false,
            1L,
            0L,
            Map.of()
        );
        assertFalse(Strings.toString(empty).contains("\"cache\""));
    }
}
