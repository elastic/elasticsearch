/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.junit.Before;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.is;

public class ExternalSourceMetricsTests extends ESTestCase {

    private RecordingMeterRegistry registry;
    private ExternalSourceMetrics metrics;

    @Before
    public void initMetrics() {
        registry = new RecordingMeterRegistry();
        metrics = new ExternalSourceMetrics(registry);
    }

    public void testRecordRequestEmitsCountBytesAndDuration() {
        metrics.recordRequest(12L, 2048L, "s3");

        Measurement requests = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL);
        assertThat(requests.getLong(), equalTo(1L));
        assertThat(requests.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));

        Measurement bytes = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL);
        assertThat(bytes.getLong(), equalTo(2048L));
        assertThat(bytes.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));

        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_REQUESTS_DURATION);
        assertThat(duration.getLong(), equalTo(12L));
        assertThat(duration.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
    }

    public void testRecordRequestWithZeroBytesSkipsByteCounterButStillCountsAndTimes() {
        metrics.recordRequest(5L, 0L, "gcs");

        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL).getLong(), equalTo(1L));
        // The bytes counter is not touched for a zero-byte read, so no measurement is recorded.
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL), hasSize(0));
        assertThat(single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_REQUESTS_DURATION).getLong(), equalTo(5L));
    }

    public void testRecordRetry() {
        metrics.recordRetry("azure");

        Measurement retry = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_RETRIES_TOTAL);
        assertThat(retry.getLong(), equalTo(1L));
        assertThat(retry.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("azure"));
    }

    public void testCountersBridgeToRegistryOnceAttached() {
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.attach(metrics, "http");

        long durationNanos = TimeUnit.MILLISECONDS.toNanos(7);
        counters.addRequest(durationNanos, 4096L);
        counters.addRetry();

        // Profile snapshot keeps working unchanged.
        assertThat(counters.snapshot().requestCount(), equalTo(1L));
        assertThat(counters.snapshot().bytesRead(), equalTo(4096L));
        assertThat(counters.snapshot().retryCount(), equalTo(1L));

        // ...and the same events reach the registry, with nanos converted to ms and the scheme attribute set.
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL).getLong(), equalTo(1L));
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL).getLong(), equalTo(4096L));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_REQUESTS_DURATION);
        assertThat(duration.getLong(), equalTo(7L));
        assertThat(duration.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("http"));
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_RETRIES_TOTAL).getLong(), equalTo(1L));
    }

    public void testReAttachUpdatesScheme() {
        // The same object can be reused across splits and re-attached; the latest scheme must win.
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.attach(metrics, "s3");
        counters.addRequest(1L, 1L);
        counters.attach(metrics, "gcs");
        counters.addRequest(1L, 1L);

        List<Measurement> requests = measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL);
        assertThat(requests, hasSize(2));
        assertThat(requests.get(0).attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(requests.get(1).attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("gcs"));
    }

    public void testAddRequestZeroPlusAddBytesPlusPublishStreamBytesIsOneRequest() {
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.attach(metrics, "s3");
        counters.addRequest(TimeUnit.MILLISECONDS.toNanos(9), 0L);
        counters.addBytes(100L);
        counters.publishStreamBytes(200L);

        assertThat(counters.snapshot().requestCount(), equalTo(1L));
        assertThat(counters.snapshot().bytesRead(), equalTo(100L));

        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL).getLong(), equalTo(1L));
        Measurement bytes = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL);
        assertThat(bytes.getLong(), equalTo(200L));
        assertThat(bytes.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_REQUESTS_DURATION).getLong(), equalTo(9L));
    }

    public void testAddBytesDoesNotPublishTelemetry() {
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.attach(metrics, "http");
        counters.addBytes(100L);

        assertThat(counters.snapshot().bytesRead(), equalTo(100L));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL), hasSize(0));
    }

    public void testPublishStreamBytesDoesNotMintRequests() {
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.attach(metrics, "gcs");
        counters.addBytes(100L);
        counters.publishStreamBytes(200L);

        assertThat(counters.snapshot().requestCount(), equalTo(0L));
        assertThat(counters.snapshot().bytesRead(), equalTo(100L));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL), hasSize(0));
        Measurement bytes = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL);
        assertThat(bytes.getLong(), equalTo(200L));
        assertThat(bytes.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("gcs"));
    }

    public void testPublishDrainedBytesDoesNotMintRequests() {
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.attach(metrics, "s3");
        counters.addBytes(100L);
        counters.publishDrainedBytes(50L);

        assertThat(counters.snapshot().requestCount(), equalTo(0L));
        assertThat(counters.snapshot().bytesRead(), equalTo(150L));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL), hasSize(0));
        Measurement bytes = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL);
        assertThat(bytes.getLong(), equalTo(50L));
        assertThat(bytes.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
    }

    public void testRecordBytesEmitsBytesOnly() {
        metrics.recordBytes(4096L, "azure");

        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL), hasSize(0));
        Measurement bytes = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL);
        assertThat(bytes.getLong(), equalTo(4096L));
        assertThat(bytes.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("azure"));
    }

    public void testRecordBytesSkipsNonPositive() {
        metrics.recordBytes(0L, "s3");
        metrics.recordBytes(-4L, "s3");
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL), hasSize(0));
    }

    public void testPublishStreamBytesDoesNotEmitWhenNotAttached() {
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.addBytes(2048L);
        counters.publishStreamBytes(2048L);

        assertThat(counters.snapshot().bytesRead(), equalTo(2048L));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_BYTES_READ_TOTAL), hasSize(0));
    }

    public void testCountersDoNotEmitWhenNotAttached() {
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.addRequest(1234L, 4096L);
        counters.addRetry();

        // Profile snapshot still records, but nothing is published to the registry (default NOOP sink).
        assertThat(counters.snapshot().requestCount(), equalTo(1L));
        assertThat(counters.snapshot().retryCount(), equalTo(1L));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_RETRIES_TOTAL), hasSize(0));
    }

    public void testNegativeDurationClampsToZero() {
        metrics.recordRequest(-3L, 1L, "file");
        assertThat(single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_REQUESTS_DURATION).getLong(), is(0L));
    }

    public void testRecordError() {
        metrics.recordError("s3", DataSourceUsageAccumulator.ERROR_TYPE_OTHER, null);
        Measurement m = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL);
        assertThat(m.getLong(), equalTo(1L));
        assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
    }

    public void testRecordThrottled() {
        metrics.recordThrottled("gcs");
        Measurement m = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL);
        assertThat(m.getLong(), equalTo(1L));
        assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("gcs"));
    }

    public void testRecordReadStall() {
        metrics.recordReadStall(1200L, "azure");
        Measurement m = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION);
        assertThat(m.getLong(), equalTo(1200L));
        assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("azure"));
    }

    public void testRecordReadStallClampsNegative() {
        metrics.recordReadStall(-5L, "s3");
        assertThat(single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION).getLong(), is(0L));
    }

    public void testRecordQuerySuccess() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            340L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.getLong(), equalTo(1L));
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo("success"));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION);
        assertThat(duration.getLong(), equalTo(340L));
        // The duration histogram carries the same outcome dimension as the counter, so latency can be split by outcome.
        assertThat(duration.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo("success"));
        // Neither the cancelled nor the partial counter is touched for a plain success.
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_PARTIAL_TOTAL), hasSize(0));
    }

    public void testRecordQueryCancelledAlsoBumpsCancelledCounter() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            ExternalSourceMetrics.OUTCOME_CANCELLED,
            10L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo("cancelled"));
        Measurement cancelled = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL);
        assertThat(cancelled.getLong(), equalTo(1L));
        assertThat(cancelled.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo(ExternalSourceMetrics.CLIENT_KIBANA));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_PARTIAL_TOTAL), hasSize(0));
    }

    public void testRecordQueryPartialAlsoBumpsPartialCounter() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_OTHER, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            55L,
            true,
            null,
            null
        );

        Measurement partial = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_PARTIAL_TOTAL);
        assertThat(partial.getLong(), equalTo(1L));
        assertThat(partial.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo(ExternalSourceMetrics.CLIENT_OTHER));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL), hasSize(0));
    }

    public void testClientFromOriginFoldsHeaderIntoClosedSet() {
        assertThat(ExternalSourceMetrics.clientFromOrigin(null), equalTo(ExternalSourceMetrics.CLIENT_NONE));
        assertThat(ExternalSourceMetrics.clientFromOrigin(""), equalTo(ExternalSourceMetrics.CLIENT_NONE));
        assertThat(ExternalSourceMetrics.clientFromOrigin("   "), equalTo(ExternalSourceMetrics.CLIENT_NONE));
        assertThat(ExternalSourceMetrics.clientFromOrigin("kibana"), equalTo(ExternalSourceMetrics.CLIENT_KIBANA));
        assertThat(ExternalSourceMetrics.clientFromOrigin("Kibana"), equalTo(ExternalSourceMetrics.CLIENT_KIBANA));
        assertThat(ExternalSourceMetrics.clientFromOrigin("kibana-fleet"), equalTo(ExternalSourceMetrics.CLIENT_KIBANA));
        assertThat(ExternalSourceMetrics.clientFromOrigin("KIBANA-Agent-Builder"), equalTo(ExternalSourceMetrics.CLIENT_KIBANA));
        // A prefix without the separator is a different product, not a Kibana feature.
        assertThat(ExternalSourceMetrics.clientFromOrigin("kibanaish"), equalTo(ExternalSourceMetrics.CLIENT_OTHER));
        assertThat(ExternalSourceMetrics.clientFromOrigin("elastic"), equalTo(ExternalSourceMetrics.CLIENT_OTHER));
        assertThat(ExternalSourceMetrics.clientFromOrigin("my-unbounded-client-id-1234"), equalTo(ExternalSourceMetrics.CLIENT_OTHER));
    }

    public void testRecordQueryTagsClientOnTotalAndDuration() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            340L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo("kibana"));
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo("success"));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION);
        assertThat(duration.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo("kibana"));
    }

    public void testRecordQueryFailureCarriesClientAlongsideErrorTypeAndStatus() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_OTHER, null, null),
            ExternalSourceMetrics.OUTCOME_FAILURE,
            25L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_NOT_FOUND,
            "404"
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo("other"));
        assertThat(total.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_not_found"));
        assertThat(total.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("404"));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION);
        assertThat(duration.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo("other"));
    }

    /** An unknown client token is published as {@code other}, never as the raw value. */
    public void testRecordQueryClampsUnknownClientToOther() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels("curl/8.4.0", null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo("other"));
    }

    /** A request that carried no origin header is published under {@code none}, not dropped or defaulted silently. */
    public void testRecordQueryWithNoneClientIsPublishedAsNone() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo("none"));
    }

    public void testRecordQueryClientReachesPhoneHomeAccumulator() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        ExternalSourceMetrics dualSink = new ExternalSourceMetrics(new RecordingMeterRegistry(), acc);

        dualSink.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            null,
            null
        );
        dualSink.recordQuery(
            new ExternalSourceMetrics.QueryLabels("curl/8.4.0", null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            null,
            null
        );

        assertThat(acc.queriesByClient(DataSourceUsageAccumulator.CLIENT_NAMES.indexOf("kibana")), equalTo(1L));
        assertThat(acc.queriesByClient(DataSourceUsageAccumulator.CLIENT_NAMES.indexOf("other")), equalTo(1L));
        assertThat(acc.queriesByClient(DataSourceUsageAccumulator.CLIENT_NAMES.indexOf("none")), equalTo(0L));
    }

    public void testRecordQueryTagsStorageTypeAndFormatOnTotalAndDuration() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, "s3", "parquet"),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            340L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_BY_SOURCE_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(total.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("parquet"));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_BY_SOURCE_DURATION);
        assertThat(duration.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(duration.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("parquet"));

        // The client and failure instruments stay free of the storage dimensions, which keeps their cardinality bounded.
        Measurement clientTotal = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(clientTotal.attributes().containsKey(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo(false));
        assertThat(clientTotal.attributes().containsKey(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo(false));
        Measurement clientDuration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION);
        assertThat(clientDuration.attributes().containsKey(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo(false));
        assertThat(clientDuration.attributes().containsKey(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo(false));
    }

    /** The cancelled and partial counters carry the client only; type and format are on the query instruments. */
    public void testCancelledAndPartialCountersCarryOnlyTheClient() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_KIBANA, "s3", "parquet"),
            ExternalSourceMetrics.OUTCOME_CANCELLED,
            10L,
            true,
            null,
            null
        );

        for (String name : List.of(ExternalSourceMetrics.QUERIES_CANCELLED_TOTAL, ExternalSourceMetrics.QUERIES_PARTIAL_TOTAL)) {
            Measurement m = single(InstrumentType.LONG_COUNTER, name);
            assertThat(m.attributes().get(ExternalSourceMetrics.CLIENT_ATTRIBUTE), equalTo("kibana"));
            assertThat(m.attributes().containsKey(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo(false));
            assertThat(m.attributes().containsKey(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo(false));
        }
    }

    /** A query with no external-source labels publishes no type or format, rather than a placeholder. */
    public void testRecordQueryOmitsAbsentStorageLabels() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_BY_SOURCE_TOTAL);
        assertThat(total.attributes().containsKey(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo(false));
        assertThat(total.attributes().containsKey(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo(false));
    }

    public void testRecordQueryClampsUnknownStorageAndFormatLabels() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, "ftp", "avro"),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_BY_SOURCE_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("unknown"));
        assertThat(total.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("other"));
    }

    public void testRecordQueryKeepsMixedLabels() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(
                ExternalSourceMetrics.CLIENT_NONE,
                ExternalSourceMetrics.MIXED,
                ExternalSourceMetrics.MIXED
            ),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_BY_SOURCE_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("mixed"));
        assertThat(total.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("mixed"));
    }

    public void testStorageTypeOfFoldsTheLocationScheme() {
        assertThat(ExternalSourceMetrics.storageTypeOf("s3://bucket/key.parquet"), equalTo("s3"));
        assertThat(ExternalSourceMetrics.storageTypeOf("gs://bucket/key.csv"), equalTo("gcs"));
        assertThat(ExternalSourceMetrics.storageTypeOf("file:///tmp/data.csv"), equalTo("local"));
        // A location with no scheme has no storage type that can be named.
        assertThat(ExternalSourceMetrics.storageTypeOf("data/x.csv"), equalTo("unknown"));
        assertThat(ExternalSourceMetrics.storageTypeOf(null), equalTo("unknown"));
    }

    public void testRecordErrorTagsErrorTypeAndStatus() {
        metrics.recordError("s3", DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_THROTTLED, "429");

        Measurement error = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL);
        assertThat(error.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(error.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_throttled"));
        assertThat(error.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("429"));
    }

    public void testRecordErrorWithoutStatusOmitsIt() {
        metrics.recordError("gcs", null, null);

        Measurement error = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL);
        assertThat(error.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("other"));
        assertThat(error.attributes().containsKey(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo(false));
    }

    public void testRecordTimeToFirstRow() {
        metrics.recordTimeToFirstRow(42L, "s3", "parquet");
        Measurement m = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_TIME_TO_FIRST_ROW);
        assertThat(m.getLong(), equalTo(42L));
        assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(m.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("parquet"));
    }

    public void testRecordDiscovery() {
        // Raw "s3a" folds to the canonical "s3" series inside the record method.
        metrics.recordDiscovery(75L, 12L, 4096L, "s3a", FormatReader.SchemaResolution.FIRST_FILE_WINS, false);
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_DURATION);
        assertThat(duration.getLong(), equalTo(75L));
        assertThat(duration.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(duration.attributes().get(ExternalSourceMetrics.SCHEMA_RESOLUTION_ATTRIBUTE), equalTo("first_file_wins"));
        Measurement files = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_FILES_SCANNED);
        assertThat(files.getLong(), equalTo(12L));
        assertThat(files.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(files.attributes().get(ExternalSourceMetrics.SCHEMA_RESOLUTION_ATTRIBUTE), equalTo("first_file_wins"));
        Measurement bytes = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_BYTES_LISTED);
        assertThat(bytes.getLong(), equalTo(4096L));
        assertThat(bytes.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(bytes.attributes().get(ExternalSourceMetrics.SCHEMA_RESOLUTION_ATTRIBUTE), equalTo("first_file_wins"));
        assertThat(duration.attributes().get(ExternalSourceMetrics.TRUNCATED_ATTRIBUTE), equalTo(false));
    }

    /**
     * A pass that stopped at a key bound reports a page's duration and a floor for the counts, so it must land on
     * its own series. Recorded into the same one, it reads as the dataset having become smaller and faster.
     */
    public void testRecordDiscoveryTagsATruncatedPassSeparately() {
        metrics.recordDiscovery(4L, 1000L, 64L, "s3", FormatReader.SchemaResolution.FIRST_FILE_WINS, true);
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_DURATION);
        assertThat(duration.getLong(), equalTo(4L));
        assertThat(duration.attributes().get(ExternalSourceMetrics.TRUNCATED_ATTRIBUTE), equalTo(true));
        Measurement files = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_FILES_SCANNED);
        assertThat(files.attributes().get(ExternalSourceMetrics.TRUNCATED_ATTRIBUTE), equalTo(true));
        assertThat(files.attributes().get(ExternalSourceMetrics.SCHEMA_RESOLUTION_ATTRIBUTE), equalTo("first_file_wins"));
    }

    /** Both gather instruments ride the discovery attributes, so they join the pass's files_scanned sample. */
    public void testRecordGatherInstrumentsCarryDiscoveryAttributes() {
        metrics.recordDiscovery(1L, 24L, 64L, "s3a", FormatReader.SchemaResolution.FIRST_FILE_WINS, false);
        metrics.recordMetadataFilesResolved(3L, "s3a", FormatReader.SchemaResolution.FIRST_FILE_WINS, false);
        metrics.recordSchemaFanOutRefused("s3a", FormatReader.SchemaResolution.FIRST_FILE_WINS, false);
        Measurement files = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_FILES_SCANNED);
        Measurement resolved = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_METADATA_FILES_RESOLVED);
        assertThat(resolved.getLong(), equalTo(3L));
        assertThat(resolved.attributes(), equalTo(files.attributes()));
        Measurement refused = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.DISCOVERY_SCHEMA_FAN_OUT_REFUSED_TOTAL);
        assertThat(refused.getLong(), equalTo(1L));
        assertThat(refused.attributes(), equalTo(files.attributes()));
    }

    public void testRecordDiscoveryFailure() {
        // Raw "s3a" folds to the canonical "s3" series.
        metrics.recordDiscoveryFailure("s3a", DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_AUTH, "400");
        Measurement failure = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.DISCOVERY_FAILURES_TOTAL);
        assertThat(failure.getLong(), equalTo(1L));
        assertThat(failure.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(failure.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_auth"));
        assertThat(failure.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
    }

    public void testRecordDiscoveryFailureWithUnknownSchemeFoldsToUnknownType() {
        metrics.recordDiscoveryFailure(null, DataSourceUsageAccumulator.ERROR_TYPE_OTHER, "500");
        Measurement failure = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.DISCOVERY_FAILURES_TOTAL);
        assertThat(failure.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("unknown"));
        assertThat(failure.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("other"));
        assertThat(failure.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("500"));
    }

    /**
     * The failure category is clamped to the closed set before anything is emitted, so a token the classifier should never
     * produce cannot become an APM attribute, and the two sinks never disagree about it.
     */
    public void testUnknownErrorTypeIsClampedToOtherInBothSinks() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        RecordingMeterRegistry dualRegistry = new RecordingMeterRegistry();
        ExternalSourceMetrics dualSink = new ExternalSourceMetrics(dualRegistry, acc);

        dualSink.recordDiscoveryFailure("s3", "SomeException", "400");
        dualSink.recordDiscoveryFailure("s3", null, "400");
        dualSink.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_FAILURE,
            5L,
            false,
            "AnotherException",
            "400"
        );

        int other = DataSourceUsageAccumulator.ERROR_TYPE_NAMES.indexOf(DataSourceUsageAccumulator.ERROR_TYPE_OTHER);
        assertThat(acc.discoveryFailures(other), equalTo(2L));
        assertThat(acc.discoveryFailures(), equalTo(2L));
        assertThat(acc.queryFailures(other), equalTo(1L));
        for (Measurement m : dualRegistry.getRecorder()
            .getMeasurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.DISCOVERY_FAILURES_TOTAL)) {
            assertThat(m.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("other"));
        }
        for (Measurement m : dualRegistry.getRecorder().getMeasurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL)) {
            assertThat(m.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("other"));
        }
    }

    /** The cause is added to the failure series only, on both instruments, so the success series do not grow. */
    public void testRecordQueryFailureCarriesErrorTypeAndStatus() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_FAILURE,
            25L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_NOT_FOUND,
            "400"
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo("failure"));
        assertThat(total.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_not_found"));
        assertThat(total.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION);
        assertThat(duration.getLong(), equalTo(25L));
        assertThat(duration.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo("failure"));
        assertThat(duration.attributes().get(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo("storage_not_found"));
        assertThat(duration.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("400"));
    }

    public void testRecordQueryFailureWithoutDetailHasNoFailureAttributes() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_FAILURE,
            25L,
            false,
            null,
            null
        );

        Measurement total = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL);
        assertThat(total.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE), equalTo("failure"));
        assertThat(total.attributes().containsKey(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo(false));
        assertThat(total.attributes().containsKey(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo(false));
    }

    public void testRecordQuerySuccessAndCancelledIgnoreFailureDetail() {
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            "other",
            "500"
        );
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_CANCELLED,
            1L,
            false,
            "other",
            "500"
        );

        for (Measurement total : measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL)) {
            assertThat(total.attributes().containsKey(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo(false));
            assertThat(total.attributes().containsKey(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo(false));
        }
        for (Measurement duration : measurements(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.QUERY_DURATION)) {
            assertThat(duration.attributes().containsKey(ExternalSourceMetrics.ERROR_TYPE_ATTRIBUTE), equalTo(false));
            assertThat(duration.attributes().containsKey(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo(false));
        }
    }

    public void testRecordParse() {
        metrics.recordParse(1000L, 88L, 62L, "gcs", "csv");
        Measurement rows = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.PARSE_ROWS_TOTAL);
        assertThat(rows.getLong(), equalTo(1000L));
        assertThat(rows.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("gcs"));
        assertThat(rows.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("csv"));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.PARSE_DURATION);
        assertThat(duration.getLong(), equalTo(88L));
        assertThat(duration.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("gcs"));
        assertThat(duration.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("csv"));
        Measurement cpuDuration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.PARSE_CPU_DURATION);
        assertThat(cpuDuration.getLong(), equalTo(62L));
        assertThat(cpuDuration.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("gcs"));
        assertThat(cpuDuration.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("csv"));
    }

    public void testRecordParseWithZeroRowsSkipsRowCounterButStillTimes() {
        metrics.recordParse(0L, 9L, 5L, "file", "csv");
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.PARSE_ROWS_TOTAL), hasSize(0));
        Measurement duration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.PARSE_DURATION);
        assertThat(duration.getLong(), equalTo(9L));
        assertThat(duration.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("local"));
        assertThat(duration.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("csv"));
        Measurement cpuDuration = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.PARSE_CPU_DURATION);
        assertThat(cpuDuration.getLong(), equalTo(5L));
        assertThat(cpuDuration.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("local"));
        assertThat(cpuDuration.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("csv"));
    }

    public void testRecordSplitsScanned() {
        metrics.recordSplitsScanned(7L, "azure", "orc");
        Measurement m = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.PARSE_SPLITS_SCANNED);
        assertThat(m.getLong(), equalTo(7L));
        assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("azure"));
        assertThat(m.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("orc"));
    }

    public void testRecordPoolRejected() {
        metrics.recordPoolRejected();
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.READER_POOL_REJECTED_TOTAL).getLong(), equalTo(1L));
    }

    public void testRecordBreakerTripped() {
        metrics.recordBreakerTripped();
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.BREAKER_TRIPPED_TOTAL).getLong(), equalTo(1L));
    }

    public void testStorageCountersBridgeErrorThrottledAndStall() {
        // The storage recorder (StorageObjectMetricsCounters) publishes the terminal give-up / throttle / stall
        // events to the registry once a sink is attached, mirroring the request/retry bridge.
        StorageObjectMetricsCounters counters = new StorageObjectMetricsCounters();
        counters.attach(metrics, "s3");
        counters.addError("storage_unavailable", "503");
        counters.addThrottled();
        counters.addReadStall(900L);

        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL).getLong(), equalTo(1L));
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL).getLong(), equalTo(1L));
        Measurement stall = single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION);
        assertThat(stall.getLong(), equalTo(900L));
        assertThat(stall.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
    }

    public void testStorageCountersSkipZeroStallAndEmitNothingWhenUnattached() {
        StorageObjectMetricsCounters attached = new StorageObjectMetricsCounters();
        attached.attach(metrics, "gcs");
        // A read that never backed off records no stall (avoids flooding the histogram with zeros).
        attached.addReadStall(0L);
        assertThat(measurements(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION), hasSize(0));

        // With no sink attached nothing reaches the registry.
        StorageObjectMetricsCounters unattached = new StorageObjectMetricsCounters();
        unattached.addError("storage_unavailable", "503");
        unattached.addThrottled();
        unattached.addReadStall(50L);
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_ERRORS_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_THROTTLED_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.STORAGE_READ_STALL_DURATION), hasSize(0));
    }

    public void testRecordConfigChangeOpenCloseHaveNoReason() {
        for (String op : new String[] { "opened", "closed" }) {
            metrics.recordConfigChange("dataset", op, "s3", null);
        }
        var measurements = measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.CONFIG_CHANGES_TOTAL);
        assertThat(measurements, hasSize(2));
        assertThat(measurements.get(0).attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE), equalTo("opened"));
        assertThat(measurements.get(1).attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE), equalTo("closed"));
        for (Measurement m : measurements) {
            assertThat(m.attributes().get(ExternalSourceMetrics.KIND_ATTRIBUTE), equalTo("dataset"));
            assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
            assertThat(m.attributes().containsKey(ExternalSourceMetrics.REASON_ATTRIBUTE), equalTo(false));
        }
    }

    public void testRecordConfigChangeCreatedHasNoReason() {
        metrics.recordConfigChange("datasource", "created", "s3", null);
        Measurement m = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.CONFIG_CHANGES_TOTAL);
        assertThat(m.getLong(), equalTo(1L));
        assertThat(m.attributes().get(ExternalSourceMetrics.KIND_ATTRIBUTE), equalTo("datasource"));
        assertThat(m.attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE), equalTo("created"));
        assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("s3"));
        assertThat(m.attributes().containsKey(ExternalSourceMetrics.REASON_ATTRIBUTE), equalTo(false));
    }

    public void testRecordConfigChangeRejectedCarriesReason() {
        metrics.recordConfigChange("dataset", "rejected", "unknown", "validation");
        Measurement m = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.CONFIG_CHANGES_TOTAL);
        assertThat(m.attributes().get(ExternalSourceMetrics.KIND_ATTRIBUTE), equalTo("dataset"));
        assertThat(m.attributes().get(ExternalSourceMetrics.OP_ATTRIBUTE), equalTo("rejected"));
        assertThat(m.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("unknown"));
        assertThat(m.attributes().get(ExternalSourceMetrics.REASON_ATTRIBUTE), equalTo("validation"));
    }

    public void testRecordConfigChangeRejectedCarriesStatus() {
        metrics.recordConfigChange("datasource", "rejected", "s3", "not_found", "404");
        Measurement m = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.CONFIG_CHANGES_TOTAL);
        assertThat(m.attributes().get(ExternalSourceMetrics.REASON_ATTRIBUTE), equalTo("not_found"));
        assertThat(m.attributes().get(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo("404"));
    }

    public void testRecordConfigChangeNotRejectedHasNoStatus() {
        metrics.recordConfigChange("datasource", "created", "s3", null, "200");
        Measurement m = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.CONFIG_CHANGES_TOTAL);
        assertThat(m.attributes().containsKey(ExternalSourceMetrics.STATUS_ATTRIBUTE), equalTo(false));
    }

    public void testCanonicalSchemeFoldsProviderAliases() {
        // The raw StoragePath scheme is what storage providers register; fold the aliases so one provider
        // is one metric series (s3a/s3n->s3, gs->gcs, wasb/wasbs->azure, https->http, file->local).
        assertThat(ExternalSourceMetrics.canonicalScheme("s3"), equalTo("s3"));
        assertThat(ExternalSourceMetrics.canonicalScheme("s3a"), equalTo("s3"));
        assertThat(ExternalSourceMetrics.canonicalScheme("s3n"), equalTo("s3"));
        assertThat(ExternalSourceMetrics.canonicalScheme("gs"), equalTo("gcs"));
        assertThat(ExternalSourceMetrics.canonicalScheme("wasb"), equalTo("azure"));
        assertThat(ExternalSourceMetrics.canonicalScheme("wasbs"), equalTo("azure"));
        assertThat(ExternalSourceMetrics.canonicalScheme("http"), equalTo("http"));
        assertThat(ExternalSourceMetrics.canonicalScheme("https"), equalTo("http"));
        assertThat(ExternalSourceMetrics.canonicalScheme("file"), equalTo("local"));
        assertThat(ExternalSourceMetrics.canonicalScheme("S3A"), equalTo("s3"));
        // Unknown schemes clamp to the closed unknown token; null is the same sentinel.
        assertThat(ExternalSourceMetrics.canonicalScheme("ftp"), equalTo("unknown"));
        assertThat(ExternalSourceMetrics.canonicalScheme(null), equalTo("unknown"));
    }

    public void testTypeAttributeFoldsFileToLocal() {
        // Both APM and phone-home fold file → local via DataSourceTelemetryVocabulary.Type.
        assertThat(ExternalSourceMetrics.canonicalScheme("file"), equalTo("local"));
        assertThat(ExternalSourceMetrics.canonicalScheme("FILE"), equalTo("local"));
        assertThat(ExternalSourceMetrics.canonicalScheme("s3a"), equalTo("s3"));

        metrics.recordRequest(1L, 1L, "file");
        Measurement request = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL);
        assertThat(request.attributes().get(ExternalSourceMetrics.TYPE_ATTRIBUTE), equalTo("local"));
        assertThat(request.attributes().containsKey("es_datasource_scheme"), equalTo(false));
    }

    public void testCanonicalFormatClampsUnknownAndBlank() {
        assertThat(ExternalSourceMetrics.canonicalFormat("csv"), equalTo("csv"));
        assertThat(ExternalSourceMetrics.canonicalFormat("CSV"), equalTo("csv"));
        assertThat(ExternalSourceMetrics.canonicalFormat("parquet"), equalTo("parquet"));
        assertThat(ExternalSourceMetrics.canonicalFormat("gz"), equalTo("other"));
        assertThat(ExternalSourceMetrics.canonicalFormat(null), equalTo("unresolved"));
        assertThat(ExternalSourceMetrics.canonicalFormat("  "), equalTo("unresolved"));
    }

    public void testStorageDiscoveryAndQueriesDoNotCarryFormat() {
        metrics.recordRequest(1L, 1L, "s3");
        metrics.recordDiscovery(1L, 1L, 1L, "s3", FormatReader.SchemaResolution.UNION_BY_NAME, false);
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            1L,
            false,
            null,
            null
        );
        assertThat(
            single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.STORAGE_REQUESTS_TOTAL).attributes()
                .containsKey(ExternalSourceMetrics.FORMAT_ATTRIBUTE),
            equalTo(false)
        );
        assertThat(
            single(InstrumentType.LONG_HISTOGRAM, ExternalSourceMetrics.DISCOVERY_DURATION).attributes()
                .containsKey(ExternalSourceMetrics.FORMAT_ATTRIBUTE),
            equalTo(false)
        );
        assertThat(
            single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERIES_TOTAL).attributes()
                .containsKey(ExternalSourceMetrics.FORMAT_ATTRIBUTE),
            equalTo(false)
        );
    }

    public void testRecordParseClampsUnknownFormatToOther() {
        metrics.recordParse(3L, 1L, 1L, "s3", "gz");
        Measurement rows = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.PARSE_ROWS_TOTAL);
        assertThat(rows.attributes().get(ExternalSourceMetrics.FORMAT_ATTRIBUTE), equalTo("other"));
    }

    public void testRecordQueryCpuEmitsFourComponentsWithAttributes() {
        metrics.recordQueryCpu(1_000_000L, 500_000L, 200_000L, 300_000L);

        List<Measurement> measurements = measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_CPU_TOTAL);
        assertThat(measurements, hasSize(4));
        // verify each component is present with the correct attribute and value
        long execution = 0, read = 0, planning = 0, splitDiscovery = 0;
        for (Measurement m : measurements) {
            String component = (String) m.attributes().get(ExternalSourceMetrics.CPU_COMPONENT_ATTRIBUTE);
            switch (component) {
                case ExternalSourceMetrics.CPU_COMPONENT_EXECUTION -> execution = m.getLong();
                case ExternalSourceMetrics.CPU_COMPONENT_READ -> read = m.getLong();
                case ExternalSourceMetrics.CPU_COMPONENT_PLANNING -> planning = m.getLong();
                case ExternalSourceMetrics.CPU_COMPONENT_SPLIT_DISCOVERY -> splitDiscovery = m.getLong();
                default -> fail("unexpected component: " + component);
            }
        }
        assertThat(execution, equalTo(1_000_000L));
        assertThat(read, equalTo(500_000L));
        assertThat(planning, equalTo(200_000L));
        assertThat(splitDiscovery, equalTo(300_000L));
    }

    public void testRecordQueryCpuClampsNegativesToZeroAndSkipsThem() {
        metrics.recordQueryCpu(-1L, 0L, 0L, 0L);

        // execution clamped from -1 to 0; read/planning/splitDiscovery are 0 → nothing emitted
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_CPU_TOTAL), hasSize(0));
    }

    public void testRecordQueryCpuSkipsZeroComponents() {
        metrics.recordQueryCpu(1_000L, 0L, 0L, 0L);

        // only the execution component is non-zero → exactly one measurement
        List<Measurement> measurements = measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_CPU_TOTAL);
        assertThat(measurements, hasSize(1));
        assertThat(
            measurements.get(0).attributes().get(ExternalSourceMetrics.CPU_COMPONENT_ATTRIBUTE),
            equalTo(ExternalSourceMetrics.CPU_COMPONENT_EXECUTION)
        );
        assertThat(measurements.get(0).getLong(), equalTo(1_000L));
    }

    public void testRecordQueryCpuForwardsToDualSink() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        ExternalSourceMetrics dualSink = new ExternalSourceMetrics(new RecordingMeterRegistry(), acc);

        dualSink.recordQueryCpu(1_000L, 2_000L, 3_000L, 4_000L);

        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_EXECUTION), equalTo(1_000L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_READ), equalTo(2_000L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_PLANNING), equalTo(3_000L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_SPLIT_DISCOVERY), equalTo(4_000L));
    }

    /** The CPU of a query that succeeded is what is billed: it has the counter that matches the billing signal. */
    public void testCpuOfASuccessfulQueryGoesToTheCounterThatIsBilled() {
        metrics.recordQueryCpu(10L, 20L, 30L, 40L);

        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_CPU_TOTAL), hasSize(4));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_UNSUCCESSFUL_CPU_TOTAL), hasSize(0));
    }

    /**
     * The CPU of a query that failed or was cancelled is not billed: it has a counter of its own, with its outcome, so that the
     * first keeps matching the billing signal.
     */
    public void testCpuOfAFailedOrCancelledQueryGoesToACounterOfItsOwn() {
        metrics.recordQueryCpu(ExternalSourceMetrics.OUTCOME_FAILURE, 1L, 2L, 3L, 4L);
        metrics.recordQueryCpu(ExternalSourceMetrics.OUTCOME_CANCELLED, 10L, 0L, 30L, 0L);

        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_CPU_TOTAL), hasSize(0));
        List<Measurement> unsuccessful = measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_UNSUCCESSFUL_CPU_TOTAL);
        // four components of the failed query, two of the cancelled one: a component that is zero is not recorded
        assertThat(unsuccessful, hasSize(6));
        assertThat(
            unsuccessfulCpu(unsuccessful, ExternalSourceMetrics.OUTCOME_FAILURE, ExternalSourceMetrics.CPU_COMPONENT_EXECUTION),
            equalTo(1L)
        );
        assertThat(
            unsuccessfulCpu(unsuccessful, ExternalSourceMetrics.OUTCOME_FAILURE, ExternalSourceMetrics.CPU_COMPONENT_READ),
            equalTo(2L)
        );
        assertThat(
            unsuccessfulCpu(unsuccessful, ExternalSourceMetrics.OUTCOME_FAILURE, ExternalSourceMetrics.CPU_COMPONENT_PLANNING),
            equalTo(3L)
        );
        assertThat(
            unsuccessfulCpu(unsuccessful, ExternalSourceMetrics.OUTCOME_FAILURE, ExternalSourceMetrics.CPU_COMPONENT_SPLIT_DISCOVERY),
            equalTo(4L)
        );
        assertThat(
            unsuccessfulCpu(unsuccessful, ExternalSourceMetrics.OUTCOME_CANCELLED, ExternalSourceMetrics.CPU_COMPONENT_EXECUTION),
            equalTo(10L)
        );
        assertThat(
            unsuccessfulCpu(unsuccessful, ExternalSourceMetrics.OUTCOME_CANCELLED, ExternalSourceMetrics.CPU_COMPONENT_PLANNING),
            equalTo(30L)
        );
    }

    /** Recording the CPU is best effort: an outcome that is not one never fails the query, and records nothing. */
    public void testCpuOfAnUnknownOutcomeIsNotRecorded() {
        metrics.recordQueryCpu("unknown", 1L, 2L, 3L, 4L);

        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_CPU_TOTAL), hasSize(0));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.QUERY_UNSUCCESSFUL_CPU_TOTAL), hasSize(0));
    }

    public void testRecordWarmingMetrics() {
        metrics.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_LISTING, 3L);
        metrics.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_FOOTER_BYTES, 4L);
        metrics.recordWarmingRun(1024L, 5L, 12L);
        metrics.recordWarmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET);

        List<Measurement> entries = measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.WARMING_ENTRIES_TOTAL);
        assertThat(entries, hasSize(2));
        assertThat(entries.get(0).attributes().get(ExternalSourceMetrics.WARMING_ENTRY_ATTRIBUTE), equalTo("listing"));
        assertThat(entries.get(0).getLong(), equalTo(3L));
        assertThat(entries.get(1).attributes().get(ExternalSourceMetrics.WARMING_ENTRY_ATTRIBUTE), equalTo("footer_bytes"));
        assertThat(entries.get(1).getLong(), equalTo(4L));

        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.WARMING_BYTES_READ_TOTAL).getLong(), equalTo(1024L));
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.WARMING_REQUESTS_TOTAL).getLong(), equalTo(5L));
        assertThat(single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.WARMING_DURATION_MS_TOTAL).getLong(), equalTo(12L));

        Measurement aborted = single(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.WARMING_ABORTED_TOTAL);
        assertThat(aborted.getLong(), equalTo(1L));
        assertThat(aborted.attributes().get(ExternalSourceMetrics.WARMING_REASON_ATTRIBUTE), equalTo("budget"));
    }

    public void testDiskCacheMetersRecordDataAndMetadataAndFoldUnknownBypassReason() {
        metrics.recordDiskCacheHit(true, 1024L);
        metrics.recordDiskCacheHit(false, 256L);
        metrics.recordDiskCacheMiss(true);
        metrics.recordDiskCacheMiss(false);
        metrics.recordDiskCacheBytesFromSource(true, 2048L);
        metrics.recordDiskCacheBytesFromSource(false, 0L); // zero bytes omitted
        metrics.recordDiskCacheBypass(ExternalSourceMetrics.CACHE_BYPASS_OVERSIZED, 4096L);
        metrics.recordDiskCacheBypass(ExternalSourceMetrics.CACHE_BYPASS_SYNC, 0L);
        metrics.recordDiskCacheBypass(ExternalSourceMetrics.CACHE_BYPASS_STREAM, 0L);
        metrics.recordDiskCacheBypass("unexpected_reason", 0L);
        metrics.recordDiskCacheNotAdmitted(true);
        metrics.recordDiskCacheWrite(true, 512L);
        metrics.recordDiskCacheWrite(false, 128L);
        metrics.recordDiskCacheDrop(true);
        metrics.recordDiskCacheEviction(false);

        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_HITS_TOTAL, "data"), equalTo(1L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_HITS_TOTAL, "metadata"), equalTo(1L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_CACHE_TOTAL, "data"), equalTo(1024L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_CACHE_TOTAL, "metadata"), equalTo(256L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL, "data"), equalTo(1L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_MISSES_TOTAL, "metadata"), equalTo(1L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL, "data"), equalTo(2048L));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.DISK_CACHE_BYTES_FROM_SOURCE_TOTAL), hasSize(1));
        assertThat(diskBypassValue(ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "oversized"), equalTo(1L));
        assertThat(diskBypassValue(ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "sync"), equalTo(1L));
        assertThat(diskBypassValue(ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "stream"), equalTo(1L));
        assertThat(diskBypassValue(ExternalSourceMetrics.DISK_CACHE_BYPASS_TOTAL, "other"), equalTo(1L));
        assertThat(diskBypassValue(ExternalSourceMetrics.DISK_CACHE_BYPASS_BYTES_TOTAL, "oversized"), equalTo(4096L));
        assertThat(measurements(InstrumentType.LONG_COUNTER, ExternalSourceMetrics.DISK_CACHE_BYPASS_BYTES_TOTAL), hasSize(1));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_NOT_ADMITTED_TOTAL, "data"), equalTo(1L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_WRITES_TOTAL, "data"), equalTo(1L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_WRITES_TOTAL, "metadata"), equalTo(1L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_BYTES_WRITTEN_TOTAL, "data"), equalTo(512L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_BYTES_WRITTEN_TOTAL, "metadata"), equalTo(128L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_DROPPED_TOTAL, "data"), equalTo(1L));
        assertThat(diskKindValue(ExternalSourceMetrics.DISK_CACHE_EVICTIONS_TOTAL, "metadata"), equalTo(1L));
    }

    private long diskKindValue(String name, String kind) {
        return measurements(InstrumentType.LONG_COUNTER, name).stream()
            .filter(m -> kind.equals(m.attributes().get(ExternalSourceMetrics.CACHE_KIND_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private long diskBypassValue(String name, String reason) {
        return measurements(InstrumentType.LONG_COUNTER, name).stream()
            .filter(m -> reason.equals(m.attributes().get(ExternalSourceMetrics.CACHE_BYPASS_REASON_ATTRIBUTE)))
            .mapToLong(Measurement::getLong)
            .sum();
    }

    private static long unsuccessfulCpu(List<Measurement> measurements, String outcome, String component) {
        List<Measurement> found = measurements.stream()
            .filter(m -> outcome.equals(m.attributes().get(ExternalSourceMetrics.OUTCOME_ATTRIBUTE)))
            .filter(m -> component.equals(m.attributes().get(ExternalSourceMetrics.CPU_COMPONENT_ATTRIBUTE)))
            .toList();
        assertThat("one measurement for outcome [" + outcome + "] and component [" + component + "]", found, hasSize(1));
        return found.get(0).getLong();
    }

    private List<Measurement> measurements(InstrumentType type, String name) {
        return registry.getRecorder().getMeasurements(type, name);
    }

    private Measurement single(InstrumentType type, String name) {
        List<Measurement> found = measurements(type, name);
        assertThat("expected exactly one measurement for [" + name + "]", found, hasSize(1));
        return found.get(0);
    }
}
