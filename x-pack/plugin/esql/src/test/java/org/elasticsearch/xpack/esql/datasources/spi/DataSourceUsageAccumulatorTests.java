/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.core.watcher.common.stats.Counters;
import org.elasticsearch.xpack.esql.datasources.DataSourceCounters;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceTelemetryVocabulary.Type;

import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

public class DataSourceUsageAccumulatorTests extends ESTestCase {

    /**
     * The CPU of the queries that succeeded is what is billed and keeps its own counters, so that they keep matching the billing
     * signal. The CPU of those that failed or were cancelled is counted apart, by outcome.
     */
    public void testQueryCpuIsCountedApartByOutcome() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQueryCpu(10L, 20L, 30L, 40L);
        acc.recordQueryCpu(DataSourceUsageAccumulator.OUTCOME_FAILURE, 1L, 2L, 3L, 4L);
        acc.recordQueryCpu(DataSourceUsageAccumulator.OUTCOME_FAILURE, 1L, 2L, 3L, 4L);
        acc.recordQueryCpu(DataSourceUsageAccumulator.OUTCOME_CANCELLED, 100L, -5L, 0L, 0L);

        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_EXECUTION), equalTo(10L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.OUTCOME_SUCCESS, DataSourceUsageAccumulator.CPU_READ), equalTo(20L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.OUTCOME_FAILURE, DataSourceUsageAccumulator.CPU_EXECUTION), equalTo(2L));
        assertThat(
            acc.queryCpuNanos(DataSourceUsageAccumulator.OUTCOME_FAILURE, DataSourceUsageAccumulator.CPU_SPLIT_DISCOVERY),
            equalTo(8L)
        );
        assertThat(
            acc.queryCpuNanos(DataSourceUsageAccumulator.OUTCOME_CANCELLED, DataSourceUsageAccumulator.CPU_EXECUTION),
            equalTo(100L)
        );
        // a negative value is clamped to zero
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.OUTCOME_CANCELLED, DataSourceUsageAccumulator.CPU_READ), equalTo(0L));

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        // the keys of the queries that succeeded do not include the ones that did not
        assertThat(counters.get("datasources.queries.cpu_nanos.execution"), equalTo(10L));
        assertThat(counters.get("datasources.queries.cpu_nanos.total"), equalTo(100L));
        assertThat(counters.get("datasources.queries.cpu_nanos.by_outcome.failure.execution"), equalTo(2L));
        assertThat(counters.get("datasources.queries.cpu_nanos.by_outcome.failure.split_discovery"), equalTo(8L));
        assertThat(counters.get("datasources.queries.cpu_nanos.by_outcome.failure.total"), equalTo(20L));
        assertThat(counters.get("datasources.queries.cpu_nanos.by_outcome.cancelled.execution"), equalTo(100L));
        assertThat(counters.get("datasources.queries.cpu_nanos.by_outcome.cancelled.total"), equalTo(100L));
    }

    public void testQueryCpuOutcomeIndexIsChecked() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.recordQueryCpu(DataSourceUsageAccumulator.OUTCOME_COUNT, 1L, 1L, 1L, 1L));
        expectThrows(IllegalArgumentException.class, () -> acc.queryCpuNanos(-1, DataSourceUsageAccumulator.CPU_READ));
    }

    public void testRecordRequestIncrementsByScheme() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordRequest(Type.S3, 50L, 1024L);
        acc.recordRequest(Type.S3, 10L, 0L);
        acc.recordRequest(Type.GCS, 20L, 2048L);

        assertThat(acc.storageRequests(Type.S3), equalTo(2L));
        assertThat(acc.storageBytesRead(Type.S3), equalTo(1024L));
        assertThat(acc.storageRequests(Type.GCS), equalTo(1L));
        assertThat(acc.storageBytesRead(Type.GCS), equalTo(2048L));
        assertThat(acc.storageRequests(Type.UNKNOWN), equalTo(0L));
    }

    public void testRecordBytesAddsBytesWithoutMintingRequest() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordRequest(Type.S3, 9L, 0L);
        acc.recordBytes(Type.S3, 2048L);
        acc.recordBytes(Type.S3, 0L);

        assertThat(acc.storageRequests(Type.S3), equalTo(1L));
        assertThat(acc.storageBytesRead(Type.S3), equalTo(2048L));
        assertThat(acc.storageRequests(Type.GCS), equalTo(0L));
        assertThat(acc.storageBytesRead(Type.GCS), equalTo(0L));
    }

    public void testRecordRequestZeroBytesDoesNotIncrementBytesRead() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordRequest(Type.LOCAL, 5L, 0L);
        assertThat(acc.storageBytesRead(Type.LOCAL), equalTo(0L));
        assertThat(acc.storageRequests(Type.LOCAL), equalTo(1L));
    }

    public void testRecordRequestPopulatesTimeBucket() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordRequest(Type.S3, 5L, 0L);  // < 10ms → bucket 0
        assertThat(acc.storageRequestDuration(0), equalTo(1L));
        for (int b = 1; b < DataSourceUsageAccumulator.BUCKET_COUNT; b++) {
            assertThat(acc.storageRequestDuration(b), equalTo(0L));
        }
    }

    public void testRecordRetryAndErrorAndThrottled() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordRetry();
        acc.recordRetry();
        acc.recordError(Type.S3, DataSourceUsageAccumulator.ERROR_TYPE_OTHER);
        acc.recordThrottled(Type.GCS);

        assertThat(acc.storageRetries(), equalTo(2L));
        assertThat(acc.storageErrors(Type.S3), equalTo(1L));
        assertThat(acc.storageThrottled(Type.GCS), equalTo(1L));
    }

    public void testRecordQueryByOutcome() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "success", 100L, false, null);
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "failure", 200L, false, null);
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "cancelled", 50L, false, null);

        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_SUCCESS), equalTo(1L));
        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE), equalTo(1L));
        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_CANCELLED), equalTo(1L));
        assertThat(acc.queriesCancelled(), equalTo(1L));
        assertThat(acc.queriesPartial(), equalTo(0L));
    }

    public void testRecordQueryPartial() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "success", 100L, true, null);
        assertThat(acc.queriesPartial(), equalTo(1L));
        assertThat(acc.queriesCancelled(), equalTo(0L));
    }

    public void testRecordDiscoveryPopulatesThreeFamilies() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordDiscovery(30L, 5L, 512L);
        // duration 30ms → bucket 2 (lt_100ms, index 1)
        assertThat(acc.discoveryDuration(1), equalTo(1L));
        // files 5 → lt_10 bucket (index 1)
        assertThat(acc.discoveryFilesScanned(1), equalTo(1L));
        // bytes 512 → lt_1k bucket (index 3)
        assertThat(acc.discoveryBytesListed(3), equalTo(1L));
    }

    public void testRecordDiscoveryFailure() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordDiscoveryFailure();
        acc.recordDiscoveryFailure();
        assertThat(acc.discoveryFailures(), equalTo(2L));
    }

    public void testRecordParse() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordParse(1000L, 50L, "csv");
        assertThat(acc.parseRows(), equalTo(1000L));
        assertThat(acc.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_CSV), equalTo(1000L));
        assertThat(acc.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_PARQUET), equalTo(0L));
        assertThat(acc.parseDuration(1), equalTo(1L)); // 50ms → lt_100ms bucket (index 1)
    }

    public void testRecordParseZeroRowsSkipsCounter() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordParse(0L, 10L, "csv");
        assertThat(acc.parseRows(), equalTo(0L));
        assertThat(acc.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_CSV), equalTo(0L));
    }

    public void testRecordParseByFormatAddsRowsNotScans() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordParse(6L, 10L, "csv");
        acc.recordParse(4L, 10L, "csv");
        acc.recordParse(3L, 10L, "parquet");
        assertThat(acc.parseRows(), equalTo(13L));
        assertThat(acc.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_CSV), equalTo(10L));
        assertThat(acc.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_PARQUET), equalTo(3L));
        long byFormat = 0;
        for (int i = 0; i < DataSourceUsageAccumulator.FORMAT_COUNT; i++) {
            byFormat += acc.parseRowsByFormat(i);
        }
        assertThat(byFormat, equalTo(acc.parseRows()));
    }

    public void testRecordSplitsScanned() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordSplitsScanned(50L);  // 50 → lt_100 bucket (index 2)
        assertThat(acc.parseSplitsScanned(2), equalTo(1L));
    }

    public void testRecordPoolRejectedAndBreakerTripped() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordPoolRejected();
        acc.recordBreakerTripped();
        acc.recordBreakerTripped();
        assertThat(acc.readerPoolRejected(), equalTo(1L));
        assertThat(acc.breakerTripped(), equalTo(2L));
    }

    public void testUnknownTypeRoutedToUnknownBucket() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordRequest(Type.UNKNOWN, 10L, 100L);
        assertThat(acc.storageRequests(Type.UNKNOWN), equalTo(1L));
    }

    public void testNullTypeThrows() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(NullPointerException.class, () -> acc.recordRequest(null, 10L, 100L));
    }

    public void testUnexpectedOutcomeThrows() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(
            IllegalArgumentException.class,
            () -> acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "weird_outcome", 10L, false, null)
        );
    }

    public void testUnexpectedFormatThrows() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.recordParse(10L, 5L, "gz"));
        assertThat(acc.parseRows(), equalTo(0L));
        long byFormat = 0;
        for (int i = 0; i < DataSourceUsageAccumulator.FORMAT_COUNT; i++) {
            byFormat += acc.parseRowsByFormat(i);
        }
        assertThat(byFormat, equalTo(0L));
        for (int b = 0; b < DataSourceUsageAccumulator.BUCKET_COUNT; b++) {
            assertThat(acc.parseDuration(b), equalTo(0L));
        }
    }

    public void testOutcomeIndexOutOfRangeThrowsOnAccessor() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.queries(DataSourceUsageAccumulator.OUTCOME_COUNT));
        expectThrows(IllegalArgumentException.class, () -> acc.queries(-1));
    }

    public void testFormatIndexOutOfRangeThrowsOnAccessor() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_COUNT));
        expectThrows(IllegalArgumentException.class, () -> acc.parseRowsByFormat(-1));
    }

    public void testUnrecognizedOutcomeIsSwallowedByRecordQuery() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(MeterRegistry.NOOP, acc);
        // An unrecognized outcome is a programming error — recordQuery() passes it straight to the
        // accumulator, which throws IllegalArgumentException; the try-catch swallows it.
        // No accumulator counter should change.
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            "unexpected_outcome",
            100L,
            false,
            null,
            null
        );
        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_SUCCESS), equalTo(0L));
        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE), equalTo(0L));
        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_CANCELLED), equalTo(0L));
    }

    public void testDataSourceCountersPopulatesAllKeyFamilies() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordRequest(Type.S3, 5L, 1024L);
        acc.recordRequest(Type.LOCAL, 5L, 0L);
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "success", 100L, false, null);
        acc.recordDiscovery(30L, 5L, 512L);
        acc.recordParse(500L, 50L, "csv");
        acc.recordSplitsScanned(3L);
        acc.recordDiscoveryFailure();
        acc.recordBreakerTripped();

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);

        // spot-check a few keys
        assertThat(counters.get("datasources.storage.requests.total.s3"), equalTo(1L));
        assertThat(counters.get("datasources.storage.requests.total.local"), equalTo(1L));
        assertThat(counters.get("datasources.storage.bytes_read.total.s3"), equalTo(1024L));
        assertThat(counters.get("datasources.queries.by_outcome.success"), equalTo(1L));
        assertThat(counters.get("datasources.discovery.failures.total"), equalTo(1L));
        assertThat(counters.get("datasources.breaker.tripped.total"), equalTo(1L));
        assertThat(counters.get("datasources.parse.rows.total"), equalTo(500L));
        for (String format : DataSourceUsageAccumulator.FORMAT_NAMES) {
            String key = "datasources.parse.rows.by_format." + format;
            assertThat(key, counters.get(key), equalTo("csv".equals(format) ? 500L : 0L));
        }

        // verify one populated bucket per histogram family (exact bucket derived from input values above)
        assertThat(counters.get("datasources.storage.requests.duration.lt_10ms"), equalTo(2L)); // two 5ms requests
        assertThat(counters.get("datasources.discovery.files_scanned.lt_10"), equalTo(1L));     // 5 files → index 1
        assertThat(counters.get("datasources.discovery.bytes_listed.lt_1k"), equalTo(1L));     // 512 bytes → index 3
        assertThat(counters.get("datasources.parse.splits_scanned.lt_10"), equalTo(1L));        // 3 splits → index 1
        assertThat(counters.get("datasources.config.datasources.changes.by_op.created"), equalTo(0L));
        assertThat(counters.get("datasources.config.datasets.changes.by_op.rejected"), equalTo(0L));
    }

    public void testRecordConfigChangeByKindAndOp() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordConfigChange("datasource", "created");
        acc.recordConfigChange("datasources", "updated");
        acc.recordConfigChange("dataset", "deleted");
        acc.recordConfigChange("datasets", "rejected");
        acc.recordConfigChange("datasource", "opened");
        acc.recordConfigChange("datasets", "closed");
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_CREATED), equalTo(1L));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_UPDATED), equalTo(1L));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_DELETED), equalTo(1L));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_REJECTED), equalTo(1L));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_OPENED), equalTo(1L));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_CLOSED), equalTo(1L));

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.config.datasources.changes.by_op.created"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasources.changes.by_op.updated"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasets.changes.by_op.deleted"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasets.changes.by_op.rejected"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasources.changes.by_op.opened"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasets.changes.by_op.closed"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasources.changes.by_op.closed"), equalTo(0L));
    }

    public void testRecordQueryFailureByErrorType() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQuery(
            DataSourceUsageAccumulator.CLIENT_NONE,
            "local",
            "csv",
            "failure",
            10L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_AUTH
        );
        acc.recordQuery(
            DataSourceUsageAccumulator.CLIENT_NONE,
            "local",
            "csv",
            "failure",
            10L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_AUTH
        );
        acc.recordQuery(
            DataSourceUsageAccumulator.CLIENT_NONE,
            "local",
            "csv",
            "failure",
            10L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_FORMAT
        );
        // No detail: counted as "other" so the per-type counters always add up to the failure outcome.
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "failure", 10L, false, null);
        // Only failures are classified.
        acc.recordQuery(
            DataSourceUsageAccumulator.CLIENT_NONE,
            "local",
            "csv",
            "success",
            10L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_FORMAT
        );
        acc.recordQuery(
            DataSourceUsageAccumulator.CLIENT_NONE,
            "local",
            "csv",
            "cancelled",
            10L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_FORMAT
        );

        assertThat(acc.queryFailures(errorTypeIndex(DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_AUTH)), equalTo(2L));
        assertThat(acc.queryFailures(errorTypeIndex(DataSourceUsageAccumulator.ERROR_TYPE_FORMAT)), equalTo(1L));
        assertThat(acc.queryFailures(errorTypeIndex(DataSourceUsageAccumulator.ERROR_TYPE_OTHER)), equalTo(1L));
        long total = 0;
        for (int i = 0; i < DataSourceUsageAccumulator.ERROR_TYPE_COUNT; i++) {
            total += acc.queryFailures(i);
        }
        assertThat(total, equalTo(acc.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE)));

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.queries.failures.by_error_type.storage_auth"), equalTo(2L));
        assertThat(counters.get("datasources.queries.failures.by_error_type.format"), equalTo(1L));
        assertThat(counters.get("datasources.queries.failures.by_error_type.other"), equalTo(1L));
        assertThat(counters.get("datasources.queries.failures.by_error_type.timeout"), equalTo(0L));
        assertThat(counters.get("datasources.queries.by_outcome.failure"), equalTo(4L));
    }

    public void testRecordDiscoveryFailureByErrorType() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordDiscoveryFailure(DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_NOT_FOUND);
        acc.recordDiscoveryFailure(DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_NOT_FOUND);
        acc.recordDiscoveryFailure();

        assertThat(acc.discoveryFailures(), equalTo(3L));
        assertThat(acc.discoveryFailures(errorTypeIndex(DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_NOT_FOUND)), equalTo(2L));
        assertThat(acc.discoveryFailures(errorTypeIndex(DataSourceUsageAccumulator.ERROR_TYPE_OTHER)), equalTo(1L));

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.discovery.failures.total"), equalTo(3L));
        assertThat(counters.get("datasources.discovery.failures.by_error_type.storage_not_found"), equalTo(2L));
        assertThat(counters.get("datasources.discovery.failures.by_error_type.other"), equalTo(1L));
        assertThat(counters.get("datasources.discovery.failures.by_error_type.format"), equalTo(0L));
    }

    public void testUnknownErrorTypeIsAProgrammingError() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(
            IllegalArgumentException.class,
            () -> acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "failure", 1L, false, "SomeException")
        );
        expectThrows(IllegalArgumentException.class, () -> acc.recordDiscoveryFailure("SomeException"));
        expectThrows(IllegalArgumentException.class, () -> acc.queryFailures(DataSourceUsageAccumulator.ERROR_TYPE_COUNT));
        expectThrows(IllegalArgumentException.class, () -> acc.discoveryFailures(-1));
    }

    /** A rejected value must not leave the totals counted without their breakdown. */
    public void testRejectedValuesLeaveNoCounterIncremented() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.recordDiscoveryFailure("SomeException"));
        assertThat(acc.discoveryFailures(), equalTo(0L));

        expectThrows(IllegalArgumentException.class, () -> acc.recordConfigChange("datasources", "rejected", Type.UNKNOWN, "not_a_reason"));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_REJECTED), equalTo(0L));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, Type.UNKNOWN), equalTo(0L));

        expectThrows(
            IllegalArgumentException.class,
            () -> acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "failure", 1L, false, "SomeException")
        );
        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_FAILURE), equalTo(0L));
    }

    public void testRecordConfigChangeRejectedByReasonAndTypeByKind() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordConfigChange("datasource", "rejected", Type.S3, "validation");
        acc.recordConfigChange("datasource", "rejected", Type.S3, "validation");
        acc.recordConfigChange("datasource", "rejected", Type.UNKNOWN, "unknown_type");
        acc.recordConfigChange("dataset", "rejected", Type.GCS, "not_found");
        // A rejection without a reason is counted as "other" so the reasons always add up to the rejected op.
        acc.recordConfigChange("dataset", "rejected", Type.GCS, null);
        acc.recordConfigChange("datasource", "created", Type.S3, null);
        // The reason is ignored when the op is not "rejected".
        acc.recordConfigChange("datasource", "updated", Type.AZURE, "validation");

        int ds = DataSourceUsageAccumulator.KIND_DATASOURCE;
        int dset = DataSourceUsageAccumulator.KIND_DATASET;
        assertThat(acc.configRejected(ds, rejectReasonIndex("validation")), equalTo(2L));
        assertThat(acc.configRejected(ds, rejectReasonIndex("unknown_type")), equalTo(1L));
        assertThat(acc.configRejected(dset, rejectReasonIndex("not_found")), equalTo(1L));
        assertThat(acc.configRejected(dset, rejectReasonIndex("other")), equalTo(1L));
        assertThat(acc.configChanges(ds, DataSourceUsageAccumulator.OP_REJECTED), equalTo(3L));
        assertThat(acc.configChanges(ds, Type.S3), equalTo(3L));
        assertThat(acc.configChanges(ds, Type.AZURE), equalTo(1L));
        assertThat(acc.configChanges(dset, Type.GCS), equalTo(2L));

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.config.datasources.changes.rejected.by_reason.validation"), equalTo(2L));
        assertThat(counters.get("datasources.config.datasources.changes.rejected.by_reason.unknown_type"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasets.changes.rejected.by_reason.not_found"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasets.changes.rejected.by_reason.other"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasources.changes.rejected.by_reason.has_dependents"), equalTo(0L));
        assertThat(counters.get("datasources.config.datasources.changes.by_type.s3"), equalTo(3L));
        assertThat(counters.get("datasources.config.datasources.changes.by_type.azure"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasources.changes.by_type.unknown"), equalTo(1L));
        assertThat(counters.get("datasources.config.datasets.changes.by_type.gcs"), equalTo(2L));
        assertThat(counters.get("datasources.config.datasets.changes.by_type.s3"), equalTo(0L));
    }

    public void testUnknownRejectionReasonIsAProgrammingError() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.recordConfigChange("datasource", "rejected", Type.S3, "SomeException"));
        expectThrows(IllegalArgumentException.class, () -> acc.configRejected(DataSourceUsageAccumulator.KIND_DATASOURCE, 99));
    }

    public void testQueriesByClientCountsEachClientAndIsAMarginalOverOutcomes() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_KIBANA, "local", "csv", "success", 10L, false, null);
        acc.recordQuery(
            DataSourceUsageAccumulator.CLIENT_KIBANA,
            "local",
            "csv",
            "failure",
            10L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_FORMAT
        );
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "success", 10L, false, null);

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.queries.by_client.kibana"), equalTo(2L));
        assertThat(counters.get("datasources.queries.by_client.none"), equalTo(1L));
        assertThat(counters.get("datasources.queries.by_client.other"), equalTo(0L));
        assertThat(counters.get("datasources.queries.by_outcome.success"), equalTo(2L));
        assertThat(counters.get("datasources.queries.by_outcome.failure"), equalTo(1L));
    }

    public void testNoneClientIsCountedUnderNone() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "local", "csv", "success", 10L, false, null);
        assertThat(
            acc.queriesByClient(DataSourceUsageAccumulator.CLIENT_NAMES.indexOf(DataSourceUsageAccumulator.CLIENT_NONE)),
            equalTo(1L)
        );
    }

    public void testUnknownClientIsAProgrammingError() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.recordQuery("curl", "local", "csv", "success", 1L, false, null));
        expectThrows(IllegalArgumentException.class, () -> acc.queriesByClient(DataSourceUsageAccumulator.CLIENT_COUNT));
    }

    public void testQueriesByStorageTypeAndFormatCountWithMixedBuckets() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, "s3", "parquet", "success", 10L, false, null);
        acc.recordQuery(
            DataSourceUsageAccumulator.CLIENT_NONE,
            "s3",
            "parquet",
            "failure",
            10L,
            false,
            DataSourceUsageAccumulator.ERROR_TYPE_FORMAT
        );
        acc.recordQuery(
            DataSourceUsageAccumulator.CLIENT_NONE,
            DataSourceUsageAccumulator.MIXED,
            DataSourceUsageAccumulator.MIXED,
            "success",
            10L,
            false,
            null
        );

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.queries.by_type.s3.by_outcome.success"), equalTo(1L));
        assertThat(counters.get("datasources.queries.by_type.s3.by_outcome.failure"), equalTo(1L));
        assertThat(counters.get("datasources.queries.by_type.mixed.by_outcome.success"), equalTo(1L));
        assertThat(counters.get("datasources.queries.by_type.local.by_outcome.success"), equalTo(0L));
        assertThat(counters.get("datasources.queries.by_format.parquet.by_outcome.success"), equalTo(1L));
        assertThat(counters.get("datasources.queries.by_format.parquet.by_outcome.failure"), equalTo(1L));
        assertThat(counters.get("datasources.queries.by_format.mixed.by_outcome.success"), equalTo(1L));
    }

    /** A query whose external sources carry no label counts under the unknown storage type and the unresolved format. */
    public void testMissingStorageLabelsCountAsUnknownAndUnresolved() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQuery(DataSourceUsageAccumulator.CLIENT_NONE, null, null, "success", 1L, false, null);

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.queries.by_type.unknown.by_outcome.success"), equalTo(1L));
        assertThat(counters.get("datasources.queries.by_format.unresolved.by_outcome.success"), equalTo(1L));
    }

    public void testStorageErrorsByErrorType() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordError(Type.S3, DataSourceUsageAccumulator.ERROR_TYPE_STORAGE_THROTTLED);
        acc.recordError(Type.S3, DataSourceUsageAccumulator.ERROR_TYPE_OTHER);

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.storage.errors.by_error_type.storage_throttled"), equalTo(1L));
        assertThat(counters.get("datasources.storage.errors.by_error_type.other"), equalTo(1L));
        assertThat(counters.get("datasources.storage.errors.by_error_type.storage_unavailable"), equalTo(0L));
        assertThat(counters.get("datasources.storage.errors.total.s3"), equalTo(2L));
    }

    /** An unknown error type is rejected before anything is incremented, so the per-type total stays consistent. */
    public void testUnknownStorageErrorTypeCountsNothing() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.recordError(Type.S3, "SomeException"));
        assertThat(acc.storageErrors(Type.S3), equalTo(0L));
        assertThat(acc.storageErrorsByErrorType(DataSourceUsageAccumulator.ERROR_TYPE_NAMES.indexOf("other")), equalTo(0L));
    }

    /** Every storage-error type and every query type / format key exists even before anything was recorded. */
    public void testStorageErrorAndQueryTypeKeysAreAlwaysEmitted() {
        Counters counters = new Counters();
        DataSourceCounters.populate(new DataSourceUsageAccumulator(), counters);
        for (String errorType : DataSourceUsageAccumulator.ERROR_TYPE_NAMES) {
            if (DataSourceUsageAccumulator.ERROR_TYPE_CLOSED.equals(errorType)) {
                continue; // a query is refused for a closed data source, storage never fails that way: see the test below
            }
            assertThat(counters.get("datasources.storage.errors.by_error_type." + errorType), equalTo(0L));
        }
        for (String format : DataSourceUsageAccumulator.FORMAT_NAMES) {
            assertThat(counters.get("datasources.queries.by_format." + format + ".by_outcome.success"), equalTo(0L));
        }
        assertThat(counters.get("datasources.queries.by_format.mixed.by_outcome.success"), equalTo(0L));
        assertThat(counters.get("datasources.queries.by_type.mixed.by_outcome.success"), equalTo(0L));
        assertThat(counters.get("datasources.queries.by_type.s3.by_outcome.success"), equalTo(0L));
    }

    /** Only a query is refused because a data source is closed, so {@code closed} is not emitted for storage errors or discovery. */
    public void testClosedIsOnlyAQueryFailureCategory() {
        Counters counters = new Counters();
        DataSourceCounters.populate(new DataSourceUsageAccumulator(), counters);
        assertThat(counters.get("datasources.queries.failures.by_error_type.closed"), equalTo(0L));
        Set<String> keys = new HashSet<>();
        flatten("", counters.toNestedMap(), keys);
        assertThat(keys, not(hasItem("datasources.storage.errors.by_error_type.closed")));
        assertThat(keys, not(hasItem("datasources.discovery.failures.by_error_type.closed")));
    }

    private static void flatten(String prefix, Map<?, ?> map, Set<String> out) {
        for (Map.Entry<?, ?> entry : map.entrySet()) {
            String key = prefix.isEmpty() ? entry.getKey().toString() : prefix + "." + entry.getKey();
            if (entry.getValue() instanceof Map<?, ?> nested) {
                flatten(key, nested, out);
            } else {
                out.add(key);
            }
        }
    }

    /** Every client key exists even before any query was recorded. */
    public void testClientKeysAreAlwaysEmitted() {
        Counters counters = new Counters();
        DataSourceCounters.populate(new DataSourceUsageAccumulator(), counters);
        for (String client : DataSourceUsageAccumulator.CLIENT_NAMES) {
            assertThat(counters.get("datasources.queries.by_client." + client), equalTo(0L));
        }
    }

    /** Every key the usage payload promises exists even before anything was recorded. */
    public void testFailureReasonKeysAreAlwaysEmitted() {
        Counters counters = new Counters();
        DataSourceCounters.populate(new DataSourceUsageAccumulator(), counters);
        for (String errorType : DataSourceUsageAccumulator.ERROR_TYPE_NAMES) {
            assertThat(counters.get("datasources.queries.failures.by_error_type." + errorType), equalTo(0L));
            if (DataSourceUsageAccumulator.ERROR_TYPE_CLOSED.equals(errorType) == false) {
                assertThat(counters.get("datasources.discovery.failures.by_error_type." + errorType), equalTo(0L));
            }
        }
        for (String kind : DataSourceUsageAccumulator.KIND_NAMES) {
            for (String reason : DataSourceUsageAccumulator.REJECT_REASON_NAMES) {
                assertThat(counters.get("datasources.config." + kind + ".changes.rejected.by_reason." + reason), equalTo(0L));
            }
            for (Type type : Type.values()) {
                assertThat(counters.get("datasources.config." + kind + ".changes.by_type." + type.key()), equalTo(0L));
            }
        }
    }

    private static int errorTypeIndex(String errorType) {
        return DataSourceUsageAccumulator.ERROR_TYPE_NAMES.indexOf(errorType);
    }

    private static int rejectReasonIndex(String reason) {
        return DataSourceUsageAccumulator.REJECT_REASON_NAMES.indexOf(reason);
    }

    public void testExternalSourceMetricsDualSink() {
        // Verify that ExternalSourceMetrics with an attached accumulator forwards all events
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        ExternalSourceMetrics metrics = new ExternalSourceMetrics(MeterRegistry.NOOP, acc);

        metrics.recordRequest(50L, 0L, "s3");
        metrics.recordBytes(2048L, "s3");
        metrics.recordRequest(25L, 512L, "azure");
        metrics.recordRetry("gcs");
        metrics.recordError("azure", DataSourceUsageAccumulator.ERROR_TYPE_OTHER, null);
        metrics.recordThrottled("http");
        metrics.recordReadStall(100L, "file");
        metrics.recordRequest(10L, 100L, "file");
        metrics.recordRequest(10L, 50L, "ftp");
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            200L,
            false,
            null,
            null
        );
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_CANCELLED,
            10L,
            false,
            null,
            null
        );
        metrics.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            50L,
            true,
            null,
            null
        );
        metrics.recordTimeToFirstRow(30L, "s3", "parquet");
        metrics.recordDiscovery(20L, 3L, 4096L, "s3", FormatReader.SchemaResolution.STRICT, false);
        metrics.recordDiscoveryFailure("s3", DataSourceUsageAccumulator.ERROR_TYPE_DISCOVERY, "400");
        metrics.recordParse(100L, 40L, 28L, "gcs", "csv");
        metrics.recordSplitsScanned(2L, "s3", "parquet");
        metrics.recordPoolRejected();
        metrics.recordBreakerTripped();
        metrics.recordConfigChange("datasource", "created", "s3", null);
        metrics.recordConfigChange("dataset", "rejected", "local", "validation");

        assertThat(acc.storageRequests(Type.S3), equalTo(1L));
        assertThat(acc.storageBytesRead(Type.S3), equalTo(2048L));
        assertThat(acc.storageRequests(Type.AZURE), equalTo(1L));
        assertThat(acc.storageBytesRead(Type.AZURE), equalTo(512L));
        assertThat(acc.storageRetries(), equalTo(1L));
        assertThat(acc.storageErrors(Type.AZURE), equalTo(1L));
        assertThat(acc.storageThrottled(Type.HTTP), equalTo(1L));
        assertThat(acc.storageRequests(Type.LOCAL), equalTo(1L));
        assertThat(acc.storageRequests(Type.UNKNOWN), equalTo(1L));
        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_SUCCESS), equalTo(2L));
        assertThat(acc.queries(DataSourceUsageAccumulator.OUTCOME_CANCELLED), equalTo(1L));
        assertThat(acc.queriesCancelled(), equalTo(1L));
        assertThat(acc.queriesPartial(), equalTo(1L));
        assertThat(acc.discoveryFailures(), equalTo(1L));
        assertThat(acc.discoveryFailures(errorTypeIndex(DataSourceUsageAccumulator.ERROR_TYPE_DISCOVERY)), equalTo(1L));
        assertThat(acc.parseRows(), equalTo(100L));
        assertThat(acc.parseRowsByFormat(DataSourceUsageAccumulator.FORMAT_CSV), equalTo(100L));
        assertThat(acc.readerPoolRejected(), equalTo(1L));
        assertThat(acc.breakerTripped(), equalTo(1L));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASOURCE, DataSourceUsageAccumulator.OP_CREATED), equalTo(1L));
        assertThat(acc.configChanges(DataSourceUsageAccumulator.KIND_DATASET, DataSourceUsageAccumulator.OP_REJECTED), equalTo(1L));
    }

    public void testRecordQueryCpuAccumulatesPerComponent() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQueryCpu(1_000L, 2_000L, 3_000L, 4_000L);

        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_EXECUTION), equalTo(1_000L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_READ), equalTo(2_000L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_PLANNING), equalTo(3_000L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_SPLIT_DISCOVERY), equalTo(4_000L));
    }

    public void testRecordQueryCpuIsAdditive() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQueryCpu(100L, 200L, 300L, 400L);
        acc.recordQueryCpu(100L, 200L, 300L, 400L);

        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_EXECUTION), equalTo(200L));
        assertThat(acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_PLANNING), equalTo(600L));
    }

    public void testQueryCpuComponentIndexOutOfRangeThrows() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        expectThrows(IllegalArgumentException.class, () -> acc.queryCpuNanos(DataSourceUsageAccumulator.CPU_COMPONENT_COUNT));
        expectThrows(IllegalArgumentException.class, () -> acc.queryCpuNanos(-1));
    }

    public void testDataSourceCountersPopulatesCpuNanosKeys() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordQueryCpu(1_000L, 2_000L, 3_000L, 4_000L);

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);

        assertThat(counters.get("datasources.queries.cpu_nanos.execution"), equalTo(1_000L));
        assertThat(counters.get("datasources.queries.cpu_nanos.read"), equalTo(2_000L));
        assertThat(counters.get("datasources.queries.cpu_nanos.planning"), equalTo(3_000L));
        assertThat(counters.get("datasources.queries.cpu_nanos.split_discovery"), equalTo(4_000L));
        assertThat(counters.get("datasources.queries.cpu_nanos.total"), equalTo(10_000L));
    }

    public void testNoopHasNullAccumulator() {
        assertThat(ExternalSourceMetrics.NOOP.usageAccumulator(), equalTo(null));
    }

    public void testNoopRecordDoesNotAccumulateSharedState() {
        // NOOP is a shared singleton — its usageAccumulator must be null so record* calls are no-ops.
        assertNull(ExternalSourceMetrics.NOOP.usageAccumulator());
        // These calls must not throw and must not acquire a non-null accumulator.
        ExternalSourceMetrics.NOOP.recordRequest(10L, 100L, "s3");
        ExternalSourceMetrics.NOOP.recordQuery(
            new ExternalSourceMetrics.QueryLabels(ExternalSourceMetrics.CLIENT_NONE, null, null),
            ExternalSourceMetrics.OUTCOME_SUCCESS,
            50L,
            false,
            null,
            null
        );
        assertNull(ExternalSourceMetrics.NOOP.usageAccumulator());
    }

    public void testWarmingCountersAndPopulate() {
        DataSourceUsageAccumulator acc = new DataSourceUsageAccumulator();
        acc.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_LISTING, 2L);
        acc.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_FOOTER_BYTES, 5L);
        acc.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_PARSED_FOOTER, 4L);
        acc.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_SCHEMA, 1L);
        acc.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_LISTING, -3L);
        acc.recordWarmingRun(4096L, 7L, 25L);
        acc.recordWarmingRun(-10L, -2L, -1L);
        acc.recordWarmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_DISABLED);
        acc.recordWarmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_DATASET_CLOSED);
        acc.recordWarmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BUDGET);
        acc.recordWarmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_BREAKER);
        acc.recordWarmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_TTL);
        acc.recordWarmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_ERROR);

        expectThrows(IllegalArgumentException.class, () -> acc.recordWarmingEntry(-1, 1L));
        expectThrows(IllegalArgumentException.class, () -> acc.recordWarmingEntry(DataSourceUsageAccumulator.WARMING_ENTRY_COUNT, 1L));
        expectThrows(IllegalArgumentException.class, () -> acc.recordWarmingAborted(-1));
        expectThrows(IllegalArgumentException.class, () -> acc.recordWarmingAborted(DataSourceUsageAccumulator.WARMING_ABORT_COUNT));

        Counters counters = new Counters();
        DataSourceCounters.populate(acc, counters);
        assertThat(counters.get("datasources.warming.entries.total.listing"), equalTo(2L));
        assertThat(counters.get("datasources.warming.entries.total.footer_bytes"), equalTo(5L));
        assertThat(counters.get("datasources.warming.entries.total.parsed_footer"), equalTo(4L));
        assertThat(counters.get("datasources.warming.entries.total.schema"), equalTo(1L));
        assertThat(counters.get("datasources.warming.bytes_read.total"), equalTo(4096L));
        assertThat(counters.get("datasources.warming.requests.total"), equalTo(7L));
        assertThat(counters.get("datasources.warming.duration_ms.total"), equalTo(25L));
        assertThat(counters.get("datasources.warming.aborted.total.disabled"), equalTo(1L));
        assertThat(counters.get("datasources.warming.aborted.total.dataset_closed"), equalTo(1L));
        assertThat(counters.get("datasources.warming.aborted.total.budget"), equalTo(1L));
        assertThat(counters.get("datasources.warming.aborted.total.breaker"), equalTo(1L));
        assertThat(counters.get("datasources.warming.aborted.total.ttl"), equalTo(1L));
        assertThat(counters.get("datasources.warming.aborted.total.error"), equalTo(1L));
    }
}
