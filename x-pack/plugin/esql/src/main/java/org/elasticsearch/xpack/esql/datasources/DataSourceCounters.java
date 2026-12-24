/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.core.watcher.common.stats.Counters;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceTelemetryVocabulary.Type;
import org.elasticsearch.xpack.esql.datasources.spi.DataSourceUsageAccumulator;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;

import java.util.List;
import java.util.Map;

/**
 * Converts the values accumulated in a {@link DataSourceUsageAccumulator} into flat
 * {@link Counters} keys under the {@code datasources.} subtree of the ES|QL XPack usage payload.
 * <p>
 * Key naming follows the instrument names in {@code ExternalSourceMetrics}, with attribute values
 * (type, outcome, format) flattened into the key path. The resulting nested map (via
 * {@link Counters#toNestedMap()}) becomes the {@code esql.datasources} section of
 * {@code GET /_xpack/usage}.
 */
public final class DataSourceCounters {

    private DataSourceCounters() {}

    /**
     * Reads all accumulated values from {@code acc} and writes them into {@code counters} under
     * the {@code datasources.} prefix. Intended to be called once per node from
     * {@code TransportEsqlStatsAction.nodeOperation}.
     */
    public static void populate(DataSourceUsageAccumulator acc, Counters counters) {
        // ---- per-type counters ----
        for (Type type : Type.values()) {
            String s = type.key();
            counters.inc("datasources.storage.requests.total." + s, acc.storageRequests(type));
            counters.inc("datasources.storage.bytes_read.total." + s, acc.storageBytesRead(type));
            counters.inc("datasources.storage.errors.total." + s, acc.storageErrors(type));
            counters.inc("datasources.storage.throttled.total." + s, acc.storageThrottled(type));
        }

        // ---- unattributed counters ----
        counters.inc("datasources.storage.retries.total", acc.storageRetries());
        for (int i = 0; i < DataSourceUsageAccumulator.ERROR_TYPE_COUNT; i++) {
            String errorType = DataSourceUsageAccumulator.ERROR_TYPE_NAMES.get(i);
            if (DataSourceUsageAccumulator.ERROR_TYPE_CLOSED.equals(errorType)) {
                continue; // only a query is refused for a closed data source: storage never fails that way
            }
            counters.inc("datasources.storage.errors.by_error_type." + errorType, acc.storageErrorsByErrorType(i));
        }
        // datasources.queries.cancelled.total mirrors the APM QUERIES_CANCELLED_TOTAL instrument (a dedicated
        // cancelled counter). datasources.queries.by_outcome.cancelled (populated below) mirrors QUERIES_TOTAL
        // attributed to the cancelled outcome. The two are intentionally separate keys — do not sum them.
        counters.inc("datasources.queries.cancelled.total", acc.queriesCancelled());
        counters.inc("datasources.queries.partial.total", acc.queriesPartial());
        counters.inc("datasources.discovery.failures.total", acc.discoveryFailures());
        counters.inc("datasources.parse.rows.total", acc.parseRows());
        for (int i = 0; i < DataSourceUsageAccumulator.FORMAT_COUNT; i++) {
            counters.inc("datasources.parse.rows.by_format." + DataSourceUsageAccumulator.FORMAT_NAMES.get(i), acc.parseRowsByFormat(i));
        }
        counters.inc("datasources.reader.pool.rejected.total", acc.readerPoolRejected());
        counters.inc("datasources.breaker.tripped.total", acc.breakerTripped());

        // ---- failure counters by error_type (queries.failures sums to queries.by_outcome.failure) ----
        for (int i = 0; i < DataSourceUsageAccumulator.ERROR_TYPE_COUNT; i++) {
            String errorType = DataSourceUsageAccumulator.ERROR_TYPE_NAMES.get(i);
            counters.inc("datasources.queries.failures.by_error_type." + errorType, acc.queryFailures(i));
            if (DataSourceUsageAccumulator.ERROR_TYPE_CLOSED.equals(errorType) == false) {
                counters.inc("datasources.discovery.failures.by_error_type." + errorType, acc.discoveryFailures(i));
            }
        }

        // ---- config-change counters (kind × op, kind × type, and rejected kind × reason) ----
        for (int k = 0; k < DataSourceUsageAccumulator.KIND_COUNT; k++) {
            String kind = DataSourceUsageAccumulator.KIND_NAMES.get(k);
            for (int o = 0; o < DataSourceUsageAccumulator.OP_COUNT; o++) {
                counters.inc(
                    "datasources.config." + kind + ".changes.by_op." + DataSourceUsageAccumulator.OP_NAMES.get(o),
                    acc.configChanges(k, o)
                );
            }
            for (Type type : Type.values()) {
                counters.inc("datasources.config." + kind + ".changes.by_type." + type.key(), acc.configChanges(k, type));
            }
            for (int r = 0; r < DataSourceUsageAccumulator.REJECT_REASON_COUNT; r++) {
                counters.inc(
                    "datasources.config." + kind + ".changes.rejected.by_reason." + DataSourceUsageAccumulator.REJECT_REASON_NAMES.get(r),
                    acc.configRejected(k, r)
                );
            }
        }

        // ---- per-outcome query counters ----
        for (int i = 0; i < DataSourceUsageAccumulator.OUTCOME_COUNT; i++) {
            counters.inc("datasources.queries.by_outcome." + DataSourceUsageAccumulator.OUTCOME_NAMES.get(i), acc.queries(i));
        }

        // ---- per-storage-type and per-format query counters (marginals over outcome; "mixed" when a query's sources disagree) ----
        for (int t = 0; t <= Type.values().length; t++) {
            String type = t < Type.values().length ? Type.values()[t].key() : DataSourceUsageAccumulator.MIXED;
            for (int o = 0; o < DataSourceUsageAccumulator.OUTCOME_COUNT; o++) {
                counters.inc(
                    "datasources.queries.by_type." + type + ".by_outcome." + DataSourceUsageAccumulator.OUTCOME_NAMES.get(o),
                    acc.queriesByStorageType(t, o)
                );
            }
        }
        for (int f = 0; f <= DataSourceUsageAccumulator.FORMAT_COUNT; f++) {
            String format = f < DataSourceUsageAccumulator.FORMAT_COUNT
                ? DataSourceUsageAccumulator.FORMAT_NAMES.get(f)
                : DataSourceUsageAccumulator.MIXED;
            for (int o = 0; o < DataSourceUsageAccumulator.OUTCOME_COUNT; o++) {
                counters.inc(
                    "datasources.queries.by_format." + format + ".by_outcome." + DataSourceUsageAccumulator.OUTCOME_NAMES.get(o),
                    acc.queriesByFormat(f, o)
                );
            }
        }

        // ---- per-client query counters (marginal over outcome; closed set from the X-elastic-product-origin header) ----
        for (int i = 0; i < DataSourceUsageAccumulator.CLIENT_COUNT; i++) {
            counters.inc("datasources.queries.by_client." + DataSourceUsageAccumulator.CLIENT_NAMES.get(i), acc.queriesByClient(i));
        }

        // ---- per-component CPU counters (ns) ----
        long cpuTotal = 0;
        for (int i = 0; i < DataSourceUsageAccumulator.CPU_COMPONENT_COUNT; i++) {
            long v = acc.queryCpuNanos(i);
            counters.inc("datasources.queries.cpu_nanos." + DataSourceUsageAccumulator.CPU_COMPONENT_NAMES.get(i), v);
            cpuTotal += v;
        }
        counters.inc("datasources.queries.cpu_nanos.total", cpuTotal);
        // The CPU of the queries that failed or were cancelled: not billed, so not part of the keys above, which keep matching the
        // billing signal.
        for (int o = 0; o < DataSourceUsageAccumulator.OUTCOME_COUNT; o++) {
            if (o == DataSourceUsageAccumulator.OUTCOME_SUCCESS) {
                continue;
            }
            String prefix = "datasources.queries.cpu_nanos.by_outcome." + DataSourceUsageAccumulator.OUTCOME_NAMES.get(o) + ".";
            long unsuccessfulCpuTotal = 0;
            for (int i = 0; i < DataSourceUsageAccumulator.CPU_COMPONENT_COUNT; i++) {
                long v = acc.queryCpuNanos(o, i);
                counters.inc(prefix + DataSourceUsageAccumulator.CPU_COMPONENT_NAMES.get(i), v);
                unsuccessfulCpuTotal += v;
            }
            counters.inc(prefix + "total", unsuccessfulCpuTotal);
        }

        // ---- time histograms (no type/format attribute) ----
        List<String> ts = DataSourceUsageAccumulator.TIME_SUFFIXES;
        for (int b = 0; b < DataSourceUsageAccumulator.BUCKET_COUNT; b++) {
            counters.inc("datasources.storage.requests.duration." + ts.get(b), acc.storageRequestDuration(b));
            counters.inc("datasources.storage.read_stall.duration." + ts.get(b), acc.storageReadStallDuration(b));
            counters.inc("datasources.queries.duration." + ts.get(b), acc.queryDuration(b));
            counters.inc("datasources.queries.time_to_first_row." + ts.get(b), acc.queryTimeToFirstRow(b));
            counters.inc("datasources.discovery.duration." + ts.get(b), acc.discoveryDuration(b));
            counters.inc("datasources.parse.duration." + ts.get(b), acc.parseDuration(b));
        }

        // ---- count histograms ----
        List<String> cs = DataSourceUsageAccumulator.COUNT_SUFFIXES;
        for (int b = 0; b < DataSourceUsageAccumulator.BUCKET_COUNT; b++) {
            counters.inc("datasources.discovery.files_scanned." + cs.get(b), acc.discoveryFilesScanned(b));
            counters.inc("datasources.parse.splits_scanned." + cs.get(b), acc.parseSplitsScanned(b));
        }

        // ---- bytes histogram (uses the same count ladder as files_scanned and splits_scanned) ----
        // The size of the files the listing found, not bytes read: those are datasources.storage.bytes_read.total.
        for (int b = 0; b < DataSourceUsageAccumulator.BUCKET_COUNT; b++) {
            counters.inc("datasources.discovery.bytes_listed." + cs.get(b), acc.discoveryBytesListed(b));
        }

        // ---- background cache warming counters ----
        for (int i = 0; i < DataSourceUsageAccumulator.WARMING_ENTRY_COUNT; i++) {
            counters.inc(
                "datasources.warming.entries.total." + DataSourceUsageAccumulator.WARMING_ENTRY_NAMES.get(i),
                acc.warmingEntries(i)
            );
        }
        counters.inc("datasources.warming.bytes_read.total", acc.warmingBytesRead());
        counters.inc("datasources.warming.requests.total", acc.warmingRequests());
        counters.inc("datasources.warming.duration_ms.total", acc.warmingDurationMs());
        for (int i = 0; i < DataSourceUsageAccumulator.WARMING_ABORT_COUNT; i++) {
            counters.inc(
                "datasources.warming.aborted.total." + DataSourceUsageAccumulator.WARMING_ABORT_NAMES.get(i),
                acc.warmingAborted(i)
            );
        }
    }

    /**
     * Live admission gauges for {@code GET /_esql/stats}. Occupancy keys (used, waiters, permits)
     * are point-in-time; {@code waiting_untracked} is cumulative trips of wait-with-untracked.
     * Not exported on {@code GET /_xpack/usage}.
     */
    public static void populateAdmission(
        Counters counters,
        NodeByteBudget budget,
        @Nullable AdmissionStallWatchdog watchdog,
        Map<String, int[]> permits
    ) {
        counters.set("datasources.admission.bytes.used");
        counters.set("datasources.admission.bytes.limit");
        counters.set("datasources.admission.bytes.untracked");
        counters.set("datasources.admission.bytes.waiters");
        counters.set("datasources.admission.owner");
        counters.set("datasources.admission.waiting_untracked");
        counters.set("datasources.admission.rescues");
        counters.set("datasources.admission.regrants");
        if (budget != null) {
            counters.inc("datasources.admission.bytes.used", budget.used());
            counters.inc("datasources.admission.bytes.limit", budget.limit());
            counters.inc("datasources.admission.bytes.untracked", budget.untracked());
            if (budget instanceof NodeByteBudgetService service) {
                counters.inc("datasources.admission.bytes.waiters", service.waiterCount());
                counters.inc("datasources.admission.owner", service.overshootOwner() == null ? 0L : 1L);
                counters.inc("datasources.admission.waiting_untracked", service.waitingUntrackedCount());
            }
        }
        if (watchdog != null) {
            counters.inc("datasources.admission.rescues", watchdog.rescueCount());
            counters.inc("datasources.admission.regrants", watchdog.regrantCount());
            for (AdmissionStallWatchdog.GateStats gate : watchdog.stats()) {
                String name = gate.name().replace('.', '_');
                counters.inc("datasources.admission.gates." + name + ".waiters", gate.waiters());
                counters.inc("datasources.admission.gates." + name + ".holders", gate.holders());
                // Never-granted is -1; Counters.writeTo uses writeVLong and rejects negatives.
                long sinceGrant = gate.millisSinceGrant();
                counters.inc("datasources.admission.gates." + name + ".millis_since_grant", sinceGrant < 0L ? 0L : sinceGrant);
            }
        }
        if (permits != null) {
            for (Map.Entry<String, int[]> entry : permits.entrySet()) {
                String scheme = entry.getKey().replace('.', '_');
                counters.inc("datasources.admission.permits." + scheme + ".available", entry.getValue()[0]);
                counters.inc("datasources.admission.permits." + scheme + ".max", entry.getValue()[1]);
            }
        }
    }
}
