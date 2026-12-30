/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.core.esql.QueryMetricsListener.Outcome;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Builds the usage records of hosted (stateful) deployments: one record per outcome with usage in a drain, so one per node and
 * drain for billed usage, and one more for each kind of exempt usage.
 * <p>
 * The records have the shape of the ones that the Serverless collector sends for the same kind of usage: {@code usage_timestamp} is
 * the drain time (the end of the period), {@code period_seconds} is the configured report period, and the id is
 * {@code <usage type>:<key>:<identity>:<drain time to the second>}, where the key is the node id (with the outcome appended for exempt
 * usage) and the identity is the deployment id. What that loses, the real window that a record covers, is kept in
 * {@code usage.metadata} as {@link #PERIOD_START} and {@link #WINDOW_SECONDS}.
 * <p>
 * Everything that makes a retry safe is decided here. The id is derived only from the usage type, the node, the deployment, the
 * outcome and the drain time, so the same drain always yields the same ids and the Usage API sees a re-sent record as a duplicate,
 * never as more usage; after a restart the node id is usually the same (it is persisted in the data path), and ids stay distinct
 * because the drain time differs. Usage of queries that did not succeed never shares a record with billed usage, since a record has a
 * single exemption flag. The quantity is the whole milliseconds of the sum, and the remainder is dropped rather than rounded up: when
 * in doubt the customer is under-billed, never over-billed.
 * <p>
 * The {@code period} argument of {@link #build} is the span that the snapshot really covers, not the configured interval: it gives
 * the metadata of the record, so the caller passes the time since the previous drain, which for the first drain after a start, a late
 * tick or the final drain on shutdown is not the nominal interval. Usage drained for an identity that is not complete is dropped,
 * not kept: nothing can be attributed to it, and the settings check keeps a node with an incomplete identity from reporting at all.
 * <p>
 * Precondition on the caller: two drains of one node are never in the same second. The id has the drain time to the second, the Usage
 * API answers a record that reuses an id with a success and keeps the first, so a second record with the same id and other content is
 * lost silently. The reporter guarantees it by moving a drain time that is less than a second after the previous one.
 * <p>
 * With a {@link SourceIdentity#local() local} identity (the on-prem usage store) no exempt record is built: the store has no
 * exemption field, so failed and cancelled usage is not reported there at all.
 */
public final class HostedUsageRecordBuilder implements UsageRecordBuilder {

    private static final Logger logger = LogManager.getLogger(HostedUsageRecordBuilder.class);

    /** Fixed width, so that ids and timestamps sort and compare as text whatever the sub-second part is. */
    static final DateTimeFormatter TIMESTAMP_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSS'Z'", Locale.ROOT)
        .withZone(ZoneOffset.UTC);

    static final String SOURCE_ID_PREFIX = "es-";

    // Keys of usage.metadata that say what window the record really covers, since usage_timestamp and period_seconds do not.
    static final String PERIOD_START = "period_start";
    static final String WINDOW_SECONDS = "window_seconds";

    // Keys of usage.metadata: the counted components in nanoseconds, so that the millisecond quantity can be explained afterwards.
    static final String EXECUTION_CPU_NANOS = "cpu_nanos";
    static final String READ_CPU_NANOS = "read_cpu_nanos";
    static final String PLANNING_CPU_NANOS = "planning_cpu_nanos";
    static final String SPLIT_DISCOVERY_CPU_NANOS = "split_discovery_cpu_nanos";

    private static final long NANOS_PER_MILLI = 1_000_000L;

    private final long reportPeriodSeconds;

    /**
     * @param reportPeriod the configured report period, which is the {@code period_seconds} of every record whatever the window that
     *                     the drain really covers (as on Serverless); the real window is the argument of {@link #build}
     */
    public HostedUsageRecordBuilder(Duration reportPeriod) {
        this.reportPeriodSeconds = reportPeriod.toSeconds();
    }

    @Override
    public List<UsageRecord> build(UsageSnapshot snapshot, SourceIdentity identity, Duration period, Instant creationTime) {
        if (identity.isComplete() == false) {
            reportIncompleteIdentity(identity, snapshot);
            return List.of();
        }

        Instant drainTime = snapshot.drainTime().truncatedTo(ChronoUnit.MILLIS);
        // As on Serverless, usage_timestamp is the drain time, so the usage of the last minutes of a day or month is attributed to the
        // next one (at most one period); the real window is in the metadata.
        Instant periodStart = drainTime.minus(period).truncatedTo(ChronoUnit.MILLIS);
        // The id has the drain time to the second, as Instant#toString prints it (2026-12-14T17:10:00Z).
        String idTime = drainTime.truncatedTo(ChronoUnit.SECONDS).toString();
        List<UsageRecord> records = new ArrayList<>();
        // Outcome order, not map order, so that the records come out in the same order for the same snapshot.
        for (Outcome outcome : Outcome.values()) {
            CpuComponents drained = snapshot.byOutcome().get(outcome);
            if (drained == null || (identity.local() && outcome != Outcome.SUCCESS)) {
                continue;
            }
            // A negative component is an anomaly of the metrics: it is dropped before summing, so that the quantity and the
            // metadata that explains it agree, and it never reduces what another component counted.
            CpuComponents components = new CpuComponents(
                Math.max(0, drained.planningNanos()),
                Math.max(0, drained.splitDiscoveryNanos()),
                Math.max(0, drained.executionNanos()),
                Math.max(0, drained.readNanos())
            );
            long quantityMillis = components.totalNanos() / NANOS_PER_MILLI;
            if (quantityMillis <= 0) {
                continue;
            }
            UsageRecord.Exemption exemption = exemption(outcome);
            // The outcome of exempt usage is part of the key, so that it never shares an id with the billed record of the same drain.
            String key = exemption == null ? identity.nodeId() : identity.nodeId() + "_" + exemption.reason();
            // The deployment id, or the node id for a local identity, which has no deployment.
            String id = UsageTypes.EXTERNAL_SOURCES_CPU + ":" + key + ":" + identity.logLabel() + ":" + idTime;
            records.add(
                new UsageRecord(
                    id,
                    drainTime,
                    creationTime.truncatedTo(ChronoUnit.MILLIS),
                    UsageTypes.EXTERNAL_SOURCES_CPU,
                    quantityMillis,
                    reportPeriodSeconds,
                    metadata(components, periodStart, period),
                    exemption,
                    identity
                )
            );
        }
        return records;
    }

    /** Null for billed usage. */
    private static UsageRecord.Exemption exemption(Outcome outcome) {
        return switch (outcome) {
            case SUCCESS -> null;
            case FAILED -> new UsageRecord.Exemption("failed");
            case CANCELLED -> new UsageRecord.Exemption("cancelled");
        };
    }

    /** The components that are not zero, in a fixed order, then the start and the length of the window that the record covers. */
    private static Map<String, String> metadata(CpuComponents components, Instant periodStart, Duration window) {
        Map<String, String> metadata = new LinkedHashMap<>();
        putIfNotZero(metadata, EXECUTION_CPU_NANOS, components.executionNanos());
        putIfNotZero(metadata, READ_CPU_NANOS, components.readNanos());
        putIfNotZero(metadata, PLANNING_CPU_NANOS, components.planningNanos());
        putIfNotZero(metadata, SPLIT_DISCOVERY_CPU_NANOS, components.splitDiscoveryNanos());
        metadata.put(PERIOD_START, TIMESTAMP_FORMAT.format(periodStart));
        metadata.put(WINDOW_SECONDS, Long.toString(window.toSeconds()));
        return Collections.unmodifiableMap(metadata);
    }

    private static void putIfNotZero(Map<String, String> metadata, String key, long nanos) {
        if (nanos != 0) {
            metadata.put(key, Long.toString(nanos));
        }
    }

    /** Every drain that is lost is logged, with the quantity: it cannot happen once the settings are checked, so it cannot be noisy. */
    private void reportIncompleteIdentity(SourceIdentity identity, UsageSnapshot snapshot) {
        List<String> missing = new ArrayList<>();
        addIfMissing(missing, "node id", identity.nodeId());
        if (identity.local() == false) {
            addIfMissing(missing, "deployment id", identity.deploymentId());
            addIfMissing(missing, "cluster id", identity.clusterId());
            addIfMissing(missing, "provider", identity.provider());
            addIfMissing(missing, "region", identity.region());
        }
        long lostMillis = snapshot.byOutcome().values().stream().mapToLong(c -> Math.max(0, c.totalNanos()) / NANOS_PER_MILLI).sum();
        logger.error(
            "{}",
            UsageReportingLogs.line(
                UsageReportingLogs.IDENTITY_INCOMPLETE,
                "deployment",
                identity.logLabel(),
                "missing",
                String.join(", ", missing),
                "quantity_ms",
                lostMillis,
                "detail",
                "usage records are not built and the usage of this drain is lost"
            )
        );
    }

    private static void addIfMissing(List<String> missing, String name, String value) {
        if (value == null || value.isBlank()) {
            missing.add(name);
        }
    }
}
