/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;

/**
 * A {@link PendingStore} that holds at most {@code maxSize} records, oldest first. When the Usage API stays unreachable the
 * oldest records are dropped to make room, because memory must stay bounded; dropping can only under-count, never over-count.
 * Every record that leaves the store without being accepted is logged at ERROR (one line for the records lost by one call, with
 * the deployment, usage type, quantity and ids, see {@link UsageReportingLogs}) and counted in {@link #droppedCount()}, so that no
 * loss is silent.
 * <p>
 * Records are kept in memory only. A crash loses what is pending (also an under-count); a disk spool was left out on purpose
 * to keep the audited path simple.
 * <p>
 * A record whose id is already pending is not added again: a retry carries the same id and must never be counted twice. If the
 * record with that id differs from the pending one, which would be a bug in the producer of the ids, the pending copy is kept and the
 * new record is lost like any other: logged at ERROR and counted.
 */
public final class BoundedPendingStore implements PendingStore {

    private static final Logger logger = LogManager.getLogger(BoundedPendingStore.class);

    private final int maxSize;
    /** Built once so that the log call does not concatenate strings per lost record. */
    private final String fullReason;
    /** Insertion ordered by id; guarded by {@code this}. */
    private final LinkedHashMap<String, UsageRecord> records = new LinkedHashMap<>();
    private final AtomicLong dropped = new AtomicLong();
    private final UsageReportingMetrics metrics;

    public BoundedPendingStore(int maxSize) {
        this(maxSize, UsageReportingMetrics.noop());
    }

    public BoundedPendingStore(int maxSize, UsageReportingMetrics metrics) {
        if (maxSize < 1) {
            throw new IllegalArgumentException("maxSize must be at least 1 but was [" + maxSize + "]");
        }
        this.maxSize = maxSize;
        this.fullReason = "the pending store is full, maximum [" + maxSize + "]";
        this.metrics = metrics;
        metrics.observePending(this);
    }

    @Override
    public synchronized void add(List<UsageRecord> toAdd) {
        List<UsageRecord> evicted = new ArrayList<>();
        List<UsageRecord> conflicting = new ArrayList<>();
        for (UsageRecord record : toAdd) {
            UsageRecord existing = records.putIfAbsent(record.id(), record);
            if (existing == null) {
                evictOldestBeyondTheBound(evicted);
            } else if (existing.equals(record) == false) {
                conflicting.add(record);
            }
        }
        // One line for all the records that are lost by this call, so that an outage does not write a line per record.
        logLoss(UsageReportingMetrics.DropReason.BOUND, evicted, fullReason);
        logLoss(
            UsageReportingMetrics.DropReason.CONFLICT,
            conflicting,
            "a different record with the same id is pending; ids must identify one record"
        );
    }

    /** Evicts while inserting, so that even a batch larger than the bound never holds more than {@code maxSize + 1} records. */
    private void evictOldestBeyondTheBound(List<UsageRecord> evicted) {
        while (records.size() > maxSize) {
            Iterator<UsageRecord> oldest = records.values().iterator();
            evicted.add(oldest.next());
            oldest.remove();
        }
    }

    @Override
    public synchronized List<UsageRecord> next(int max) {
        List<UsageRecord> result = new ArrayList<>(Math.min(max, records.size()));
        for (UsageRecord record : records.values()) {
            if (result.size() >= max) {
                break;
            }
            result.add(record);
        }
        return result;
    }

    @Override
    public synchronized void acknowledge(Set<String> ids) {
        records.keySet().removeAll(ids);
    }

    @Override
    public synchronized void drop(Set<String> ids, String reason) {
        List<UsageRecord> removed = new ArrayList<>();
        for (String id : ids) {
            UsageRecord record = records.remove(id);
            if (record != null) {
                removed.add(record);
            }
        }
        logLoss(UsageReportingMetrics.DropReason.INVALID, removed, reason);
    }

    @Override
    public synchronized int size() {
        return records.size();
    }

    @Override
    public synchronized Optional<Instant> oldestUsageTimestamp() {
        return records.values().stream().map(UsageRecord::usageTimestamp).min(Instant::compareTo);
    }

    /** How many records were lost, by the bound or by {@link #drop}, since the store was created; for the metrics. */
    long droppedCount() {
        return dropped.get();
    }

    /** One ERROR line for the records lost together, with the deployment, the type, the quantity and their ids; none for no records. */
    private void logLoss(UsageReportingMetrics.DropReason dropReason, List<UsageRecord> lost, String detail) {
        if (lost.isEmpty()) {
            return;
        }
        dropped.addAndGet(lost.size());
        metrics.recordDropped(dropReason, lost.size());
        logger.error(
            "{}",
            UsageReportingLogs.loss(
                UsageReportingLogs.RECORDS_DROPPED,
                lost.stream().map(BoundedPendingStore::deploymentOf).distinct().collect(Collectors.joining(",")),
                lost.stream().map(UsageRecord::usageType).distinct().collect(Collectors.joining(",")),
                dropReason.name().toLowerCase(Locale.ROOT),
                lost.size(),
                lost.stream().mapToLong(UsageRecord::quantityMillis).sum(),
                UsageReportingLogs.windowOf(lost),
                lost.stream().map(UsageRecord::id).toList(),
                detail
            )
        );
    }

    /** The deployment of a record; a loss line without it cannot be assessed per customer. */
    private static String deploymentOf(UsageRecord record) {
        return record.source() == null || record.source().deploymentId() == null ? "unknown" : record.source().deploymentId();
    }
}
