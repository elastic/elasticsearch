/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.usage;

import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeoutException;

/**
 * Delivers usage records to the on-prem usage store of the cluster, for self-managed deployments where there is no Usage API.
 * <p>
 * The outcome is decided per batch, never per record, as the store defines it: a store that took the batch (stored it, found it to
 * be a duplicate, or dropped it) accepts every id, and anything else (the store is not ready, asks to resend, the call failed or
 * timed out) leaves the whole batch pending with the same ids. A resend after a timeout that did write is safe because the store
 * deduplicates by id. The store never rejects a record for its content, so {@link PublishResult.FailureClass#INVALID} is not used.
 * A record that the store drops (a violation of its transport-layer rules) is counted as accepted here and logged by the store.
 * <p>
 * Records are written with a null instance group id, which the store replaces with the cluster UUID. Exempt records (failed or
 * cancelled queries) are not usage the store keeps: they are acknowledged without being written, so that they do not stay pending.
 * <p>
 * A store that is not ready is expected at node start, so until the store has accepted a first batch its first "not ready" answer is
 * logged at debug level only; every later one, and every failure of the call, is a warning (see {@link ChangeLogger}).
 * <p>
 * It blocks, so it runs on the reporter thread only (and in the final flush of the reporter).
 */
final class StoreUsagePublisher implements UsagePublisher {

    private static final Logger logger = LogManager.getLogger(StoreUsagePublisher.class);

    private final StoreWriter writer;
    private final TimeValue requestTimeout;
    /** Named in the log lines that alerts match: there is no deployment id on a self-managed node. */
    private final String nodeId;
    private final UsageReportingMetrics metrics;
    private final ChangeLogger held = new ChangeLogger(logger);
    /**
     * Startup grace: until the store has accepted a batch, a store that is not ready is expected (it may simply not be open yet at
     * node start), so the first retry is not warned about; afterwards a closed store is not normal. The fields are plain because
     * batches are published one at a time, by the reporter thread or by the final flush of {@code close()}, which the reporter
     * serialises with a permit (keep that if another caller is ever added).
     */
    private boolean storeOpened;
    private int retriesBeforeOpened;

    StoreUsagePublisher(StoreWriter writer, TimeValue requestTimeout, String nodeId, UsageReportingMetrics metrics) {
        this.writer = writer;
        this.requestTimeout = requestTimeout;
        this.nodeId = nodeId;
        this.metrics = metrics;
    }

    @Override
    public PublishResult publish(List<UsageRecord> records) {
        if (records.isEmpty()) {
            return PublishResult.empty();
        }
        Set<String> accepted = new HashSet<>();
        List<StoreWriter.StoreRecord> toWrite = new ArrayList<>(records.size());
        for (UsageRecord record : records) {
            if (record.exemption() != null) {
                accepted.add(record.id());
            } else {
                toWrite.add(
                    new StoreWriter.StoreRecord(record.usageType(), record.id(), record.usageTimestamp(), record.quantityMillis(), null)
                );
            }
        }
        if (toWrite.isEmpty()) {
            return new PublishResult(accepted, List.of());
        }
        long start = System.nanoTime();
        metrics.recordRequest();
        try {
            StoreWriter.Outcome outcome = writer.write(toWrite, requestTimeout);
            switch (outcome) {
                case DONE -> {
                    storeOpened = true;
                    held.cleared(UsageReportingLogs.line(UsageReportingLogs.BATCH_HELD_CLEARED, "deployment", nodeId));
                    toWrite.forEach(record -> accepted.add(record.id()));
                    return new PublishResult(accepted, List.of());
                }
                case RETRY -> {
                    metrics.recordRequestError("local");
                    String message = "the usage store is not ready or asked to resend the batch";
                    if (storeOpened == false && ++retriesBeforeOpened == 1) {
                        // Startup grace: one cycle without a warning.
                        logger.debug("usage store not ready yet, the batch stays pending: {}", message);
                        return new PublishResult(
                            accepted,
                            List.of(new PublishResult.Failure(Set.of(), PublishResult.FailureClass.RETRYABLE, message))
                        );
                    }
                    return retry(accepted, message);
                }
                default -> throw new AssertionError("unexpected outcome [" + outcome + "]");
            }
        } catch (InterruptedException e) {
            // The reporter thread is being stopped: keep the interrupt for whoever is waiting for it, and keep the batch pending.
            Thread.currentThread().interrupt();
            metrics.recordRequestError("local");
            return retry(accepted, "writing to the usage store was interrupted");
        } catch (Exception e) {
            metrics.recordRequestError(isTimeout(e) ? "timeout" : "local");
            return retry(accepted, "writing to the usage store failed [" + e.getClass().getSimpleName() + "]: " + e.getMessage());
        } finally {
            metrics.recordRequestDuration((System.nanoTime() - start) / 1_000_000L);
        }
    }

    /** A timeout is reported by the writer as either kind of timeout exception, possibly wrapped. */
    private static boolean isTimeout(Throwable e) {
        for (int depth = 0; e != null && depth < 5; depth++, e = e.getCause()) {
            if (e instanceof TimeoutException || e instanceof ElasticsearchTimeoutException) {
                return true;
            }
        }
        return false;
    }

    /** The whole batch stays pending; the exempt records, which were never going to be written, are still acknowledged. */
    private PublishResult retry(Set<String> accepted, String message) {
        // The reporter logs a retryable failure at debug level only, and nothing else tells that records are held.
        held.problem(
            ChangeLogger.keyOf(message),
            UsageReportingLogs.line(UsageReportingLogs.BATCH_HELD, "deployment", nodeId, "detail", message)
        );
        return new PublishResult(accepted, List.of(new PublishResult.Failure(Set.of(), PublishResult.FailureClass.RETRYABLE, message)));
    }

    @Override
    public void close() {}
}
