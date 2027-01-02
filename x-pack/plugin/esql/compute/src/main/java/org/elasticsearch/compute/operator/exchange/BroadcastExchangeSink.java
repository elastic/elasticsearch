/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.compute.EsqlRefCountingListener;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Releasables;

import java.util.List;

/**
 * An {@link ExchangeSink} that hands every page to each of several sinks, so that one producer can feed several consumers
 * that each need all of its rows. This is what lets {@code FORK} branches that share a prefix read it once.
 * <p>
 * Each consumer has an exchange of its own, with a buffer of its own, so a slow consumer slows the producer down by the
 * ordinary backpressure of its buffer and no consumer can take a page from another. The pages are not copied: every active sink
 * gets a {@link Page#shallowCopy() shallow copy} over the same blocks, which each consumer releases on its own, and the blocks
 * are freed, and their memory given back, when the last consumer has released them.
 * <p>
 * The producer is blocked as long as any one of the sinks is. It is finished only when all of them are: a consumer that stops
 * early (a branch that has its {@code LIMIT}) is skipped on subsequent pages, avoiding shallow copies and queue churn, while
 * the producer continues for the consumers that still read.
 * <p>
 * As for any exchange sink, the pages must be {@link Page#allowPassingToDifferentDriver() passable to another driver} when they are
 * added, which {@link org.elasticsearch.compute.operator.SinkOperator} does: the consumers release them on threads of their own.
 * <p>
 * All consumers must be running when pages flow. A consumer that is never started never drains its buffer, and
 * the producer then waits for it for ever; the caller owns that scheduling.
 */
public final class BroadcastExchangeSink implements ExchangeSink {
    private final ExchangeSink[] sinks;
    // Scratch buffers owned by the single producer driver thread; avoids per-page allocations.
    private final ExchangeSink[] activeSinks;
    private final Page[] pagesToAdd;

    /**
     * @param sinks one sink for each consumer, at least one
     */
    public BroadcastExchangeSink(List<ExchangeSink> sinks) {
        if (sinks.isEmpty()) {
            throw new IllegalArgumentException("a broadcast needs at least one sink");
        }
        this.sinks = sinks.toArray(ExchangeSink[]::new);
        this.activeSinks = new ExchangeSink[this.sinks.length];
        this.pagesToAdd = new Page[this.sinks.length];
    }

    @Override
    public void addPage(Page page) {
        int activeCount = 0;
        for (ExchangeSink sink : sinks) {
            if (sink.isFinished() == false) {
                activeSinks[activeCount++] = sink;
            }
        }
        if (activeCount == 0) {
            page.releaseBlocks();
            return;
        }
        if (activeCount == 1) {
            ExchangeSink sole = activeSinks[0];
            activeSinks[0] = null;
            sole.addPage(page);
            return;
        }

        // Make all shallow copies before handing the first page over: whatever a sink does with its page, the original stays
        // intact until the last active sink receives it, and a partial failure only has not-yet-handed pages to release.
        final int last = activeCount - 1;
        int copied = 0;
        try {
            for (; copied < last; copied++) {
                pagesToAdd[copied] = page.shallowCopy();
            }
            pagesToAdd[last] = page;
        } catch (RuntimeException e) {
            for (int i = 0; i < copied; i++) {
                Releasables.closeExpectNoException(pagesToAdd[i]);
                pagesToAdd[i] = null;
            }
            for (int i = 0; i < activeCount; i++) {
                activeSinks[i] = null;
            }
            page.releaseBlocks();
            throw e;
        }
        int added = 0;
        try {
            for (; added < activeCount; added++) {
                ExchangeSink sink = activeSinks[added];
                Page toAdd = pagesToAdd[added];
                activeSinks[added] = null;
                pagesToAdd[added] = null;
                sink.addPage(toAdd);
            }
        } catch (RuntimeException e) {
            // The sink that threw owns its page; release the ones after it that were never handed over.
            for (int i = added + 1; i < activeCount; i++) {
                Releasables.closeExpectNoException(pagesToAdd[i]);
                pagesToAdd[i] = null;
                activeSinks[i] = null;
            }
            throw e;
        }
    }

    @Override
    public void finish() {
        RuntimeException failure = null;
        for (ExchangeSink sink : sinks) {
            try {
                sink.finish();
            } catch (RuntimeException e) {
                if (failure == null) {
                    failure = e;
                } else {
                    failure.addSuppressed(e);
                }
            }
        }
        if (failure != null) {
            throw failure;
        }
    }

    @Override
    public boolean isFinished() {
        for (ExchangeSink sink : sinks) {
            if (sink.isFinished() == false) {
                return false;
            }
        }
        return true;
    }

    @Override
    public void addCompletionListener(ActionListener<Void> listener) {
        try (var refs = new EsqlRefCountingListener(listener)) {
            for (ExchangeSink sink : sinks) {
                sink.addCompletionListener(refs.acquire());
            }
        }
    }

    @Override
    public IsBlockedResult waitForWriting() {
        for (ExchangeSink sink : sinks) {
            IsBlockedResult blocked = sink.waitForWriting();
            if (blocked.listener().isDone() == false) {
                // the driver asks again when this one is done, and then waits on the next sink that is blocked, if any
                return blocked;
            }
        }
        return Operator.NOT_BLOCKED;
    }
}
