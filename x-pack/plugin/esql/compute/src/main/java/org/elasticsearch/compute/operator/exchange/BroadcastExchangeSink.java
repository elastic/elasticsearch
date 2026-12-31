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

import java.util.ArrayList;
import java.util.List;

/**
 * An {@link ExchangeSink} that hands every page to each of several sinks, so that one producer can feed several consumers
 * that each need all of its rows. This is what lets {@code FORK} branches that share a prefix read it once.
 * <p>
 * Each consumer has an exchange of its own, with a buffer of its own, so a slow consumer slows the producer down by the
 * ordinary backpressure of its buffer and no consumer can take a page from another. The pages are not copied: every sink
 * gets a {@link Page#shallowCopy() shallow copy} over the same blocks, which each consumer releases on its own, and the blocks
 * are freed, and their memory given back, when the last consumer has released them.
 * <p>
 * The producer is blocked as long as any one of the sinks is. It is finished only when all of them are: a consumer that stops
 * early (a branch that has its {@code LIMIT}) drops its pages, and no longer holds the producer back, but the producer must go on
 * for the consumers that still read.
 * <p>
 * As for any exchange sink, the pages must be {@link Page#allowPassingToDifferentDriver() passable to another driver} when they are
 * added, which {@link org.elasticsearch.compute.operator.SinkOperator} does: the consumers release them on threads of their own.
 * <p>
 * All consumers must be running when pages flow. A consumer that is never started never drains its buffer, and
 * the producer then waits for it for ever; the caller owns that scheduling.
 */
public final class BroadcastExchangeSink implements ExchangeSink {
    private final List<ExchangeSink> sinks;

    /**
     * @param sinks one sink for each consumer, at least one
     */
    public BroadcastExchangeSink(List<ExchangeSink> sinks) {
        if (sinks.isEmpty()) {
            throw new IllegalArgumentException("a broadcast needs at least one sink");
        }
        this.sinks = List.copyOf(sinks);
    }

    @Override
    public void addPage(Page page) {
        final int last = sinks.size() - 1;
        // The copies are all made before the first page is handed over: whatever a sink does with its page, the original is intact
        // until it goes to the last sink, and a failure part way leaves nothing but the pages not yet handed over to release.
        final List<Page> toAdd = new ArrayList<>(sinks.size());
        try {
            for (int i = 0; i < last; i++) {
                toAdd.add(page.shallowCopy());
            }
            toAdd.add(page);
        } catch (RuntimeException e) {
            Releasables.closeExpectNoException(toAdd);
            page.releaseBlocks();
            throw e;
        }
        int added = 0;
        try {
            for (; added < sinks.size(); added++) {
                sinks.get(added).addPage(toAdd.get(added));
            }
        } catch (RuntimeException e) {
            // the sink that threw owns its page, as for any other sink, the ones after it were not given theirs
            Releasables.closeExpectNoException(toAdd.subList(added + 1, toAdd.size()));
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
