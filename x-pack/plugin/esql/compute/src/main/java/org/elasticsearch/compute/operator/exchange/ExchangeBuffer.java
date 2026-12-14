/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;

import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

public final class ExchangeBuffer {
    private final Queue<Page> queue = new ConcurrentLinkedQueue<>();
    // uses a separate counter for size for CAS; and ConcurrentLinkedQueue#size is not a constant time operation.
    private final AtomicInteger queueSize = new AtomicInteger();
    private final int maxSize;
    private final Consumer<Page> onDiscard;

    private final Object notEmptyLock = new Object();
    private SubscribableListener<Void> notEmptyFuture = null;

    private final Object notFullLock = new Object();
    private SubscribableListener<Void> notFullFuture = null;

    private final SubscribableListener<Void> completionFuture = new SubscribableListener<>();

    private volatile boolean noMoreInputs = false;
    private volatile boolean discardingPages = false;

    public ExchangeBuffer(int maxSize) {
        this(maxSize, page -> {});
    }

    /**
     * @param onDiscard gets each page that the buffer drops instead of handing it out, before the page is released. It must
     *                  not throw, and must not keep the page.
     */
    public ExchangeBuffer(int maxSize, Consumer<Page> onDiscard) {
        if (maxSize < 1) {
            throw new IllegalArgumentException("max_buffer_size must be at least one; got=" + maxSize);
        }
        this.maxSize = maxSize;
        this.onDiscard = onDiscard;
    }

    public void addPage(Page page) {
        queue.add(page);
        if (queueSize.incrementAndGet() == 1) {
            notifyNotEmpty();
        }
        if (noMoreInputs) {
            // O(N) but acceptable because it only occurs with the stop API, and the queue size should be very small.
            // A batch page outlives a finish that keeps the pages, as its reader still needs every page of the batch. A buffer
            // that discards its pages has no reader left, so it releases batch pages too.
            if (page.batchMetadata() == null || discardingPages) {
                if (queue.removeIf(p -> p == page)) {
                    discard(page);
                    final int size = queueSize.decrementAndGet();
                    if (size == maxSize - 1) {
                        notifyNotFull();
                    }
                    if (size == 0) {
                        completionFuture.onResponse(null);
                    }
                }
            }
        }
    }

    /**
     * The next page, or {@code null} if there is none. Once the buffer {@link #finish finished} with {@code drainingPages}, it
     * hands out no page: its reader is gone. A page that a sink adds during that finish can miss both the drain of
     * {@link #finish} and the check of {@link #addPage}, when a reader takes it in between. So the reader discards it, and
     * {@code onDiscard} hears of it like of every other page the buffer drops.
     */
    public Page pollPage() {
        Page page = takePage();
        // read after the page is taken, so a page taken once the finish started is never handed out
        while (page != null && discardingPages) {
            discard(page);
            page = takePage();
        }
        return page;
    }

    private Page takePage() {
        final var page = queue.poll();
        if (page != null && queueSize.decrementAndGet() == maxSize - 1) {
            notifyNotFull();
        }
        if (page == null && noMoreInputs && queueSize.get() == 0) {
            completionFuture.onResponse(null);
        }
        return page;
    }

    private void notifyNotEmpty() {
        final SubscribableListener<Void> toNotify;
        synchronized (notEmptyLock) {
            toNotify = notEmptyFuture;
            notEmptyFuture = null;
        }
        if (toNotify != null) {
            toNotify.onResponse(null);
        }
    }

    private void notifyNotFull() {
        final SubscribableListener<Void> toNotify;
        synchronized (notFullLock) {
            toNotify = notFullFuture;
            notFullFuture = null;
        }
        if (toNotify != null) {
            toNotify.onResponse(null);
        }
    }

    public IsBlockedResult waitForWriting() {
        // maxBufferSize check is not water-tight as more than one sink can pass this check at the same time.
        if (queueSize.get() < maxSize || noMoreInputs) {
            return Operator.NOT_BLOCKED;
        }
        synchronized (notFullLock) {
            if (queueSize.get() < maxSize || noMoreInputs) {
                return Operator.NOT_BLOCKED;
            }
            if (notFullFuture == null) {
                notFullFuture = new SubscribableListener<>();
            }
            return new IsBlockedResult(notFullFuture, "exchange full");
        }
    }

    public IsBlockedResult waitForReading() {
        if (size() > 0 || noMoreInputs) {
            return Operator.NOT_BLOCKED;
        }
        synchronized (notEmptyLock) {
            if (size() > 0 || noMoreInputs) {
                return Operator.NOT_BLOCKED;
            }
            if (notEmptyFuture == null) {
                notEmptyFuture = new SubscribableListener<>();
            }
            return new IsBlockedResult(notEmptyFuture, "exchange empty");
        }
    }

    private void discardPages() {
        Page p;
        while ((p = takePage()) != null) {
            discard(p);
        }
    }

    private void discard(Page page) {
        try {
            onDiscard.accept(page);
        } finally {
            page.releaseBlocks();
        }
    }

    public void finish(boolean drainingPages) {
        if (drainingPages) {
            // Set before noMoreInputs, so that an addPage that sees noMoreInputs from this call also sees discardingPages. An
            // addPage that still reads discardingPages as false queued its page before this, so discardPages below releases it.
            discardingPages = true;
        }
        noMoreInputs = true;
        if (drainingPages) {
            discardPages();
        }
        notifyNotEmpty();
        if (drainingPages || queueSize.get() == 0) {
            completionFuture.onResponse(null);
        }
    }

    public boolean isFinished() {
        return completionFuture.isDone();
    }

    public boolean noMoreInputs() {
        return noMoreInputs;
    }

    public int size() {
        return queueSize.get();
    }

    /**
     * Adds a listener that will be notified when this exchange buffer is finished.
     */
    void addCompletionListener(ActionListener<Void> listener) {
        completionFuture.addListener(listener);
    }
}
