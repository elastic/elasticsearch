/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.core.Nullable;

import java.util.Objects;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Connects the {@link PageStreamPublisher} of a stream action to an {@link EsqlStreamListener}.
 * The publisher speaks {@link Flow}, but the listener does not, so callers outside the action do not depend on {@link Flow}.
 * The request holds this object, so the action can reach the listener of the caller.
 * <p>
 * The listener gets either {@link EsqlStreamListener#onStart} or the pre-start {@link EsqlStreamListener#onError}, never both.
 * <pre>{@code
 * action                             publisher / subscriber                   EsqlStreamListener
 * start(header, stats, publisher) -> subscribe -> onSubscribe              -> onStart(header, subscription)
 *                                    <- subscription.request(n)            <- (listener asks for pages)
 * Producer.addPage                -> onNext                                -> onNext(stats.get(), page)
 * completeWithFooter              -> onComplete                            -> onComplete(footer)
 * failStream (after start)        -> onError                               -> onError(footer, e)
 * failBeforeStart                 -> (no publisher)                        -> onError(footer, e), then ActionListener.onFailure
 *                                    <- subscription.cancel() / fail(e)    <- (listener stops or fails the stream)
 * }</pre>
 */
public final class StreamListenerSubscriber implements Flow.Subscriber<Page> {

    private final EsqlStreamListener listener;
    private final AtomicBoolean startedOrFailed = new AtomicBoolean();
    private volatile StreamHeader header;
    private volatile Supplier<StreamedQueryStats> stats;
    private volatile PageStreamPublisher publisher;

    public StreamListenerSubscriber(EsqlStreamListener listener) {
        this.listener = Objects.requireNonNull(listener);
    }

    /**
     * Starts the stream. The listener gets {@code header} in {@link EsqlStreamListener#onStart}, then the pages of {@code publisher}.
     * The action calls this at most once, and never after {@link #failBeforeStart}.
     */
    public void start(StreamHeader header, Supplier<StreamedQueryStats> stats, PageStreamPublisher publisher) {
        boolean first = startedOrFailed.compareAndSet(false, true);
        assert first : "the stream must start only once and only if it did not fail before start";
        this.header = header;
        this.stats = Objects.requireNonNull(stats);
        this.publisher = publisher;
        publisher.subscribe(this);
    }

    /**
     * Tells the listener that the action failed before the stream started, and then fails {@code actionListener}.
     * The listener gets the failure first, because the listener of the REST layer sends the footer only when the action fails.
     * The listener gets nothing if the stream already started, because then the publisher reports the failure.
     * It also gets nothing if it already got a failure.
     */
    public void failBeforeStart(@Nullable StreamFooter footer, Exception e, ActionListener<?> actionListener) {
        failBeforeStart(footer, e);
        actionListener.onFailure(e);
    }

    private void failBeforeStart(@Nullable StreamFooter footer, Exception e) {
        if (startedOrFailed.compareAndSet(false, true)) {
            listener.onError(footer, e);
        }
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        PageStreamPublisher publisher = this.publisher;
        try {
            listener.onStart(header, new EsqlStreamSubscription() {
                @Override
                public void request(long n) {
                    subscription.request(n);
                }

                @Override
                public void cancel() {
                    subscription.cancel();
                }

                @Override
                public void fail(Exception e) {
                    publisher.failStream(e);
                }
            });
        } catch (Exception e) {
            publisher.failStream(e);
        }
    }

    @Override
    public void onNext(Page page) {
        listener.onNext(stats.get(), page);
    }

    @Override
    public void onError(Throwable throwable) {
        Exception e = throwable instanceof Exception ex ? ex : new RuntimeException(throwable);
        StreamFooter footer = publisher.footer();
        if (footer != null && footer.error() == null) {
            footer = footer.withError(e);
        }
        listener.onError(footer, e);
    }

    @Override
    public void onComplete() {
        listener.onComplete(publisher.footer());
    }
}
