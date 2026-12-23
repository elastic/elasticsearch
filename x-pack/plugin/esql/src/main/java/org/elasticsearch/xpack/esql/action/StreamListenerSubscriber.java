/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.streaming.PageStreamPublisher;

import java.util.Objects;
import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

/**
 * Connects the {@link PageStreamPublisher} of a stream action to an {@link EsqlStreamListener}.
 * The publisher speaks {@link Flow}, but the listener does not, so callers outside the action do not depend on {@link Flow}.
 * The request holds this object, so the action can reach the listener of the caller.
 * <pre>{@code
 * action                             publisher / subscriber                   EsqlStreamListener
 * start(header, stats, publisher) -> subscribe -> onSubscribe              -> onStart(header, subscription)
 *                                    <- subscription.request(n)            <- (listener asks for pages)
 * Producer.addPage                -> onNext                                -> onNext(stats.get(), page)
 * completeWithFooter              -> onComplete                            -> onComplete(footer)
 * failStream (after start)        -> onError                               -> onError(footer, e)
 *                                    <- subscription.cancel() / fail(e)    <- (listener stops or fails the stream)
 * }</pre>
 */
public final class StreamListenerSubscriber implements Flow.Subscriber<Page> {

    private final EsqlStreamListener listener;
    private final AtomicBoolean started = new AtomicBoolean();
    private final SubscribableListener<Void> ended = new SubscribableListener<>();
    private volatile StreamHeader header;
    private volatile Supplier<StreamedQueryStats> stats;
    private volatile PageStreamPublisher publisher;

    public StreamListenerSubscriber(EsqlStreamListener listener) {
        this.listener = Objects.requireNonNull(listener);
    }

    /**
     * Starts the stream. The listener gets {@code header} in {@link EsqlStreamListener#onStart}, then the pages of {@code publisher}.
     * The action calls this at most once.
     */
    public void start(StreamHeader header, Supplier<StreamedQueryStats> stats, PageStreamPublisher publisher) {
        boolean first = started.compareAndSet(false, true);
        assert first : "the stream must start only once";
        this.header = header;
        this.stats = Objects.requireNonNull(stats);
        this.publisher = publisher;
        publisher.subscribe(this);
    }

    public void completeAction(@Nullable Exception actionFailure, ActionListener<ActionResponse.Empty> actionListener) {
        if (started.get() == false) {
            assert actionFailure != null : "an action that did not start the stream can only fail";
            actionListener.onFailure(actionFailure);
            return;
        }
        ActionListener<ActionResponse.Empty> withActionFailure = actionListener.delegateResponse((l, e) -> {
            if (actionFailure != null && actionFailure != e) {
                e.addSuppressed(actionFailure);
            }
            l.onFailure(e);
        });
        ended.addListener(withActionFailure.map(ignored -> ActionResponse.Empty.INSTANCE));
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
                    publisher.failStream(new TaskCancelledException("the listener cancelled the stream"));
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
        try {
            listener.onError(footer, e);
        } finally {
            ended.onFailure(e);
        }
    }

    @Override
    public void onComplete() {
        try {
            listener.onComplete(publisher.footer());
        } finally {
            ended.onResponse(null);
        }
    }
}
