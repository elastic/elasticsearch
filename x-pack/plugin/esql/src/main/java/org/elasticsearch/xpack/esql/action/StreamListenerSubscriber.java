/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.core.Nullable;

import java.util.concurrent.Flow;
import java.util.concurrent.atomic.AtomicBoolean;

public final class StreamListenerSubscriber implements Flow.Subscriber<Page> {

    private final EsqlStreamListener listener;
    private final AtomicBoolean failedBeforeStart = new AtomicBoolean();
    private volatile boolean started;
    private volatile StreamHeader header;
    private volatile PageStreamPublisher publisher;

    public StreamListenerSubscriber(EsqlStreamListener listener) {
        this.listener = listener;
    }

    public void start(StreamHeader header, PageStreamPublisher publisher) {
        this.started = true;
        this.header = header;
        this.publisher = publisher;
        publisher.subscribe(this);
    }

    public void failBeforeStart(@Nullable StreamFooter footer, Exception e) {
        if (started == false && failedBeforeStart.compareAndSet(false, true)) {
            listener.onError(footer, e);
        }
    }

    @Override
    public void onSubscribe(Flow.Subscription subscription) {
        try {
            listener.onStart(header, subscription);
        } catch (Exception e) {
            publisher.failStream(e);
        }
    }

    @Override
    public void onNext(Page page) {
        listener.onNext(page);
    }

    @Override
    public void onError(Throwable throwable) {
        listener.onError(publisher.footer(), throwable);
    }

    @Override
    public void onComplete() {
        listener.onComplete(publisher.footer());
    }
}
