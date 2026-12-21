/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.StreamFooter;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.xpack.core.esql.action.EsqlStreamResponseListener;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public final class EsqlStreamListenerAdapter implements EsqlStreamListener {

    private final EsqlStreamResponseListener delegate;
    private volatile boolean started;
    private volatile List<DataType> dataTypes;
    private volatile ZoneId zoneId;

    public EsqlStreamListenerAdapter(EsqlStreamResponseListener delegate) {
        this.delegate = Objects.requireNonNull(delegate);
    }

    @Override
    public void onStart(StreamHeader header, EsqlStreamSubscription subscription) {
        dataTypes = header.columns().stream().map(ColumnInfoImpl::type).toList();
        zoneId = header.zoneId();
        started = true;
        delegate.onStarted(new EsqlStreamResponseListener.Header(header.columns()), new EsqlStreamResponseListener.Stream() {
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
                subscription.fail(e);
            }
        });
    }

    @Override
    public void onNext(StreamedQueryStats stats, Page page) {
        try (PageReader reader = new PageReader(dataTypes, zoneId, page)) {
            delegate.onPage(reader);
        }
    }

    @Override
    public void onComplete(StreamFooter footer) {
        delegate.onComplete(toFooter(footer));
    }

    @Override
    public void onError(@Nullable StreamFooter footer, Throwable throwable) {
        if (started) {
            delegate.onFailure(toFooter(footer), throwable instanceof Exception e ? e : new RuntimeException(throwable));
        }
    }

    private static EsqlStreamResponseListener.Footer toFooter(@Nullable StreamFooter footer) {
        if (footer == null) {
            return null;
        }
        // TODO expose List<EsqlClusterInfo> clusters
        return new EsqlStreamResponseListener.Footer(footer.tookMillis(), footer.isPartial(), null);
    }

    private static final class PageReader implements EsqlStreamResponseListener.PageReader, Releasable {

        private final List<DataType> dataTypes;
        private final ZoneId zoneId;
        private final Page page;
        private volatile boolean released;

        PageReader(List<DataType> dataTypes, ZoneId zoneId, Page page) {
            this.dataTypes = dataTypes;
            this.zoneId = zoneId;
            this.page = page;
        }

        @Override
        public Iterable<List<Object>> rows() {
            return () -> {
                ensureOpen();
                return Iterators.map(
                    ResponseValueUtils.valuesForRowsInPages(dataTypes, List.of(page), zoneId).iterator(),
                    PageReader::toList
                );
            };
        }

        @Override
        public Iterable<Object> column(int columnIndex) {
            return () -> {
                ensureOpen();
                return ResponseValueUtils.valuesForColumn(columnIndex, dataTypes.get(columnIndex), List.of(page), zoneId);
            };
        }

        @Override
        public void close() {
            released = true;
            page.releaseBlocks();
        }

        private void ensureOpen() {
            if (released) {
                throw new IllegalStateException("page reader is released, it can only be read inside onPage");
            }
        }

        private static List<Object> toList(Iterable<Object> row) {
            List<Object> values = new ArrayList<>();
            for (Object value : row) {
                values.add(value);
            }
            return values;
        }
    }
}
