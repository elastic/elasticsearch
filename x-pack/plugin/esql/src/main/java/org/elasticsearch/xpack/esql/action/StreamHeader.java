/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.streaming.StreamId;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/**
 * The data that an {@link EsqlStreamListener} needs before the first page.
 * <p>
 * {@code streamId} is the id of the stream. If the stream is stored, it is stored under this id.
 * For a read of a stored stream, it is the id of the stream that is read.
 * <p>
 * {@code tookMillis}, {@code isPartial} and {@code completedWarnings} are live views of the query.
 * The listener reads them only when it builds the last line itself, for example at {@code max_rows}.
 * They must not throw an exception, because no other code writes that line.
 * {@code tookMillis} is null for a running query. For a read of a stored stream, it gives the stored took.
 * <p>
 * {@code originHeaders} are the security headers of the user who started the query. It is safe to store them in an index.
 * The stream is stored with these headers. Thus a later request for the stream can be checked against the user who started it.
 * They are empty when security is off, and for a read of a stored stream.
 * <p>
 * {@code onWriterCreated}: the listener calls it with the completion of the writer when it creates one, see
 * {@link EsqlStreamQueryRequestTask#onWriterCreated}. The read of a stored stream stores nothing and passes a no-op.
 */
public record StreamHeader(
    List<ColumnInfoImpl> columns,
    @Nullable boolean[] nullColumns,
    ZoneId zoneId,
    @Nullable StreamId streamId,
    @Nullable LongSupplier tookMillis,
    BooleanSupplier isPartial,
    Supplier<Set<String>> completedWarnings,
    Map<String, String> originHeaders,
    Consumer<SubscribableListener<Void>> onWriterCreated
) {
    public StreamHeader {
        originHeaders = originHeaders == null ? Map.of() : Map.copyOf(originHeaders);
        Objects.requireNonNull(onWriterCreated, "[onWriterCreated] must not be null: a delete of the stream waits for its writer");
    }
}
