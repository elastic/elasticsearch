/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.tasks.TaskId;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/**
 * Action type for streaming ES|QL execution on {@code POST /_query/stream}.
 * Unlike {@link EsqlQueryAction}, the response type is {@link ActionResponse.Empty}: the action
 * completes only when compute finishes, so the transport task stays registered and cancellable for
 * the full duration of the query.
 *
 * <p>The schema and publisher are delivered out-of-band through
 * {@link EsqlStreamQueryRequest#resultStreamListener()}, which the REST layer sets before dispatching.
 * This keeps {@link org.elasticsearch.rest.action.RestCancellableNodeClient} working unmodified:
 * its close-set entry for the task survives until {@link ActionResponse.Empty} is returned, so a
 * client disconnect issues a task cancellation and {@code isCancelled()} flips correctly.
 */
public class EsqlStreamQueryAction extends ActionType<ActionResponse.Empty> {

    public static final EsqlStreamQueryAction INSTANCE = new EsqlStreamQueryAction();
    public static final String NAME = "indices:data/read/esql/stream";

    private EsqlStreamQueryAction() {
        super(NAME);
    }

    /**
     * Out-of-band handle delivered to the REST layer once analysis is complete and compute is about
     * to start. Carries the schema, null-column mask, and time zone needed to render the first
     * NDJSON line (the columns header), plus the {@link PageStreamPublisher} that carries every
     * subsequent page and the terminal footer. The publisher's lifetime spans the entire query, so
     * this record is a handle to the full result stream, not merely a start-moment signal. All of its
     * fields are signalled through {@link EsqlStreamQueryRequest#resultStreamListener()} rather than
     * through the transport action's own response path.
     *
     * <p>{@code isPartial} is a live view of whether the query has recorded failures so far (a skipped cluster, failed
     * shards, ...). It can turn true after the stream starts, so it is read when a last line is built, not here.</p>
     *
     * <p>{@code completedWarnings} is likewise a live view of the warnings reported by the phases that have already
     * completed. They are not in the response headers, so a last line built by the listener reads them here to explain an
     * {@code isPartial} that came from an earlier phase.</p>
     *
     * <p>{@code originHeaders} are the security headers of the user who started the query, made safe to be stored in an index.
     * They are stored with the stream, so that a later request for it can be checked against its creator. They are empty when
     * security is off, and for a result stream that is not the one of a query a user started, which has no creator.</p>
     *
     * <p>The last four fields are for a stream that is read back from the storage by {@code GET /_query/stream/{id}}. A stream of a
     * running query leaves them at their defaults, see the constructor without them.</p>
     * <ul>
     *   <li>{@code streamId}: when set, the first line carries it as {@code stream_id}. A query that stores its result
     *       gets the id from its writer instead, so it leaves this {@code null}.</li>
     *   <li>{@code firstRow}: the position in the whole result of the first row of the stream. {@code next_offset} of the last line
     *       counts from it.</li>
     *   <li>{@code complete}: whether the whole result was delivered when the stream ends normally, read when the last line is built.
     *       The listener cannot tell by itself: a stored stream that ends normally may still be running, or may have been read only
     *       up to {@code max_rows}. The producer of the stream knows, and sets it. A running query always ends complete, which is the
     *       default. A limit or an error is decided by the listener, which does not read it. A request for the status only reads no
     *       rows, so for it this is whether the stream is complete.</li>
     *   <li>{@code limitFooter}: the last line of a response that the listener ends at {@code max_rows} or {@code max_bytes}, read
     *       when that happens. {@code null} for a running query, whose listener builds that line from the time the query has run so
     *       far. A stream that is read back has the time its query took, and its warnings, stored with it, so its last line has to
     *       be the same however the read ends.</li>
     * </ul>
     */
    public record ResultStream(
        List<ColumnInfoImpl> columns,
        PageStreamPublisher publisher,
        boolean[] nullColumns,
        ZoneId zoneId,
        TaskId taskId,
        BooleanSupplier isPartial,
        Supplier<Set<String>> completedWarnings,
        Map<String, String> originHeaders,
        @Nullable String streamId,
        long firstRow,
        BooleanSupplier complete,
        @Nullable Supplier<PageStreamPublisher.StreamFooter> limitFooter
    ) {
        public ResultStream {
            originHeaders = originHeaders == null ? Map.of() : Map.copyOf(originHeaders);
            // its neighbours may be null, this one is read when the stream ends, where a null would leave the response without an end
            Objects.requireNonNull(complete, "complete");
        }

        /** The stream of a query that is running: no stream id of its own, rows counted from 0 and complete when it ends. */
        public ResultStream(
            List<ColumnInfoImpl> columns,
            PageStreamPublisher publisher,
            boolean[] nullColumns,
            ZoneId zoneId,
            TaskId taskId,
            BooleanSupplier isPartial,
            Supplier<Set<String>> completedWarnings,
            Map<String, String> originHeaders
        ) {
            this(columns, publisher, nullColumns, zoneId, taskId, isPartial, completedWarnings, originHeaders, null, 0L, () -> true, null);
        }
    }
}
