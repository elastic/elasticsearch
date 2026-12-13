/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.compute.operator.PageStreamPublisher;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.streaming.StreamId;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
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
     * <p>{@code streamId} is the id of the stream, which the task of the query holds. The stream is stored under it, if it is
     * stored. It is {@code null} for a result stream that has no task of a query and is not stored. For a stream that is read back
     * from the storage, it is the id of the stream that is read.</p>
     *
     * <p>The last three fields describe a stream that is read back from the storage by {@code GET /_query/stream/{id}}. A running
     * query leaves them at their defaults, see the shorter constructor.</p>
     * <ul>
     *   <li>{@code firstRow}: the position of the first row in the whole result. {@code next_offset} counts from it.</li>
     *   <li>{@code complete}: whether the whole result was delivered, read when a stream that ended normally writes its last line.
     *       Only the producer of the stream knows: a stored stream may still be running, or be read only up to {@code max_rows}.</li>
     *   <li>{@code limitFooter}: the last line when the listener ends the response at {@code max_rows} or {@code max_bytes}, so that
     *       a stored stream reports its stored time and warnings. It must be a line with status 200 and no error. {@code null}
     *       lets the listener build the line.</li>
     *   <li>{@code writerStarted}: the listener calls it when it creates a writer that stores the stream, with what completes when
     *       that writer has finished or failed, see {@link EsqlStreamQueryRequestTask#writerStarted}. A stream that has no task,
     *       such as the read of a stored stream, passes a no-op.</li>
     * </ul>
     * <p>The two suppliers are read after the response is marked as ended, so they must not throw: nothing else would write the
     * last line.</p>
     */
    public record ResultStream(
        List<ColumnInfoImpl> columns,
        PageStreamPublisher publisher,
        boolean[] nullColumns,
        ZoneId zoneId,
        @Nullable StreamId streamId,
        BooleanSupplier isPartial,
        Supplier<Set<String>> completedWarnings,
        Map<String, String> originHeaders,
        long firstRow,
        BooleanSupplier complete,
        @Nullable Supplier<PageStreamPublisher.StreamFooter> limitFooter,
        Consumer<SubscribableListener<Void>> writerStarted
    ) {
        public ResultStream {
            originHeaders = originHeaders == null ? Map.of() : Map.copyOf(originHeaders);
            // read only when the stream ends, where a null would surface after the rows were sent
            Objects.requireNonNull(complete, "[complete] must not be null: it says whether the whole result was delivered");
            Objects.requireNonNull(writerStarted, "[writerStarted] must not be null: a delete of the stream waits for its writer");
        }

        /** The stream of a running query: rows counted from 0, complete when it ends. */
        public ResultStream(
            List<ColumnInfoImpl> columns,
            PageStreamPublisher publisher,
            boolean[] nullColumns,
            ZoneId zoneId,
            @Nullable StreamId streamId,
            BooleanSupplier isPartial,
            Supplier<Set<String>> completedWarnings,
            Map<String, String> originHeaders,
            Consumer<SubscribableListener<Void>> writerStarted
        ) {
            this(
                columns,
                publisher,
                nullColumns,
                zoneId,
                streamId,
                isPartial,
                completedWarnings,
                originHeaders,
                0L,
                () -> true,
                null,
                writerStarted
            );
        }
    }
}
