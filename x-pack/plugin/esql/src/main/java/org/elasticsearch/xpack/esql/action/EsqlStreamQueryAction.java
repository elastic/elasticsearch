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
import org.elasticsearch.xpack.esql.streaming.StreamId;

import java.time.ZoneId;
import java.util.List;
import java.util.Map;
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
     * <p>{@code streamId} is the id of the stream, which the task of the query holds. The stream is stored under it, if it is
     * stored. It is {@code null} for a result stream that has no task of a query and is not stored.</p>
     */
    public record ResultStream(
        List<ColumnInfoImpl> columns,
        PageStreamPublisher publisher,
        boolean[] nullColumns,
        ZoneId zoneId,
        @Nullable StreamId streamId,
        BooleanSupplier isPartial,
        Supplier<Set<String>> completedWarnings,
        Map<String, String> originHeaders
    ) {
        public ResultStream {
            originHeaders = originHeaders == null ? Map.of() : Map.copyOf(originHeaders);
        }
    }
}
