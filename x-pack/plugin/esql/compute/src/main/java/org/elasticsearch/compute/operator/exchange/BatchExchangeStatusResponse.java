/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator.exchange;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.compute.operator.DriverCompletionInfo;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.transport.TransportResponse;

import java.io.IOException;
import java.util.Collection;
import java.util.List;

/**
 * Response sent from server to client indicating batch exchange completion status.
 * A {@code null} failure means success; a non-null failure means the server encountered an error.
 */
public final class BatchExchangeStatusResponse extends TransportResponse {
    private static final TransportVersion ESQL_LOOKUP_BYTES_READ = TransportVersion.fromName("esql_lookup_bytes_read");
    // Warnings ship as part of the same per-driver warnings feature as the DriverCompletionInfo warnings field.
    private static final TransportVersion ESQL_DRIVER_WARNINGS = TransportVersion.fromName("esql_driver_warnings");
    /**
     * Nodes on this version send a slot for a profile of the server driver. Only the removed remote fetch prototype ever
     * asked for that profile, so this node always leaves the slot empty and skips a profile it receives.
     */
    static final TransportVersion ESQL_BATCH_EXCHANGE_PROFILE = TransportVersion.fromName("esql_batch_exchange_profile");
    /**
     * Adds four fields to the profile of {@link #ESQL_BATCH_EXCHANGE_PROFILE}.
     */
    static final TransportVersion ESQL_BATCH_EXCHANGE_GRANULAR_PROFILE = TransportVersion.fromName("esql_batch_exchange_granular_profile");

    @Nullable
    private final Exception failure;
    private final long bytesRead;
    private final long cpuNanos;
    private final List<String> warnings;

    /**
     * Create a success response.
     * @param cpuNanos thread CPU time the server side used for this exchange, never wall time: the server driver, and the setup,
     *                 page serving and callbacks of the server outside any driver
     */
    public BatchExchangeStatusResponse(long bytesRead, long cpuNanos, Collection<String> warnings) {
        this.failure = null;
        this.bytesRead = bytesRead;
        this.cpuNanos = cpuNanos;
        this.warnings = List.copyOf(warnings);
    }

    /**
     * Create a failure response.
     */
    public BatchExchangeStatusResponse(Exception failure) {
        this(failure, 0L);
    }

    /**
     * Create a failure response that still reports the thread CPU time the server side used before it failed or was
     * cancelled, because that work is billed. See {@link #cpuNanos()}.
     */
    public BatchExchangeStatusResponse(Exception failure, long cpuNanos) {
        this.failure = failure;
        this.bytesRead = 0L;
        this.cpuNanos = cpuNanos;
        this.warnings = List.of();
    }

    public BatchExchangeStatusResponse(StreamInput in, ThreadContext threadContext) throws IOException {
        this.failure = in.readOptionalException();
        this.bytesRead = in.getTransportVersion().supports(ESQL_LOOKUP_BYTES_READ) ? in.readVLong() : 0L;
        if (in.getTransportVersion().supports(ESQL_DRIVER_WARNINGS)) {
            this.warnings = in.readStringCollectionAsList();
        } else {
            // Old nodes send warnings as transport response headers; the transport layer has already deposited
            // them into the current thread's context before this constructor is called.
            // Parse the RFC 7234 warning format (e.g. "299 Elasticsearch-9.5.0 \"message\"") to extract the
            // plain warning text, so the strings are in the same format as those sent by new nodes.
            this.warnings = threadContext.takeResponseHeaders("Warning")
                .stream()
                .map(s -> HeaderWarning.decodeAndUnescape(HeaderWarning.extractWarningValueFromWarningHeader(s, false)))
                .toList();
        }
        this.cpuNanos = in.getTransportVersion().supports(DriverCompletionInfo.ESQL_LOOKUP_CPU_NANOS) ? in.readVLong() : 0L;
        if (in.getTransportVersion().supports(ESQL_BATCH_EXCHANGE_PROFILE) && in.readBoolean()) {
            skipProfile(in);
        }
    }

    /**
     * Reads past the profile of the server driver: seven numbers, plus four since {@link #ESQL_BATCH_EXCHANGE_GRANULAR_PROFILE}.
     */
    private static void skipProfile(StreamInput in) throws IOException {
        int fields = in.getTransportVersion().supports(ESQL_BATCH_EXCHANGE_GRANULAR_PROFILE) ? 11 : 7;
        for (int i = 0; i < fields; i++) {
            in.readVLong();
        }
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        out.writeOptionalException(failure);
        if (out.getTransportVersion().supports(ESQL_LOOKUP_BYTES_READ)) {
            out.writeVLong(bytesRead);
        }
        if (out.getTransportVersion().supports(ESQL_DRIVER_WARNINGS)) {
            out.writeStringCollection(warnings);
        }
        if (out.getTransportVersion().supports(DriverCompletionInfo.ESQL_LOOKUP_CPU_NANOS)) {
            out.writeVLong(cpuNanos);
        }
        if (out.getTransportVersion().supports(ESQL_BATCH_EXCHANGE_PROFILE)) {
            out.writeBoolean(false); // no profile
        }
    }

    public boolean isSuccess() {
        return failure == null;
    }

    public Exception getFailure() {
        return failure;
    }

    public long bytesRead() {
        return bytesRead;
    }

    /**
     * Thread CPU time the server side used for this exchange: the server driver, and the setup, page serving and callbacks
     * of the server that run outside any driver. 0 when the server does not report it. A lower bound: it is read when the server
     * answers, so what the server uses after that, such as writing this response or serving a last fetch, is not in it. The caller
     * bills it, so it must not be read as the CPU time of the driver alone.
     */
    public long cpuNanos() {
        return cpuNanos;
    }

    /**
     * Warnings accumulated by the lookup-side lookup driver. Never {@code null}.
     */
    public List<String> warnings() {
        return warnings;
    }

}
