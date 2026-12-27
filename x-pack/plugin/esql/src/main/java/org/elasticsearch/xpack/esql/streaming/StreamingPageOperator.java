/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.streaming;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.ClosableSink;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.DriverEarlyTerminationException;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.compute.operator.SinkOperator;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.Objects;
import java.util.function.Function;

/**
 * A {@link SinkOperator} that pushes each incoming {@link Page} to a {@link PageStreamPublisher},
 * applying an optional column-alignment transform before forwarding.
 * Backpressure is provided by {@link PageStreamPublisher#waitForWriting()}: the driver stalls
 * until the REST subscriber signals demand via {@code request(1)}.
 */
public class StreamingPageOperator extends SinkOperator implements ClosableSink {

    public static final TransportVersion ESQL_STREAMING = TransportVersion.fromName("esql_streaming");

    private static final String NAME = "StreamingPageOperator";

    private final PageStreamPublisher stream;
    private final PageStreamPublisher.Producer producer;
    private final Function<Page, Page> alignment;
    private boolean finishCalled;
    private int pagesEmitted;
    private long rowsEmitted;

    public StreamingPageOperator(PageStreamPublisher stream, Function<Page, Page> alignment) {
        this.stream = stream;
        this.producer = stream.registerProducer();
        this.alignment = alignment;
    }

    @Override
    protected void doAddInput(Page page) {
        Page aligned = alignment.apply(page);
        pagesEmitted++;
        rowsEmitted += aligned.getPositionCount();
        if (producer.addPage(aligned) == false) {
            // The publisher has been cancelled (e.g. the HTTP client disconnected) or terminated.
            // Treat this like a closed exchange sink: throw DriverEarlyTerminationException so the
            // driver tears the operator chain down cleanly, exactly as it does for "Exchange sink
            // is closed" (Driver.java). The page was already released inside addPage.
            throw new DriverEarlyTerminationException("Streaming subscriber cancelled");
        }
        Exception deliveryFailure = stream.failure();
        if (deliveryFailure != null) {
            throw deliveryFailure instanceof RuntimeException re ? re : new RuntimeException(deliveryFailure);
        }
    }

    @Override
    public void addCompletionListener(ActionListener<Void> listener) {
        stream.addCloseListener(listener);
    }

    @Override
    public boolean needsInput() {
        return isFinished() == false && isBlocked().listener().isDone();
    }

    @Override
    public IsBlockedResult isBlocked() {
        return stream.waitForWriting();
    }

    @Override
    public void finish() {
        finishCalled = true;
        producer.finish();
    }

    @Override
    public boolean isFinished() {
        return finishCalled || stream.isClosed();
    }

    @Override
    public void close() {}

    @Override
    public String toString() {
        return NAME;
    }

    @Override
    public Status status() {
        return new Status(pagesEmitted, rowsEmitted);
    }

    public record Factory(PageStreamPublisher stream, Function<Page, Page> alignment) implements SinkOperatorFactory {

        @Override
        public SinkOperator get(DriverContext driverContext) {
            return new StreamingPageOperator(stream, alignment);
        }

        @Override
        public String describe() {
            return NAME;
        }
    }

    public static class Status implements Operator.Status {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "streaming_page",
            Status::new
        );
        public static final ProfileSchema<Status> PROFILE_SCHEMA = ProfileSchema.of(
            Status.class,
            (builder, status, params) -> status.writeProfile(builder)
        ).required("pages_emitted", ProfileSchema.integer()).required("rows_emitted", ProfileSchema.integer()).build();

        private final int pagesEmitted;
        private final long rowsEmitted;

        Status(int pagesEmitted, long rowsEmitted) {
            this.pagesEmitted = pagesEmitted;
            this.rowsEmitted = rowsEmitted;
        }

        Status(StreamInput in) throws IOException {
            pagesEmitted = in.readVInt();
            rowsEmitted = in.readVLong();
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVInt(pagesEmitted);
            out.writeVLong(rowsEmitted);
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        public int pagesEmitted() {
            return pagesEmitted;
        }

        public long rowsEmitted() {
            return rowsEmitted;
        }

        private XContentBuilder writeProfile(XContentBuilder builder) throws IOException {
            builder.startObject();
            builder.field("pages_emitted", pagesEmitted);
            builder.field("rows_emitted", rowsEmitted);
            return builder.endObject();
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Status status = (Status) o;
            return pagesEmitted == status.pagesEmitted && rowsEmitted == status.rowsEmitted;
        }

        @Override
        public int hashCode() {
            return Objects.hash(pagesEmitted, rowsEmitted);
        }

        @Override
        public String toString() {
            return Strings.toString(this);
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return ESQL_STREAMING;
        }
    }
}
