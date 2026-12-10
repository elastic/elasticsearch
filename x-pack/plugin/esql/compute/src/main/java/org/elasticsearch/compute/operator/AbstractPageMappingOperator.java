/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.List;
import java.util.Objects;

/**
 * Abstract superclass for operators that accept a single page, modify it, and then return it.
 */
public abstract class AbstractPageMappingOperator implements Operator {
    private Page prev;
    private boolean finished = false;

    /**
     * Number of milliseconds this operation has run.
     */
    private long processNanos;

    /**
     * Count of pages that have been processed by this operator.
     */
    private int pagesProcessed;
    /**
     * Count of rows this operator has received.
     */
    private long rowsReceived;
    /**
     * Count of rows this operator has emitted.
     */
    private long rowsEmitted;

    protected abstract Page process(Page page);

    @Override
    public abstract String toString();

    @Override
    public final boolean needsInput() {
        return prev == null && finished == false;
    }

    @Override
    public final void addInput(Page page) {
        assert prev == null : "has pending input page";
        prev = page;
        rowsReceived += page.getPositionCount();
    }

    @Override
    public final void finish() {
        finished = true;
    }

    @Override
    public final boolean isFinished() {
        return finished && prev == null;
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        return prev != null;
    }

    @Override
    public final Page getOutput() {
        if (prev == null) {
            return null;
        }
        if (prev.getPositionCount() == 0) {
            return prev;
        }
        long start = System.nanoTime();
        Page p = process(prev);
        pagesProcessed++;
        if (p != null) {
            rowsEmitted += p.getPositionCount();
        }
        processNanos += System.nanoTime() - start;
        prev = null;
        return p;
    }

    @Override
    public final Status status() {
        return status(processNanos, pagesProcessed, rowsReceived, rowsEmitted);
    }

    protected Status status(long processNanos, int pagesProcessed, long rowsReceived, long rowsEmitted) {
        return new Status(processNanos, pagesProcessed, rowsReceived, rowsEmitted);
    }

    @Override
    public void close() {
        if (prev != null) {
            Releasables.closeExpectNoException(() -> prev.releaseBlocks());
        }
    }

    public static class Status implements Operator.Status {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "page_mapping",
            Status::new
        );
        public static final ProfileSchema<Status> PROFILE_SCHEMA = ProfileSchema.of(Status.class, (builder, status, params) -> {
            builder.startObject();
            status.innerToXContent(builder);
            for (Operator.Status.ExtraStatus extra : status.extraStatuses) {
                extra.toXContent(builder, params);
            }
            return builder.endObject();
        })
            .required("process_nanos", ProfileSchema.integer())
            .optional("process_time", ProfileSchema.string())
            .required("pages_processed", ProfileSchema.integer())
            .required("rows_received", ProfileSchema.integer())
            .required("rows_emitted", ProfileSchema.integer())
            .optional("process_nanos_per_evaluator", ProfileSchema.array(ProfileSchema.integer()))
            .build();

        private static final TransportVersion ESQL_PAGE_MAPPING_OPERATOR_STATUS_EXTRA_FIELDS = TransportVersion.fromName(
            "esql_page_mapping_operator_status_extra_fields"
        );

        private final long processNanos;
        private final int pagesProcessed;
        private final long rowsReceived;
        private final long rowsEmitted;
        /**
         * Extra, operator-specific stats attached to this status, or empty when there are none. Lets an operator such
         * as {@link EvalOperator} (whose {@code process_nanos_per_evaluator} breaks a batched {@code EVAL}'s timing
         * down per evaluator) add stats to the profile without an operator-specific field on this status, which every
         * page-mapping operator shares. Serialized only to nodes new enough to read the collection; older nodes and
         * remote clusters see the shared stats without the extras.
         */
        private final List<Operator.Status.ExtraStatus> extraStatuses;

        public Status(long processNanos, int pagesProcessed, long rowsReceived, long rowsEmitted) {
            this(processNanos, pagesProcessed, rowsReceived, rowsEmitted, List.of());
        }

        public Status(
            long processNanos,
            int pagesProcessed,
            long rowsReceived,
            long rowsEmitted,
            List<Operator.Status.ExtraStatus> extraStatuses
        ) {
            this.processNanos = processNanos;
            this.pagesProcessed = pagesProcessed;
            this.rowsReceived = rowsReceived;
            this.rowsEmitted = rowsEmitted;
            this.extraStatuses = extraStatuses;
        }

        public Status(StreamInput in) throws IOException {
            processNanos = in.readVLong();
            pagesProcessed = in.readVInt();
            rowsReceived = in.readVLong();
            rowsEmitted = in.readVLong();
            if (in.getTransportVersion().supports(ESQL_PAGE_MAPPING_OPERATOR_STATUS_EXTRA_FIELDS)) {
                extraStatuses = in.readNamedWriteableCollectionAsList(Operator.Status.ExtraStatus.class);
            } else {
                extraStatuses = List.of();
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(processNanos);
            out.writeVInt(pagesProcessed);
            out.writeVLong(rowsReceived);
            out.writeVLong(rowsEmitted);
            if (out.getTransportVersion().supports(ESQL_PAGE_MAPPING_OPERATOR_STATUS_EXTRA_FIELDS)) {
                out.writeNamedWriteableCollection(extraStatuses);
            }
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        public int pagesProcessed() {
            return pagesProcessed;
        }

        public long rowsReceived() {
            return rowsReceived;
        }

        public long rowsEmitted() {
            return rowsEmitted;
        }

        public long processNanos() {
            return processNanos;
        }

        /**
         * Extra, operator-specific stats attached to this status, or empty when there are none.
         */
        public List<Operator.Status.ExtraStatus> extraStatuses() {
            return extraStatuses;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }

        /**
         * Render the body of the object for this status. Protected so subclasses
         * can call it to render the "default" body.
         */
        protected final XContentBuilder innerToXContent(XContentBuilder builder) throws IOException {
            builder.field("process_nanos", processNanos);
            if (builder.humanReadable()) {
                builder.field("process_time", TimeValue.timeValueNanos(processNanos));
            }
            builder.field("pages_processed", pagesProcessed);
            builder.field("rows_received", rowsReceived);
            builder.field("rows_emitted", rowsEmitted);
            return builder;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Status status = (Status) o;
            return processNanos == status.processNanos
                && pagesProcessed == status.pagesProcessed
                && rowsReceived == status.rowsReceived
                && rowsEmitted == status.rowsEmitted
                && extraStatuses.equals(status.extraStatuses);
        }

        @Override
        public int hashCode() {
            return Objects.hash(processNanos, pagesProcessed, rowsReceived, rowsEmitted, extraStatuses);
        }

        @Override
        public String toString() {
            return Strings.toString(this);
        }

        @Override
        public TransportVersion getMinimalSupportedVersion() {
            return TransportVersion.minimumCompatible();
        }
    }
}
