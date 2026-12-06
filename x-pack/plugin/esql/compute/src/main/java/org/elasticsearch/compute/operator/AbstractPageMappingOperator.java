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
import java.util.Arrays;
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
            return builder.endObject();
        })
            .required("process_nanos", ProfileSchema.integer())
            .optional("process_time", ProfileSchema.string())
            .required("pages_processed", ProfileSchema.integer())
            .required("rows_received", ProfileSchema.integer())
            .required("rows_emitted", ProfileSchema.integer())
            .optional("process_nanos_per_evaluator", ProfileSchema.array(ProfileSchema.integer()))
            .build();

        private static final TransportVersion ESQL_EVAL_OPERATOR_PER_EVALUATOR_NANOS = TransportVersion.fromName(
            "esql_eval_operator_per_evaluator_nanos"
        );

        private final long processNanos;
        private final int pagesProcessed;
        private final long rowsReceived;
        private final long rowsEmitted;
        /**
         * Per-evaluator {@code process} nanoseconds, or {@code null} when not broken down. Only
         * {@link EvalOperator} populates this, and only for a batch of more than one evaluator, so the profile can
         * show which evaluator of a wide {@code EVAL} is slow; it is {@code null} for every other page-mapping
         * operator and for single-evaluator {@code EVAL}s. Bounded by {@code EvalOperator.MAX_DESCRIBED_EVALUATORS}
         * so a thousands-wide {@code EVAL} does not add thousands of longs to every status update, and its entries
         * line up with the evaluators named in the operator description.
         */
        private final long[] processNanosPerEvaluator;

        public Status(long processNanos, int pagesProcessed, long rowsReceived, long rowsEmitted) {
            this(processNanos, pagesProcessed, rowsReceived, rowsEmitted, null);
        }

        public Status(long processNanos, int pagesProcessed, long rowsReceived, long rowsEmitted, long[] processNanosPerEvaluator) {
            this.processNanos = processNanos;
            this.pagesProcessed = pagesProcessed;
            this.rowsReceived = rowsReceived;
            this.rowsEmitted = rowsEmitted;
            this.processNanosPerEvaluator = processNanosPerEvaluator;
        }

        public Status(StreamInput in) throws IOException {
            processNanos = in.readVLong();
            pagesProcessed = in.readVInt();
            rowsReceived = in.readVLong();
            rowsEmitted = in.readVLong();
            if (in.getTransportVersion().supports(ESQL_EVAL_OPERATOR_PER_EVALUATOR_NANOS)) {
                processNanosPerEvaluator = in.readBoolean() ? in.readVLongArray() : null;
            } else {
                processNanosPerEvaluator = null;
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(processNanos);
            out.writeVInt(pagesProcessed);
            out.writeVLong(rowsReceived);
            out.writeVLong(rowsEmitted);
            if (out.getTransportVersion().supports(ESQL_EVAL_OPERATOR_PER_EVALUATOR_NANOS)) {
                if (processNanosPerEvaluator == null) {
                    out.writeBoolean(false);
                } else {
                    out.writeBoolean(true);
                    out.writeVLongArray(processNanosPerEvaluator);
                }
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
         * Per-evaluator {@code process} nanoseconds, or {@code null} when this status does not break the timing
         * down (every operator other than a multi-evaluator {@link EvalOperator}).
         */
        public long[] processNanosPerEvaluator() {
            return processNanosPerEvaluator;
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
            if (processNanosPerEvaluator != null) {
                builder.startArray("process_nanos_per_evaluator");
                for (long nanos : processNanosPerEvaluator) {
                    builder.value(nanos);
                }
                builder.endArray();
            }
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
                && Arrays.equals(processNanosPerEvaluator, status.processNanosPerEvaluator);
        }

        @Override
        public int hashCode() {
            return Objects.hash(processNanos, pagesProcessed, rowsReceived, rowsEmitted, Arrays.hashCode(processNanosPerEvaluator));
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
