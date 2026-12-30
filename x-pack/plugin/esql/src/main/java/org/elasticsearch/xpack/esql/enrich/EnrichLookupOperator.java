/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.enrich;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.AsyncOperator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.ProfileSchema;
import org.elasticsearch.compute.operator.lookup.EnrichQuerySourceOperator;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicLong;

public final class EnrichLookupOperator extends AsyncOperator<Page> {
    private final EnrichLookupService enrichLookupService;
    private final String sessionId;
    private final CancellableTask parentTask;
    private final int inputChannel;
    private final DataType inputDataType;
    private final String enrichIndex;
    private final String matchType;
    private final String matchField;
    private final List<NamedExpression> enrichFields;
    private final Source source;
    private long totalTerms = 0L;
    private final AtomicLong totalBytesRead = new AtomicLong();

    public record Factory(
        String sessionId,
        CancellableTask parentTask,
        int maxOutstandingRequests,
        int inputChannel,
        EnrichLookupService enrichLookupService,
        DataType inputDataType,
        String enrichIndex,
        String matchType,
        String matchField,
        List<NamedExpression> enrichFields,
        Source source
    ) implements OperatorFactory {
        @Override
        public String describe() {
            return "EnrichOperator[index="
                + enrichIndex
                + " match_field="
                + matchField
                + " enrich_fields="
                + enrichFields
                + " inputChannel="
                + inputChannel
                + "]";
        }

        @Override
        public Operator get(DriverContext driverContext) {
            return new EnrichLookupOperator(
                sessionId,
                driverContext,
                parentTask,
                maxOutstandingRequests,
                inputChannel,
                enrichLookupService,
                inputDataType,
                enrichIndex,
                matchType,
                matchField,
                enrichFields,
                source
            );
        }
    }

    public EnrichLookupOperator(
        String sessionId,
        DriverContext driverContext,
        CancellableTask parentTask,
        int maxOutstandingRequests,
        int inputChannel,
        EnrichLookupService enrichLookupService,
        DataType inputDataType,
        String enrichIndex,
        String matchType,
        String matchField,
        List<NamedExpression> enrichFields,
        Source source
    ) {
        super(driverContext, enrichLookupService.getThreadContext(), maxOutstandingRequests);
        this.sessionId = sessionId;
        this.parentTask = parentTask;
        this.inputChannel = inputChannel;
        this.enrichLookupService = enrichLookupService;
        this.inputDataType = inputDataType;
        this.enrichIndex = enrichIndex;
        this.matchType = matchType;
        this.matchField = matchField;
        this.enrichFields = enrichFields;
        this.source = source;
    }

    @Override
    protected void performAsync(Page inputPage, ActionListener<Page> listener) {
        final Block inputBlock = inputPage.getBlock(inputChannel);
        totalTerms += inputBlock.getTotalValueCount();
        EnrichLookupService.Request request = new EnrichLookupService.Request(
            sessionId,
            enrichIndex,
            inputDataType,
            matchType,
            matchField,
            new Page(inputBlock),
            enrichFields,
            source
        );
        CheckedFunction<AbstractLookupService.LookupResponse, Page, Exception> handleResponse = response -> {
            totalBytesRead.addAndGet(response.bytesRead());
            // Bill the thread CPU time of the (possibly remote) lookup driver to this driver.
            driverContext().addRemoteCpuNanos(response.cpuNanos());
            // Replay warnings accumulated by the (possibly remote) lookup driver into this driver.
            for (String warning : response.warnings()) {
                driverContext().addWarning(warning);
            }
            List<Page> pages = response.takePages();
            if (pages.size() != 1) {
                throw new UnsupportedOperationException("ENRICH should only return a single page");
            }
            return inputPage.appendPage(pages.getFirst());
        };
        enrichLookupService.lookupAsync(request, parentTask, listener.map(handleResponse));
    }

    @Override
    public Page getOutput() {
        return fetchFromBuffer();
    }

    @Override
    protected void releaseFetchedOnAnyThread(Page page) {
        releasePageOnAnyThread(page);
    }

    @Override
    public String toString() {
        return "EnrichOperator[index="
            + enrichIndex
            + " input_type="
            + inputDataType
            + " match_field="
            + matchField
            + " enrich_fields="
            + enrichFields
            + " inputChannel="
            + inputChannel
            + "]";
    }

    @Override
    protected void doClose() {
        // TODO: Maybe create a sub-task as the parent task of all the lookup tasks
        // then cancel it when this operator terminates early (e.g., have enough result).
    }

    @Override
    protected Operator.Status status(long receivedPages, long completedPages, long processNanos) {
        return new EnrichLookupOperator.Status(receivedPages, completedPages, processNanos, totalTerms, totalBytesRead.get());
    }

    public static class Status extends AsyncOperator.Status {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "enrich",
            Status::new
        );

        public static final ProfileSchema<Status> PROFILE_SCHEMA = ProfileSchema.of(Status.class, Status::toXContent)
            .required("process_nanos", ProfileSchema.integer())
            .optional("process_time", ProfileSchema.string())
            .required("pages_received", ProfileSchema.integer())
            .required("pages_completed", ProfileSchema.integer())
            .required("total_terms", ProfileSchema.integer())
            .required("bytes_read", ProfileSchema.integer())
            .build();

        final long totalTerms;
        final long bytesRead;

        Status(long receivedPages, long completedPages, long processNanos, long totalTerms, long bytesRead) {
            super(receivedPages, completedPages, processNanos);
            this.totalTerms = totalTerms;
            this.bytesRead = bytesRead;
        }

        Status(StreamInput in) throws IOException {
            super(in);
            this.totalTerms = in.readVLong();
            this.bytesRead = in.getTransportVersion().supports(EnrichQuerySourceOperator.Status.ESQL_ENRICH_BYTES_READ)
                ? in.readVLong()
                : 0L;
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            super.writeTo(out);
            out.writeVLong(totalTerms);
            if (out.getTransportVersion().supports(EnrichQuerySourceOperator.Status.ESQL_ENRICH_BYTES_READ)) {
                out.writeVLong(bytesRead);
            }
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        @Override
        public long bytesRead() {
            return bytesRead;
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }

        private static XContentBuilder toXContent(XContentBuilder builder, Status status, Params params) throws IOException {
            builder.startObject();
            status.innerToXContent(builder);
            builder.field("total_terms", status.totalTerms);
            builder.field("bytes_read", status.bytesRead);
            return builder.endObject();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass() || super.equals(o) == false) {
                return false;
            }
            Status status = (Status) o;
            return totalTerms == status.totalTerms && bytesRead == status.bytesRead;
        }

        @Override
        public int hashCode() {
            return Objects.hash(super.hashCode(), totalTerms, bytesRead);
        }
    }
}
