/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.EscfBulkWriter;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.MetadataIndexTemplateService;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.MapperException;
import org.elasticsearch.ingest.IngestService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Streams an {@code INTO} query's pages through one {@link EscfBulkWriter}. Each driver has
 * its own producer. The writer sends bulks of whole pages, bounded by the node's {@link EscfBulkService#defaultPolicy()}, except
 * that a page much larger than a normal one is added in ranges of about a normal page. It charges the query breaker and
 * coordinating indexing pressure. Rows are written with {@code create} unless
 * {@link IntoOptions#collisions()} is {@link IntoOptions.Collisions#REPLACE}, which overwrites the row with the same {@code _id} in the
 * shard that receives the write, so not one that custom routing put in another shard. A {@code _id} column sets each document's id
 * instead of being auto-generated in bulk indexing.
 * A row the destination refuses fails the run, unless {@link IntoOptions#keepGoing()} is set: then it is counted and the
 * run continues. A bulk request that fails as a whole always fails the run, as does a row whose failure is transient
 * (too many requests or service unavailable), because that row was not refused by the destination and dropping it would
 * silently lose data. A row whose {@code _id} already exists is handled by the {@linkplain IntoOptions#collisions() collisions
 * policy} and is never a refusal: {@code abort} fails the run, even when {@code keep_going} is set, {@code keep} leaves the
 * document and counts a version conflict, and {@code replace} overwrites it and counts an update.
 * An async {@code STOP} sends nothing more: the rows not sent yet are dropped, the bulks in flight settle, and the run reports
 * what they wrote.
 */
public final class IntoPageWriter {

    private static final int MAX_FAILURE_DETAIL_LENGTH = 1024;
    /**
     * Tells the user who hits a collision that the option exists, as they would not otherwise find out. Only for a standalone index:
     * the analyzer rejects both policies on a data stream, which also has collisions.
     */
    private static final String COLLISIONS_HINT = "; to handle documents that already exist, use \""
        + IntoOptions.Option.COLLISIONS.optionName()
        + "\": \""
        + IntoOptions.Collisions.KEEP.optionValue()
        + "\" or \""
        + IntoOptions.Option.COLLISIONS.optionName()
        + "\": \""
        + IntoOptions.Collisions.REPLACE.optionValue()
        + "\"";
    /** Added to the failure of a row that stayed rejected with 429 through the retries. */
    private static final String OVERLOADED_HINT = "; the destination stayed overloaded through the retries of the write";
    /** What is shown of the values of a multi-valued {@code _id}, which can be many and large, and is only there to point at the row. */
    private static final int MAX_ID_PREVIEW_BYTES = 256;
    private static final int MAX_ID_PREVIEW_VALUES = 10;
    private static final String EMPTY_ID_REASON = "if _id is specified it must not be empty";
    private static final String MULTI_VALUED_ID_MESSAGE = "INTO [{}] failed: [{}] must be single-valued, found [{}]";

    /** Holds the query-scoped configuration, counters, and failure state across drivers for one {@code INTO} run. */
    public static final class Factory {
        public enum Indexing {
            /** Sends incoming pages to the destination as ESCF batches. */
            INDEX,
            /** Releases incoming pages without writing anything. */
            DISCARD
        }

        private final String destination;
        private final List<String> columns;
        private final List<DataType> types;
        private final IntoOptions options;
        private final boolean writesToDataStream;
        @Nullable
        private final EscfBulkWriter writer;
        /** The size of a normal page, which a page much larger than it is split to. */
        private final long pageBytes;
        /** Position of the {@code _id} column in {@link #columns}, or {@code -1} when the destination assigns every id. */
        private final int idColumnPosition;
        /**
         * For each of {@link #columns}, the field of an object-valued type of the destination that the column is a key of, see
         * {@link IntoDestinationMapping#objectValuedFieldsOf}, or {@code null} when no column is.
         */
        @Nullable
        private final String[] objectFields;
        private final DocWriteRequest.OpType opType;
        private final IntoOptions.Collisions collisions;
        private final AtomicLong total = new AtomicLong();
        private final AtomicLong created = new AtomicLong();
        private final AtomicLong failures = new AtomicLong();
        // The reasons for the first refusals. Every access synchronizes on this list, because bulks are acknowledged on several threads.
        private final List<String> failureDetails = new ArrayList<>(IntoStats.MAX_FAILURE_DETAILS);
        private final AtomicLong updated = new AtomicLong();
        private final AtomicLong versionConflicts = new AtomicLong();
        private final AtomicReference<Exception> failure = new AtomicReference<>();
        private final AtomicInteger openProducers = new AtomicInteger();
        private final List<IntoPageWriter> drivers = new CopyOnWriteArrayList<>();
        private volatile boolean settled;

        public static Factory createFactory(
            EscfBulkService bulks,
            Client client,
            CircuitBreaker breaker,
            String destination,
            List<Attribute> output,
            Indexing indexing,
            IntoOptions options,
            boolean writesToDataStream,
            long pageBytes
        ) {
            return createFactory(bulks, client, breaker, destination, output, indexing, options, writesToDataStream, pageBytes, null);
        }

        /**
         * As {@link #createFactory(EscfBulkService, Client, CircuitBreaker, String, List, Indexing, IntoOptions, boolean, long)}, for a
         * destination with the mapping {@code destinationMapping}, which is {@code null} when it is not known, as it is for one that
         * does not exist yet. The columns that are keys of a field of an object-valued type of the destination are written as the
         * object of that field.
         */
        public static Factory createFactory(
            EscfBulkService bulks,
            Client client,
            CircuitBreaker breaker,
            String destination,
            List<Attribute> output,
            Indexing indexing,
            IntoOptions options,
            boolean writesToDataStream,
            long pageBytes,
            @Nullable IntoDestinationMapping destinationMapping
        ) {
            List<String> columns = Expressions.names(output);
            return new Factory(
                bulks,
                client,
                breaker,
                destination,
                columns,
                output.stream().map(Attribute::dataType).toList(),
                indexing,
                options,
                writesToDataStream,
                pageBytes,
                destinationMapping == null ? null : objectFields(destinationMapping, columns)
            );
        }

        @Nullable
        private static String[] objectFields(IntoDestinationMapping destinationMapping, List<String> columns) {
            String[] fields = destinationMapping.objectValuedFieldsOf(columns);
            return Arrays.stream(fields).anyMatch(Objects::nonNull) ? fields : null;
        }

        private Factory(
            EscfBulkService bulks,
            Client client,
            CircuitBreaker breaker,
            String destination,
            List<String> columns,
            List<DataType> types,
            Indexing indexing,
            IntoOptions options,
            boolean writesToDataStream,
            long pageBytes,
            @Nullable String[] objectFields
        ) {
            this.destination = destination;
            this.columns = columns;
            this.types = types;
            this.options = options;
            this.writesToDataStream = writesToDataStream;
            this.idColumnPosition = columns.indexOf(IdFieldMapper.NAME);
            this.objectFields = objectFields;
            this.collisions = options.collisions();
            this.opType = collisions.opType();
            this.pageBytes = pageBytes;
            this.writer = indexing == Indexing.INDEX
                ? bulks.newWriter(
                    client,
                    breaker,
                    destination,
                    false,
                    bulks.defaultPolicy().alignedToPages(pageBytes),
                    this::onResponse,
                    this::onCapacity
                )
                : null;
        }

        String destination() {
            return destination;
        }

        long pageBytes() {
            return pageBytes;
        }

        public IntoPageWriter create(DriverContext driverContext) {
            openProducers.incrementAndGet();
            IntoPageWriter pageWriter = new IntoPageWriter(
                this,
                writer == null ? null : writer.newProducer(),
                Objects.requireNonNull(driverContext),
                drivers.isEmpty()
            );
            drivers.add(pageWriter);
            return pageWriter;
        }

        private Exception onResponse(BulkResponse response) {
            long createdItems = 0;
            long updatedItems = 0;
            long conflictingItems = 0;
            long refusedItems = 0;
            for (BulkItemResponse item : response) {
                if (item.isFailed()) {
                    BulkItemResponse.Failure refused = item.getFailure();
                    if (refused.getStatus() == RestStatus.CONFLICT && collisions == IntoOptions.Collisions.KEEP) {
                        conflictingItems++;
                        continue;
                    }
                    if (options.keepGoing() && isRefusal(refused)) {
                        recordRefusal(refused);
                        refusedItems++;
                        continue;
                    }
                    Exception cause = refused.getCause();
                    boolean hint = refused.getStatus() == RestStatus.CONFLICT
                        && collisions == IntoOptions.Collisions.ABORT
                        && writesToDataStream == false;
                    ElasticsearchStatusException failed = new ElasticsearchStatusException(
                        "INTO [{}] failed: {}{}",
                        refused.getStatus(),
                        cause,
                        destination,
                        cause.getMessage(),
                        hint ? COLLISIONS_HINT : refused.getStatus() == RestStatus.TOO_MANY_REQUESTS ? OVERLOADED_HINT : ""
                    );
                    failure.compareAndSet(null, failed);
                    return failed;
                }
                DocWriteResponse.Result result = item.getResponse().getResult();
                switch (result) {
                    case CREATED -> createdItems++;
                    case UPDATED -> updatedItems++;
                    case DELETED, NOT_FOUND, NOOP -> throw new IllegalStateException("unexpected bulk item result [" + result + "]");
                }
            }
            total.addAndGet(response.getItems().length);
            created.addAndGet(createdItems);
            updated.addAndGet(updatedItems);
            versionConflicts.addAndGet(conflictingItems);
            failures.addAndGet(refusedItems);
            return null;
        }

        /**
         * A row is refused when the destination does not accept the row itself: a 400, such as a field that its mapping rejects, or a
         * {@link MapperException}, which has no status of its own and so is reported as a 500. Any other status is about the caller,
         * the destination or the cluster, so it fails the query instead of being counted as a refusal.
         */
        private static boolean isRefusal(BulkItemResponse.Failure failure) {
            // The mapping update can be handled by another node, which wraps the rejection in a transport exception
            return failure.getStatus() == RestStatus.BAD_REQUEST
                || ExceptionsHelper.unwrapCause(failure.getCause()) instanceof MapperException;
        }

        private void recordRefusal(BulkItemResponse.Failure refusal) {
            // Without the transport exception around it, which names a node that the caller has no business with
            Throwable cause = ExceptionsHelper.unwrapCause(refusal.getCause());
            String reason = Objects.requireNonNullElse(cause.getMessage(), cause.getClass().getSimpleName());
            recordFailureDetail(refusal.getStatus(), reason);
        }

        /**
         * Counts rows that were refused before they were sent, because the destination would have refused the whole bulk that carried
         * them, not only them.
         */
        private void recordUnsentRefusals(long refused, List<String> reasons) {
            total.addAndGet(refused);
            failures.addAndGet(refused);
            for (String reason : reasons) {
                recordFailureDetail(RestStatus.BAD_REQUEST, reason);
            }
        }

        private void recordFailureDetail(RestStatus status, String reason) {
            synchronized (failureDetails) {
                if (failureDetails.size() < IntoStats.MAX_FAILURE_DETAILS) {
                    String detail = "[" + status.getStatus() + "] " + reason;
                    failureDetails.add(Strings.cleanTruncate(detail, MAX_FAILURE_DETAIL_LENGTH));
                }
            }
        }

        private Exception recordWriterFailure(Exception failed) {
            // A missing destination is wrapped so DataNodeRequestSender does not take it for a missing source shard and retry that
            boolean destinationUnavailable = TransportActions.isShardNotAvailableException(failed);
            failure.compareAndSet(
                null,
                destinationUnavailable
                    ? new ElasticsearchStatusException(
                        "INTO [{}] failed: {}",
                        ExceptionsHelper.status(failed),
                        failed,
                        destination,
                        failed.getMessage()
                    )
                    : failed
            );
            return failure.get();
        }

        private void onCapacity() {
            for (IntoPageWriter pageWriter : drivers) {
                pageWriter.wake();
            }
        }

        private void producerClosed() {
            if (openProducers.decrementAndGet() == 0) {
                writer.finish(ActionListener.wrap(ignored -> settled(null), this::settled));
            }
        }

        private void settled(Exception failed) {
            if (failed != null) {
                recordWriterFailure(failed);
            }
            settled = true;
            for (IntoPageWriter pageWriter : drivers) {
                pageWriter.settled();
            }
        }

        IntoStats stats() {
            synchronized (failureDetails) {
                return IntoStats.builder()
                    .total(total.get())
                    .created(created.get())
                    .updated(updated.get())
                    .versionConflicts(versionConflicts.get())
                    .failures(failures.get())
                    .failureDetails(failureDetails)
                    .build();
            }
        }

        /** Returns the first bulk or item failure recorded by this run, or {@code null} if every write succeeded. */
        @Nullable
        public Exception failure() {
            return failure.get();
        }

        /**
         * Fails the query when {@code target} cannot be written as a pre-built ESCF batch. Checked on the coordinator before the
         * query is dispatched, and again where a node plans the write, since the destination can change in between.
         */
        public static void requireBatchDestination(boolean batchIndexingSupported, ProjectMetadata project, String target) {
            // The coordinator authorizes the caller's write access to the destination before it calls this (IntoDestinationAuthorizer).
            requireBatchIndexing(batchIndexingSupported, target);
            requireEligibleDestination(project, target);
        }

        /**
         * The check a node runs when it plans the write, after the coordinator has authorized the caller and checked the destination, so
         * a failure here means the destination changed since. As with a bulk, which resolves templates once and does not derive them
         * again on a later hop, the node does not say why: the caller was not authorized for what a template would describe. That does
         * not hold for batch indexing, which is not about the destination, so its failure stays as it is.
         */
        public static void requireBatchDestinationUnchanged(boolean batchIndexingSupported, ProjectMetadata project, String target) {
            requireBatchIndexing(batchIndexingSupported, target);
            try {
                requireEligibleDestination(project, target);
            } catch (ElasticsearchStatusException e) {
                throw new ElasticsearchStatusException("INTO [{}] can no longer write to the destination", RestStatus.CONFLICT, target);
            }
        }

        private static void requireBatchIndexing(boolean batchIndexingSupported, String target) {
            if (batchIndexingSupported == false) {
                throw rejection("INTO [%s] requires batch indexing", target);
            }
        }

        private static void requireEligibleDestination(ProjectMetadata project, String target) {
            if (hasPipeline(project, target)) {
                throw rejection("INTO [%s] does not support ingest pipelines", target);
            }
            if (routesFromSource(project, target)) {
                throw rejection("INTO [%s] does not support indices that route from _source", target);
            }
        }

        private static boolean hasPipeline(ProjectMetadata project, String target) {
            IndexRequest probe = new IndexRequest(target);
            IngestService.setPipelineOnRequest(probe, IngestService.resolvePipelines(probe, probe, project, System.currentTimeMillis()));
            return IngestService.hasPipeline(probe);
        }

        private static ElasticsearchStatusException rejection(String format, Object... args) {
            return new ElasticsearchStatusException(Strings.format(format, args), RestStatus.BAD_REQUEST);
        }

        private static boolean routesFromSource(ProjectMetadata project, String target) {
            IndexAbstraction abstraction = project.getIndicesLookup().get(target);
            if (abstraction == null) {
                // Any matching template can create the index with source routing. Applying the template
                // is what resolves that routing, so a match is rejected.
                // TODO: the design allows a destination that a composable template matches, which the first bulk creates. Resolve the
                // template's routing and pipeline here instead of rejecting every match.
                return MetadataIndexTemplateService.findV2Template(project, target, false) != null
                    || MetadataIndexTemplateService.findV1Templates(project, target, Boolean.FALSE).isEmpty() == false;
            }
            Index writeIndex = abstraction.getWriteIndex();
            return writeIndex != null
                && IndexRouting.fromIndexMetadata(project.getIndexSafe(writeIndex)) instanceof IndexRouting.ExtractFromSource;
        }
    }

    private final Factory sink;
    @Nullable
    private final EscfBulkWriter.Producer producer;
    private final DriverContext driverContext;
    // The factory's counters are query-wide, so only one driver reports them; the merge step sums every driver's row.
    private final boolean reportsStats;

    // The page that is split to ranges of about the target size, and the position of its next range. The driver thread slices and
    // releases it, as the blocks belong to the driver's breaker, so the thread that wakes the writer only reads whether it is held.
    @Nullable
    private volatile Page splitting;
    private int nextPosition;
    private int rowsPerRange;

    // Set by finish(), which completes once the page being split has been added, as its rows are sent through the producer.
    private boolean finishing;
    private boolean finished;
    // Set by an async STOP, on the thread that stops the query, and read by the driver.
    private volatile boolean stopped;
    private boolean producerClosed;
    private final AtomicBoolean asyncAction = new AtomicBoolean();
    // null whenever no driver is blocked on this writer; allocated in isBlocked() and cleared in wake().
    @Nullable
    private SubscribableListener<Void> waiting;

    private IntoPageWriter(Factory sink, @Nullable EscfBulkWriter.Producer producer, DriverContext driverContext, boolean reportsStats) {
        this.sink = sink;
        this.producer = producer;
        this.driverContext = driverContext;
        this.reportsStats = reportsStats;
        if (producer == null) {
            // Nothing is written, so there is nothing to settle.
            producerClosed = true;
        } else {
            driverContext.addStopHook(this::stop);
        }
    }

    /**
     * An async {@code STOP}: nothing more is sent to the destination. The pages offered from now on are dropped, and so are the
     * rows that were taken but not sent yet, so that the query can answer as soon as the bulks already in flight settle, with the
     * statistics of the rows those wrote. What reaches this writer after a stop is also not what the query was asked to store,
     * such as an aggregation over the rows that were read by then.
     *
     * <p>A write that has taken all its pages counts as cut too while its bulks have not settled, as the caller has to wait for
     * their statistics.
     *
     * @return whether this cut a write that had not settled
     */
    private boolean stop() {
        synchronized (this) {
            if (stopped || (finished && sink.settled)) {
                return false;
            }
            stopped = true;
        }
        // The writer is shared by the drivers of the node, which are all stopped
        sink.writer.stop();
        wake();
        return true;
    }

    /** Whether an async {@code STOP} cut this write, which then has to be {@linkplain #finish() finished} without waiting for its input. */
    boolean stopped() {
        return stopped;
    }

    IntoStats stats() {
        return reportsStats ? sink.stats() : IntoStats.EMPTY;
    }

    /** Returns the first bulk or item failure recorded by this run, or {@code null} if every write succeeded. */
    @Nullable
    Exception failure() {
        return sink.failure();
    }

    public void consume(Page page) {
        boolean held = false;
        try {
            if (producer != null && stopped == false && page.getPositionCount() > 0 && sink.failure.get() == null) {
                int rows = rowsPerRange(page);
                if (rows < page.getPositionCount()) {
                    held = true;
                    split(page, rows);
                } else {
                    add(page);
                }
            }
        } finally {
            if (held == false) {
                page.releaseBlocks();
            }
        }
    }

    /**
     * How many rows of {@code page} make about a normal page, at least one, or all of them for a page that is not much larger than
     * that, which is not split. The size of a row is the average of the page's, so uneven rows overshoot.
     */
    private int rowsPerRange(Page page) {
        long bytes = page.ramBytesUsedByBlocks();
        if (bytes <= 2 * sink.pageBytes) {
            return page.getPositionCount();
        }
        return (int) Math.clamp((double) sink.pageBytes * page.getPositionCount() / bytes, 1, page.getPositionCount());
    }

    private void add(Page page) {
        int[] rows = rowsWithValidIds(page);
        if (rows == null || rows.length > 0) {
            if (asyncAction.compareAndSet(false, true)) {
                driverContext.addAsyncAction();
            }
            producer.add(
                new PageRows(page, sink.columns, sink.objectFields, sink.types, sink.destination, sink.idColumnPosition, sink.opType, rows),
                false
            );
            Exception failed = sink.writer.failure();
            if (failed != null) {
                throw ExceptionsHelper.convertToRuntime(sink.recordWriterFailure(failed));
            }
        }
    }

    /**
     * Holds {@code page} and adds its ranges while the producer has capacity, so that a large page does not queue all its rows ahead
     * of the bulks in flight. The driver goes on with the rest when {@link #isBlocked()} is done.
     */
    private void split(Page page, int rows) {
        assert splitting == null : "a page is held already";
        splitting = page;
        nextPosition = 0;
        rowsPerRange = rows;
        addRanges();
    }

    private void addRanges() {
        try {
            while (splitting != null) {
                if (stopped || sink.failure.get() != null) {
                    releaseSplitting();
                } else if (producer.hasCapacity()) {
                    addNextRange();
                } else {
                    return;
                }
            }
        } catch (RuntimeException e) {
            releaseSplitting();
            throw e;
        }
    }

    private void addNextRange() {
        Page page = splitting;
        int end = Math.min(page.getPositionCount(), nextPosition + rowsPerRange);
        Page range = page.slice(nextPosition, end);
        nextPosition = end;
        try {
            add(range);
        } finally {
            range.releaseBlocks();
        }
        if (nextPosition == page.getPositionCount()) {
            releaseSplitting();
        }
    }

    private void releaseSplitting() {
        Page page = splitting;
        if (page != null) {
            splitting = null;
            page.releaseBlocks();
        }
    }

    /**
     * The positions of the rows of {@code page} whose {@code _id} the destination can take, or {@code null} when every row has one.
     * The bulk fails as a whole, or reports the same failure against all its rows, for an {@code _id} that is empty or too long, and
     * a row with several ids can never be written, so the valid rows next to them would be lost with them. A row like that fails
     * the run, as soon as it is found, or, under {@code keep_going}, is counted as refused and left out, as it would be if the
     * destination had refused it alone.
     */
    @Nullable
    private int[] rowsWithValidIds(Page page) {
        if (sink.idColumnPosition < 0) {
            return null;
        }
        BytesRefBlock ids = page.getBlock(sink.idColumnPosition);
        int[] valid = new int[page.getPositionCount()];
        int validCount = 0;
        long refused = 0;
        // Only the details that the stats can hold, as every refusal is counted but only a sample of them is reported
        List<String> reasons = new ArrayList<>();
        BytesRef scratch = new BytesRef();
        for (int row = 0; row < page.getPositionCount(); row++) {
            IdProblem problem = idProblem(ids, row, scratch);
            if (problem == null) {
                valid[validCount++] = row;
                continue;
            }
            if (sink.options.keepGoing() == false) {
                // Fails every driver of the run, not just this one, so that a row that can never be written does not keep the others
                // sending
                var failed = problem == IdProblem.MULTI_VALUED
                    ? new ElasticsearchStatusException(
                        MULTI_VALUED_ID_MESSAGE,
                        RestStatus.BAD_REQUEST,
                        sink.destination,
                        IdFieldMapper.NAME,
                        idValues(ids, row, scratch)
                    )
                    : new ElasticsearchStatusException(
                        "INTO [{}] failed: {}",
                        RestStatus.BAD_REQUEST,
                        sink.destination,
                        problem.reason(ids, row, scratch)
                    );
                sink.failure.compareAndSet(null, failed);
                throw failed;
            }
            refused++;
            if (reasons.size() < IntoStats.MAX_FAILURE_DETAILS) {
                reasons.add(problem.reason(ids, row, scratch));
            }
        }
        if (refused == 0) {
            return null;
        }
        sink.recordUnsentRefusals(refused, reasons);
        return Arrays.copyOf(valid, validCount);
    }

    /** Why the destination cannot take a row's {@code _id}, or {@code null} if it can. A row without one has it assigned. */
    @Nullable
    private static IdProblem idProblem(BytesRefBlock ids, int row, BytesRef scratch) {
        if (ids.isNull(row)) {
            return null;
        }
        if (ids.getValueCount(row) > 1) {
            return IdProblem.MULTI_VALUED;
        }
        int length = ids.getBytesRef(ids.getFirstValueIndex(row), scratch).length;
        if (length == 0) {
            return IdProblem.EMPTY;
        }
        return length > IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES ? IdProblem.TOO_LONG : null;
    }

    private enum IdProblem {
        EMPTY,
        TOO_LONG,
        MULTI_VALUED;

        /** Why the destination cannot take the {@code _id} of row {@code row}, which has this problem. */
        String reason(BytesRefBlock ids, int row, BytesRef scratch) {
            return switch (this) {
                case EMPTY -> EMPTY_ID_REASON;
                case TOO_LONG -> "_id is too long, must be no longer than "
                    + IndexRequest.MAX_DOCUMENT_ID_LENGTH_IN_BYTES
                    + " bytes but was: "
                    + ids.getBytesRef(ids.getFirstValueIndex(row), scratch).length;
                case MULTI_VALUED -> "[" + IdFieldMapper.NAME + "] must be single-valued, found " + idValues(ids, row, scratch);
            };
        }
    }

    /**
     * A preview of the values of a multi-valued {@code _id}: the first of them, up to a number and a size, and how many more there
     * are. A value is cut at the start of a character, so that the preview has no character that is not in the {@code _id}.
     */
    private static List<String> idValues(BytesRefBlock ids, int row, BytesRef scratch) {
        int start = ids.getFirstValueIndex(row);
        int count = ids.getValueCount(row);
        List<String> values = new ArrayList<>();
        int remaining = MAX_ID_PREVIEW_BYTES;
        for (int i = 0; i < count; i++) {
            if (remaining <= 0 || i == MAX_ID_PREVIEW_VALUES) {
                values.add("... " + (count - i) + " more");
                break;
            }
            BytesRef value = ids.getBytesRef(start + i, scratch);
            int shown = Math.min(value.length, remaining);
            // A byte of the form 10xxxxxx continues a character, so the cut is inside one: back up to where it starts
            while (shown > 0 && shown < value.length && (value.bytes[value.offset + shown] & 0xC0) == 0x80) {
                shown--;
            }
            values.add(new String(value.bytes, value.offset, shown, StandardCharsets.UTF_8) + (shown < value.length ? "..." : ""));
            remaining -= shown;
        }
        return values;
    }

    public void finish() {
        finishing = true;
        advance();
    }

    /** Adds the ranges of the held page that the producer has room for, and finishes once it has none. Runs on the driver thread. */
    private void advance() {
        addRanges();
        if (finishing && splitting == null) {
            closeProducer();
            synchronized (this) {
                finished = true;
            }
        }
    }

    public void close() {
        releaseSplitting();
        // finish() keeps the async action until the bulks settle. A failure never calls finish().
        if (producerClosed == false) {
            // Closing without finish() means the driver failed or was cancelled, so drop the rows not sent yet instead of
            // letting the producer hand its open batch to the writer to be flushed.
            sink.writer.close();
            closeProducer();
            releaseAsyncAction();
        } else if (producer != null && sink.settled == false) {
            // closed before its bulks settled: the query failed or was cancelled, so drop what waits for a retry
            sink.writer.close();
        }
    }

    private void closeProducer() {
        synchronized (this) {
            if (producerClosed) {
                return;
            }
            producerClosed = true;
        }
        producer.close();
        sink.producerClosed();
    }

    private void settled() {
        releaseAsyncAction();
        wake();
    }

    private void releaseAsyncAction() {
        if (asyncAction.compareAndSet(true, false)) {
            driverContext.removeAsyncAction();
        }
    }

    private void wake() {
        SubscribableListener<Void> release = null;
        synchronized (this) {
            if (mayContinue()) {
                release = waiting;
                waiting = null;
            }
        }
        if (release != null) {
            release.onResponse(null);
        }
    }

    /** Continues the held page, so it runs on the driver thread. It is blocked until the page is added and the writer may go on. */
    public IsBlockedResult isBlocked() {
        while (true) {
            advance();
            synchronized (this) {
                boolean ready = mayContinue();
                if (ready && splitting != null) {
                    // the capacity came back after the ranges were added
                    continue;
                }
                if (ready) {
                    return Operator.NOT_BLOCKED;
                }
                if (waiting == null) {
                    waiting = new SubscribableListener<>();
                }
                return new IsBlockedResult(waiting, "INTO " + sink.destination);
            }
        }
    }

    private boolean mayContinue() {
        if (Thread.holdsLock(this) == false) {
            throw new IllegalStateException("mayContinue() must be called while holding this monitor");
        }
        if (producer == null) {
            return true;
        }
        if (splitting != null) {
            return stopped || sink.failure.get() != null || producer.hasCapacity();
        }
        return finished ? sink.settled : stopped || producer.hasCapacity();
    }

    public synchronized boolean isFinished() {
        return finished && (producer == null || sink.settled);
    }

    private record PageRows(
        Page page,
        List<String> columns,
        @Nullable String[] objectFields,
        List<DataType> types,
        String destination,
        int idColumnPosition,
        DocWriteRequest.OpType opType,
        @Nullable int[] rows
    ) implements EscfBulkWriter.Rows {
        /** {@code rows} are the positions of the rows of {@code page} to write, or {@code null} for all of them. */
        @Override
        public int count() {
            return rows == null ? page.getPositionCount() : rows.length;
        }

        @Override
        public void append(EscfBulkWriter.Batch batch) {
            PageToEscfBatch.append(batch.byColumn(), page, columns, types, idColumnPosition, rows, objectFields);
        }

        @Override
        public IndexRequest request(int row) {
            return new IndexRequest(destination).id(documentId(rows == null ? row : rows[row])).opType(opType);
        }

        /** The {@code _id} value of {@code row}, or {@code null} when the destination assigns the id. */
        @Nullable
        private String documentId(int row) {
            if (idColumnPosition < 0) {
                return null;
            }
            Block ids = page.getBlock(idColumnPosition);
            if (ids.isNull(row)) {
                return null;
            }
            BytesRefBlock block = (BytesRefBlock) ids;
            return block.getBytesRef(block.getFirstValueIndex(row), new BytesRef()).utf8ToString();
        }
    }
}
