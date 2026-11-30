/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.into;

import org.elasticsearch.ElasticsearchStatusException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.bulk.EscfBulkService;
import org.elasticsearch.action.bulk.EscfBulkWriter;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.TransportActions;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.IndexAbstraction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MetadataIndexTemplateService;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.routing.IndexRouting;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.mapper.MapperException;
import org.elasticsearch.ingest.IngestService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Streams an {@code INTO} query's pages through one {@link EscfBulkWriter}. Each driver has
 * its own producer. The writer bounds the bulks in flight with the node's {@link EscfBulkService#defaultPolicy()} and
 * charges the query breaker and coordinating indexing pressure.
 * A row the destination refuses fails the run, unless {@link IntoOptions#keepGoing()} is set: then it is counted and the
 * run continues. A bulk request that fails as a whole always fails the run, as does a row whose failure is transient
 * (too many requests or service unavailable), because that row was not refused by the destination and dropping it would
 * silently lose data.
 */
public final class IntoPageWriter {

    private static final int MAX_FAILURE_DETAIL_LENGTH = 1024;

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
        @Nullable
        private final EscfBulkWriter writer;
        private final AtomicLong total = new AtomicLong();
        private final AtomicLong created = new AtomicLong();
        private final AtomicLong failures = new AtomicLong();
        // The reasons for the first refusals. Every access synchronizes on this list, because bulks are acknowledged on several threads.
        private final List<String> failureDetails = new ArrayList<>(IntoStats.MAX_FAILURE_DETAILS);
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
            IntoOptions options
        ) {
            return new Factory(
                bulks,
                client,
                breaker,
                destination,
                Expressions.names(output),
                output.stream().map(Attribute::dataType).toList(),
                indexing,
                options
            );
        }

        private Factory(
            EscfBulkService bulks,
            Client client,
            CircuitBreaker breaker,
            String destination,
            List<String> columns,
            List<DataType> types,
            Indexing indexing,
            IntoOptions options
        ) {
            this.destination = destination;
            this.columns = columns;
            this.types = types;
            this.options = options;
            this.writer = indexing == Indexing.INDEX
                ? bulks.newWriter(client, breaker, destination, bulks.defaultPolicy(), this::onResponse, this::onCapacity)
                : null;
        }

        String destination() {
            return destination;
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
            long refusedItems = 0;
            for (BulkItemResponse item : response) {
                if (item.isFailed() == false) {
                    createdItems++;
                } else if (options.keepGoing() && isRefusal(item.getFailure())) {
                    recordRefusal(item.getFailure());
                    refusedItems++;
                } else {
                    Exception cause = item.getFailure().getCause();
                    ElasticsearchStatusException failed = new ElasticsearchStatusException(
                        "INTO [{}] failed: {}",
                        item.getFailure().getStatus(),
                        cause,
                        destination,
                        cause.getMessage()
                    );
                    failure.compareAndSet(null, failed);
                    return failed;
                }
            }
            total.addAndGet(createdItems + refusedItems);
            created.addAndGet(createdItems);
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
            synchronized (failureDetails) {
                if (failureDetails.size() < IntoStats.MAX_FAILURE_DETAILS) {
                    // Without the transport exception around it, which names a node that the caller has no business with
                    Throwable cause = ExceptionsHelper.unwrapCause(refusal.getCause());
                    String reason = Objects.requireNonNullElse(cause.getMessage(), cause.getClass().getSimpleName());
                    String detail = "[" + refusal.getStatus().getStatus() + "] " + reason;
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
                return new IntoStats(total.get(), created.get(), failures.get(), failureDetails);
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
            // TODO: this does not notice a destination that was deleted since the coordinator checked it, which the first bulk then
            // creates again. A node cannot tell a deleted destination from a cluster state that it has not applied yet. Bulk needs an
            // option to fail instead of creating the index, see https://github.com/elastic/elasticsearch/issues/167559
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
                // The first bulk creates the destination from the template that matches it, which is the only thing that says how it
                // will route. A composable template takes precedence over legacy ones, as it does when the index is created.
                String template = MetadataIndexTemplateService.findV2Template(project, target, false);
                if (template != null) {
                    // TODO: the settings that the template resolves to are not all that the index gets. Setting providers add more when
                    // it is created, such as the routing path that a time series data stream falls back to when a dimension is mapped by
                    // a dynamic template. Planning accepts such a destination, and the first bulk fails with the error of the bulk.
                    // Resolve what the providers add here, or refuse it, instead.
                    return routesFromSource(IndexMetadata.builder(target).settings(createdBy(project, template)).build());
                }
                // Legacy templates are not resolved, so any match is refused.
                return MetadataIndexTemplateService.findV1Templates(project, target, Boolean.FALSE).isEmpty() == false;
            }
            Index writeIndex = abstraction.getWriteIndex();
            return writeIndex != null && routesFromSource(project.getIndexSafe(writeIndex));
        }

        /**
         * Whether the shard of a document is chosen from the fields of its source, which the batch cannot give the bulk. Time series
         * indices with dimensions are the exception: the bulk routes them on their dimensions, from the columns of the batch.
         */
        private static boolean routesFromSource(IndexMetadata index) {
            IndexRouting routing = IndexRouting.fromIndexMetadata(index);
            // TODO: indices that only have a routing path (ForRoutingPath) are refused here since the bulk has no batch routing for them
            // yet, it throws "Batch routing is not yet implemented for routing_path indices". Let them through once it does. That is every
            // time series index that is not in a data stream, which is never given dimensions, and a data stream with an explicit routing
            // path. Alternatively, write them with a bulk of plain documents, which routes from the source of each.
            return routing instanceof IndexRouting.ExtractFromSource
                && routing instanceof IndexRouting.ExtractFromSource.ForIndexDimensions == false;
        }

        /**
         * The settings a destination gets from {@code template}, completed with the ones that index creation always supplies, so that
         * they can be read as the metadata of the index that does not exist yet.
         */
        private static Settings createdBy(ProjectMetadata project, String template) {
            return Settings.builder()
                .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
                .put(MetadataIndexTemplateService.resolveSettings(project, template))
                .build();
        }
    }

    private final Factory sink;
    @Nullable
    private final EscfBulkWriter.Producer producer;
    private final DriverContext driverContext;
    // The factory's counters are query-wide, so only one driver reports them; the merge step sums every driver's row.
    private final boolean reportsStats;

    private boolean finished;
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
        }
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
        try {
            if (producer != null && page.getPositionCount() > 0 && sink.failure.get() == null) {
                if (asyncAction.compareAndSet(false, true)) {
                    driverContext.addAsyncAction();
                }
                producer.add(new PageRows(page, sink.columns, sink.types, sink.destination), false);
                Exception failed = sink.writer.failure();
                if (failed != null) {
                    throw ExceptionsHelper.convertToRuntime(sink.recordWriterFailure(failed));
                }
            }
        } finally {
            page.releaseBlocks();
        }
    }

    public void finish() {
        closeProducer();
        wake(() -> finished = true);
    }

    public void close() {
        // finish() keeps the async action until the bulks settle. A failure never calls finish().
        if (producerClosed == false) {
            // Closing without finish() means the driver failed or was cancelled, so drop the rows not sent yet instead of
            // letting the producer hand its open batch to the writer to be flushed.
            sink.writer.close();
            closeProducer();
            releaseAsyncAction();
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
        wake(() -> {});
    }

    private void releaseAsyncAction() {
        if (asyncAction.compareAndSet(true, false)) {
            driverContext.removeAsyncAction();
        }
    }

    private void wake() {
        wake(() -> {});
    }

    private void wake(Runnable change) {
        SubscribableListener<Void> release = null;
        synchronized (this) {
            change.run();
            if (mayContinue()) {
                release = waiting;
                waiting = null;
            }
        }
        if (release != null) {
            release.onResponse(null);
        }
    }

    public synchronized IsBlockedResult isBlocked() {
        if (mayContinue()) {
            return Operator.NOT_BLOCKED;
        }
        if (waiting == null) {
            waiting = new SubscribableListener<>();
        }
        return new IsBlockedResult(waiting, "INTO " + sink.destination);
    }

    private boolean mayContinue() {
        if (Thread.holdsLock(this) == false) {
            throw new IllegalStateException("mayContinue() must be called while holding this monitor");
        }
        if (producer == null) {
            return true;
        }
        return finished ? sink.settled : producer.hasCapacity();
    }

    public synchronized boolean isFinished() {
        return finished && (producer == null || sink.settled);
    }

    private record PageRows(Page page, List<String> columns, List<DataType> types, String destination) implements EscfBulkWriter.Rows {
        @Override
        public int count() {
            return page.getPositionCount();
        }

        @Override
        public void append(EscfBatchBuilder batch) {
            PageToEscfBatch.append(batch, page, columns, types);
        }

        @Override
        public IndexRequest request(int row) {
            return new IndexRequest(destination).opType(DocWriteRequest.OpType.CREATE);
        }
    }
}
