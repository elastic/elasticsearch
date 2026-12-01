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
import org.elasticsearch.common.compress.CompressedXContent;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.common.xcontent.support.XContentMapValues;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.IsBlockedResult;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.escf.EscfBatchBuilder;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.MapperException;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.ingest.IngestService;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.type.DataType;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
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
            // The same holds for the template of a destination that does not exist yet: when it is deleted, the first bulk creates a
            // plain index, dynamically mapped and without the settings of the template, and writes the rows to it.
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
            if (routesByPath(project, target)) {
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

        private static boolean routesByPath(ProjectMetadata project, String target) {
            IndexAbstraction abstraction = project.getIndicesLookup().get(target);
            if (abstraction == null) {
                // The first bulk creates the destination from the template that matches it, which is the only thing that says how it
                // will route. A composable template takes precedence over legacy ones, as it does when the index is created.
                String template = MetadataIndexTemplateService.findV2Template(project, target, false);
                if (template != null) {
                    Settings settings = MetadataIndexTemplateService.resolveSettings(project, template);
                    // TODO: the settings that the template resolves to are not all that the index gets. Setting providers add more when
                    // it is created, and only the routing path of a time series data stream is looked for here. Planning accepts a
                    // destination that gets another setting that makes it route from the source, and the first bulk then fails after
                    // it has created the index. Resolve what the providers add here instead.
                    // A template cannot set the dimensions, which are private, so a routing path is the only way it routes from the source.
                    return IndexMetadata.INDEX_ROUTING_PATH.get(settings).isEmpty() == false
                        || getsARoutingPathFromTheProvider(
                            settings,
                            MetadataIndexTemplateService.collectMappings(project, template, target)
                        );
                }
                // Legacy templates are not resolved, so any match is refused.
                return MetadataIndexTemplateService.findV1Templates(project, target, Boolean.FALSE).isEmpty() == false;
            }
            Index writeIndex = abstraction.getWriteIndex();
            return writeIndex != null && routesByPath(project.getIndexSafe(writeIndex));
        }

        /**
         * Whether the index of a time series data stream gets a routing path from the setting provider that completes its settings, which
         * gives it dimensions otherwise. The provider falls back to the routing path when it cannot tell all the dimensions from the
         * mapping, as it cannot when a dynamic template maps one, or when the strategy of the dimensions is disabled. Both show in the
         * template, but this repeats the rule of the provider, which lives in the data streams module.
         */
        private static boolean getsARoutingPathFromTheProvider(Settings settings, List<CompressedXContent> mappings) {
            // By name, as reading the setting validates it, and a time series template has no routing path for that
            return IndexMode.isTsdbName(settings.get(IndexSettings.MODE.getKey()))
                && (IndexMetadata.INDEX_DIMENSIONS_TSID_STRATEGY_ENABLED.get(settings) == false
                    || mappings.stream().anyMatch(Factory::mapsADimensionWithADynamicTemplate));
        }

        private static boolean mapsADimensionWithADynamicTemplate(CompressedXContent mapping) {
            Map<String, Object> parsed = XContentHelper.convertToMap(mapping.uncompressed(), false, XContentType.JSON).v2();
            Map<?, ?> root = parsed.get(MapperService.SINGLE_MAPPING_NAME) instanceof Map<?, ?> single ? single : parsed;
            return root.get("dynamic_templates") instanceof List<?> dynamicTemplates
                && dynamicTemplates.stream()
                    .filter(Map.class::isInstance)
                    .flatMap(named -> ((Map<?, ?>) named).values().stream())
                    .anyMatch(
                        dynamicTemplate -> dynamicTemplate instanceof Map<?, ?> definition
                            && definition.get("mapping") instanceof Map<?, ?> mapped
                            && XContentMapValues.nodeBooleanValue(mapped.get("time_series_dimension"), false)
                    );
        }

        /**
         * Whether the shard of a document is chosen from a routing path, in the fields of its source, which the batch cannot give the
         * bulk. Indices with dimensions are not: the bulk routes them on their dimensions, from the columns of the batch.
         */
        private static boolean routesByPath(IndexMetadata index) {
            // TODO: indices that only have a routing path (ForRoutingPath) are refused here since the bulk has no batch routing for them
            // yet, it throws "Batch routing is not yet implemented for routing_path indices". Let them through once it does. That is every
            // time series index that is not in a data stream, which is never given dimensions, and a data stream with an explicit routing
            // path. Alternatively, write them with a bulk of plain documents, which routes from the source of each.
            // ExtractFromSource is sealed, so it is either of the two
            return IndexRouting.fromIndexMetadata(index) instanceof IndexRouting.ExtractFromSource.ForRoutingPath;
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
