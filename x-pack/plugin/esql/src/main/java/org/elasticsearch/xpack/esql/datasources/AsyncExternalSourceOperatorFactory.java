/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.Limiter;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.compute.operator.topn.SharedMinCompetitive;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.ExternalMetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.VirtualAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalStats;
import org.elasticsearch.xpack.esql.datasources.cache.StatsCapturingIterator;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorAware;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorProducer;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThresholdAware;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadCounters;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.IndexedDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;
import org.elasticsearch.xpack.esql.datasources.spi.NullSpliceRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplittableDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObjectMetrics;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

import static org.elasticsearch.xpack.esql.datasources.ExternalSourceDrainUtils.drainPagesAsync;

/**
 * Dual-mode async factory for creating source operators that read from external storage.
 * <p>
 * This factory automatically selects the optimal execution mode based on the FormatReader's
 * capabilities:
 * <ul>
 *   <li><b>Sync Wrapper Mode</b>: For simple formats (CSV, JSON) that don't have native async
 *       support. The sync {@link FormatReader#read} method is wrapped in a background thread
 *       from the ES ThreadPool.</li>
 *   <li><b>Native Async Mode</b>: For async-capable formats (Parquet with parallel row groups)
 *       that implement {@link FormatReader#readAsync}. This avoids wrapper thread overhead
 *       by letting the reader control its own threading.</li>
 * </ul>
 * <p>
 * Key design principles:
 * <ul>
 *   <li>Simple things stay simple - CSV/JSON readers just implement sync read()</li>
 *   <li>Async when beneficial - Parquet can override readAsync() for parallel I/O</li>
 *   <li>ES ThreadPool integration - All executors come from ES, not standalone threads</li>
 *   <li>Backpressure via buffer - Uses {@link AsyncExternalSourceBuffer} with waitForSpace()</li>
 * </ul>
 * <p>
 * Two executors, deliberately on different pools so the parser workers and the consumer that drains their pages
 * never contend for the same threads:
 * <ul>
 *   <li>{@code executor} — the read/parse pool. Runs the blocking file opens ({@code length()},
 *       {@code computeSegments}) and the segment parser workers. Sourced from
 *       {@link org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext#fileReadExecutor} — the dedicated
 *       {@code esql_external_io} pool — falling back to {@code context.executor()} when unset.</li>
 *   <li>{@code producerExecutor} — the consumer pool. Runs the (non-blocking) producer/drain loop that consumes the
 *       parser workers' pages into the buffer. Sourced from {@code context.executor()} — {@code esql_worker}, the
 *       same compute pool whose drivers {@link AsyncExternalSourceBuffer#pollPage()} — falling back to
 *       {@code executor} when unset (single-pool test callers).</li>
 * </ul>
 * A full read/parse pool of blocked parser workers therefore can never starve the drain that must consume their
 * pages (the multi-file parallel-parse stall). The drain is non-blocking: it runs synchronously while the buffer has
 * space and yields when full, resuming via {@code producerExecutor} when space is freed.
 *
 * @see AsyncExternalSourceBuffer
 * @see AsyncExternalSourceOperator
 */
public class AsyncExternalSourceOperatorFactory implements SourceOperator.SourceOperatorFactory, DeferredExtractionCapable {

    private static final Logger logger = LogManager.getLogger(AsyncExternalSourceOperatorFactory.class);

    private final StorageProvider storageProvider;
    private final FormatReader formatReader;
    @Nullable
    private final FormatReaderRegistry formatReaderRegistry;
    /**
     * Registry prototype this {@link #formatReader} was minted from, or {@code null} when the
     * caller constructed the factory with a standalone reader (tests). Close of the query copy
     * stops at this object so a node-wide singleton is not closed at query end.
     */
    @Nullable
    private final FormatReader registryPrototype;
    private final StoragePath path;
    private final List<Attribute> attributes;
    // Node telemetry sink, attached to each storage object as it is opened (see attachStorageMetrics).
    private final ExternalSourceMetrics externalSourceMetrics;
    // Data-attribute view of {@link #attributes} (virtual columns and Hive-style partition columns
    // stripped). Built once at construction; used to shape pages handed to SchemaAdaptingIterator
    // and to scope filter adaptation in mapFilters. Partition columns are excluded so this width
    // matches the file-backed ColumnMapping even when a partition key shadows a same-named physical
    // column (see ExternalSchema#dataAttributesOf(List, Set)).
    private final ExternalSchema queryDataSchema;
    /**
     * {@link #attributes} minus the synthetic {@link ColumnExtractor#ROW_POSITION_COLUMN}, as fields, used when
     * we hand a "file's resolved schema" to a reader (e.g. {@link RangeReadContext#resolvedAttributes()}
     * or {@link FormatReadContext#readSchema()}). The synthetic is an optimizer-injected channel,
     * not a real column the file has — passing it to readers as a resolved file attribute invites
     * collision-style guards to misfire (see the production regression on the Parquet range path).
     * Equal to {@link #attributes} when deferred extraction is off.
     */
    private final List<DatasetField> readerResolvedAttributes;
    private final int batchSize;
    private final int maxBufferSize;
    private final int rowLimit;
    /**
     * Factory-owned limiter for a <em>pushed</em> LIMIT. Shared across every driver this factory
     * hands out. {@code null} when {@link #rowLimit} is {@link FormatReader#NO_LIMIT}. Never the
     * downstream {@link org.elasticsearch.compute.operator.LimitOperator} limiter — those are
     * separate so {@code tryAccumulateHits} is not applied twice to the same rows.
     */
    @Nullable
    private final Limiter sourceLimiter;
    /**
     * Downstream {@link org.elasticsearch.compute.operator.LimitOperator} limiter, installed by the
     * planner when a Filter/Eval/Project chain sits between LIMIT and this source. Read-only: used
     * only to stop producing once the operator has filled the limit, and to enable the filtered-LIMIT
     * reader ramp when no LIMIT was pushed. Ignored when {@link #sourceLimiter} is non-null (pushed
     * LIMIT wins); a pushed LIMIT behind a pushed filter drives the ramp from {@link #sourceLimiter}.
     */
    @Nullable
    private volatile Limiter observedLimiter;
    private final Executor executor;
    /**
     * Executor for the page <em>consumer</em> — the producer loop ({@link #runProducerLoop}) and the
     * {@link ExternalSourceDrainUtils#drainPagesAsync} drain — as opposed to {@link #executor}, which runs the
     * blocking reads and parser workers. In production this is {@code esql_worker} (the compute pool that also runs
     * the Driver polling this operator's buffer) while {@link #executor} is the dedicated {@code esql_external_io}
     * pool. Keeping the consumer on a distinct pool from the parser workers is what prevents a full I/O pool of
     * blocked parsers from starving the drain that must consume their pages (the multi-file parallel-parse stall).
     * Defaults to {@link #executor} when the builder is given only one executor (tests / single-pool callers).
     */
    private final Executor producerExecutor;
    private final FileList fileList;
    // Per-file planner-resolved schemas; always non-null (empty for unresolved paths).
    private final Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap;
    private final Set<String> partitionColumnNames;
    private final Map<String, Object> partitionValues;
    /**
     * Standard ES metadata column names present in {@link #attributes} that the producer pipeline must
     * materialise as per-file constants. Every one of them answers SQL {@code NULL}. Derived once from
     * {@link #attributes} at construction.
     */
    private final Set<String> standardMetadataPerFileNames;
    // Declared logical->physical column renames (source). Applied to reader-facing names (projection + read schema)
    // at the last mile via PhysicalNames, so readers stay rename-agnostic. Empty when the dataset declares no rename.
    private final Map<String, String> renames;
    /**
     * The columns the reader expands, such as {@code items}. See {@link FormatReader#withExpansion}. A file's read schema
     * does not list a query column below one of them, such as {@code items.qty}. Empty when the reader expands nothing.
     */
    private final List<DatasetField> expandedColumns;
    /**
     * Turns one file's coordinator-minted read schema into the identity of how that file is being read, bound to this
     * query's declared read spec by the caller. Applied per FILE at each producing seam, never to the schema a reader
     * receives: readers see physicalized, projection-merged schemas, so a value derived there would not match the one
     * the coordinator derived, and a stats identity the two sides compute differently matches nothing at all.
     */
    private final Function<List<DatasetField>, String> readConfigFingerprinter;
    /**
     * The pre-prune unified schema, used by the rails that read a whole file with no split (native-async and the sync
     * wrapper) and therefore have no per-split read schema. Such a read is by construction one whole file, so the
     * unified schema is that file's schema. Null when the plan carried none — the resolved read configuration is then unknown and the
     * harvest goes unstamped, which safe-misses rather than sharing.
     */
    @Nullable
    private final List<DatasetField> unifiedReadSchema;
    /**
     * The token naming the source this factory reads, stamped on every statistics contribution (see
     * {@link ExternalStats#SOURCE_IDENTITY_KEY}); {@code null} when unknown, which leaves contributions unstamped.
     */
    @Nullable
    private final Supplier<String> statsProducer;
    /**
     * The version the listing reported for each file this factory opened, keyed as contributions are; empty when the
     * path was opened under two versions, which then stamps none.
     */
    private final Map<String, String> listedVersions = new ConcurrentHashMap<>();
    private final ExternalSliceQueue sliceQueue;
    private final ErrorPolicy errorPolicy;
    private final int parsingParallelism;
    private final int maxConcurrentOpenSegments;
    /**
     * In-split open-segment window for filtered LIMIT (observed limiter, no pushed source
     * limiter). A match in segment 0 must not fan out the rest of the split. Any pushed LIMIT,
     * with or without a pushed filter, skips parallel parse; STATS / full scans keep
     * {@link #maxConcurrentOpenSegments}.
     */
    public static final int FILTERED_LIMIT_SEGMENT_WINDOW = 2;
    /**
     * Initial concurrent producers for a filtered LIMIT: a LIMIT observed above an unpushed
     * filter, or a LIMIT pushed behind a pushed filter. Driver count is already
     * {@code task_concurrency}; this ramps start inside {@link #startSliceQueueRead}. A
     * match on the first split must not open one reader per driver. The cap doubles when a
     * unit finishes or after {@link FilteredLimitReaderRamp#PROGRESS_PAGES} processed pages,
     * while the LIMIT (observed or pushed) still has remaining rows. Two widenings that accept
     * no new hits start the parked producers together, so a needle is not scanned in doubling
     * waves. A hit keeps the doubling. A pushed LIMIT behind a pushed filter starts
     * at the readers the same LIMIT would start without the filter (see
     * {@link Builder#filteredLimitRampStart}), never below this.
     */
    static final int FILTERED_LIMIT_READER_RAMP = 1;
    private final FilteredLimitReaderRamp<ParkedProducer> readerRamp = new FilteredLimitReaderRamp<>(
        this::noFurtherCandidates,
        parked -> parked.state().buffer.noMoreInputs(),
        this::activeRampLimiter
    );
    /**
     * Live operator buffers for this factory. Observed-LIMIT refill waits until every buffer is
     * empty and LimitOperator has charged the pages that left them.
     */
    private final List<AsyncExternalSourceBuffer> liveBuffers = new CopyOnWriteArrayList<>();
    /**
     * Latched to {@code true} when any driver buffer is removed from {@link #liveBuffers} after
     * being hard-cut ({@link AsyncExternalSourceBuffer#readCancelled()}). Keeps
     * {@link #refillCancelled()} accurate after the last operator closes while an in-flight
     * shared refill is still unwinding.
     */
    private volatile boolean anyDriverReadCancelled;
    /** Pages returned from {@code getOutput} that LimitOperator has not yet charged. */
    private final AtomicInteger outstandingEmitted = new AtomicInteger();
    private final Object caughtUpLock = new Object();
    @Nullable
    private SubscribableListener<Void> caughtUp;
    private final int maxRecordBytes;
    /** Canonical-stripe grid for per-stripe stats accounting; {@code <= 0} disables. Accounting overlay only. */
    private final long statsStripeSize;
    /** How much per-stripe statistics a fresh scan harvests (row count only / + projected / + all / nothing). */
    private final StripeColumnScope statsColumnScope;
    private final int statsMaxExtremumBytes;
    /**
     * Node-level gate bounding concurrent streaming (stream-only compressed) segmentators on the shared
     * {@code esql_external_io} pool so their per-chunk parser tasks are never starved of a thread. Shared across
     * queries/operators (see {@link StreamingSegmentatorAdmission}). Never {@code null}: production threads the
     * per-node controller from {@link FileSourceFactory}; test builders default to
     * {@link StreamingSegmentatorAdmission#unbounded()}, which dispatches immediately.
     */
    private final StreamingSegmentatorAdmission streamingSegmentatorAdmission;
    private final List<Expression> pushedExpressions;
    private final FilterPushdownSupport pushdownSupport;
    private final Closeable onClose;
    private static final int OPERATOR_UNSTARTED = 0;
    static final int OPERATOR_CLOSED = -1;

    /**
     * Single atomic lifecycle state and active hold count of in-flight producer tasks plus unclosed
     * source operators created by {@link #get}:
     * <ul>
     *     <li>{@link #OPERATOR_UNSTARTED} ({@code 0}): initial state before any {@link #get} call
     *         (planning probes such as {@link ExternalSliceQueue#kickPrefetch()} must not treat this
     *         as closed and must not acquire the side-channel threshold).</li>
     *     <li>Positive count: active operator/producer holds. Each {@code get()} takes two refs
     *         before the producer starts: one released when that instance's producer finishes or
     *         fails ({@link #releaseOperator} sites), and one released from
     *         {@link AsyncExternalSourceOperator#close()} (or from {@code get()}'s catch if
     *         construction fails before an operator is returned). Dual refs keep the storage lease
     *         alive until every operator built during pipeline construction has closed, even if an
     *         earlier producer fails while later {@code get()} calls are still pending.</li>
     *     <li>{@link #OPERATOR_CLOSED} ({@code -1}): terminal state entered atomically when the
     *         final active hold transitions {@code 1 -> OPERATOR_CLOSED}, which runs
     *         {@link ExternalSliceQueue#close()}, {@link #closeDynamicThreshold()}, and {@link #onClose}
     *         (or {@link #releaseDeferredCloseRef()} when deferred extraction is on). While the
     *         state is {@code <= 0} ({@link #OPERATOR_UNSTARTED} or {@link #OPERATOR_CLOSED}),
     *         {@link #dynamicThreshold()} builds nothing so neither planning probes nor late probes
     *         acquire a side-channel reference that no {@link #releaseOperator} would release; once
     *         {@link #OPERATOR_CLOSED}, {@link #noFurtherCandidates()} returns {@code true} for any
     *         TopN-threshold query and {@link #get} throws {@link IllegalStateException}.</li>
     * </ul>
     */
    private final AtomicInteger operatorRefCount = new AtomicInteger(OPERATOR_UNSTARTED);
    /**
     * Refcount controlling when {@link #onClose} runs when {@link #deferredExtraction} is on.
     * Increments: one for the factory itself (held while any source operator is in flight; released
     * when {@link #operatorRefCount} transitions from {@code 1} to {@link #OPERATOR_CLOSED}) plus
     * one per {@link SourceExtractors} registry created (released when the registry is closed by
     * the paired {@link ExternalFieldExtractOperator}). The last release closes {@code onClose}.
     * This keeps the per-query concurrency budget alive across the seam between the source's last
     * produced page and the late materialization read that runs after TopN — see
     * {@link #attachOnCloseToRegistry}.
     */
    private final AtomicInteger deferredCloseRefCount = new AtomicInteger(0);
    /** Number of driver instances created for this factory. Used for batch-size heuristics. */
    private final int parallelism;
    /**
     * True when the reader supports multi-file batch reads and there are no partition columns
     * that require per-split injection. When set, {@link #openNextSliceQueueLeaf} claims batches
     * of splits and calls {@link RangeAwareFormatReader#readAll} instead of individual
     * {@link RangeAwareFormatReader#readRange} calls.
     * <p>
     * Always {@code false} today: no reader overrides
     * {@link RangeAwareFormatReader#supportsBatchRead()} since the native parquet reader was removed,
     * so {@link #openNextBatch} is dormant. The wiring is kept for the next batching reader.
     */
    private final boolean batchReadCapable;
    @Nullable
    private volatile SharedNumericThreshold.Supplier thresholdSupplier;
    /**
     * Competitive bound for a sort key, published by the generic {@code TopNOperator}. Mutually
     * exclusive with {@link #thresholdSupplier} (a query's TopN over this source uses one or the
     * other channel).
     */
    @Nullable
    private volatile SharedMinCompetitive.Supplier minCompetitiveSupplier;
    @Nullable
    private volatile String thresholdColumnName;
    /**
     * Pre-formatted dataset label set by the planner after factory construction, e.g.
     * {@code "in dataset [tmax] from data source [noaa] (s3)"}. {@code null} for a source read
     * by path rather than as a dataset, and for tests that do not wire it. Passed to each operator in
     * {@link #get(DriverContext)} so classified failures carry the dataset context.
     */
    @Nullable
    private volatile String datasetLabel;
    @Nullable
    private volatile ElementType thresholdElementType;
    private volatile boolean thresholdAscending;
    private volatile boolean thresholdNullsFirst;
    @Nullable
    private volatile DynamicThreshold cachedThreshold;

    /**
     * When set, the producer paths request the synthetic {@link ColumnExtractor#ROW_POSITION_COLUMN}
     * column from the reader and re-encode it via {@link SourceExtractors#encode(int, long)} so
     * downstream {@link ExternalFieldExtractOperator}s can locate the source extractor by id. The
     * source's {@code attributes} are expected to already contain a long-typed attribute named
     * {@link ColumnExtractor#ROW_POSITION_COLUMN} at this point (added by
     * {@code InsertExternalFieldExtraction} during local physical optimization).
     * <p>
     * Requires the configured {@link FormatReader} to implement {@link ColumnExtractorAware}; the
     * {@link Builder#build} validates this invariant.
     */
    private final boolean deferredExtraction;

    /**
     * True when the pushed {@link #sourceLimiter} sits behind a filter pushed into the reader: the limit caps the rows
     * delivered, but not the rows scanned to find them. Such a read opens splits through the filtered-LIMIT
     * {@link #readerRamp} like an observed-only LIMIT, instead of one reader per driver at once.
     */
    private final boolean limitBehindPushedFilter;

    /**
     * Per-driver source-extractor registries. Lazily created the first time
     * {@link #sourceExtractorsFor} is called for a given driver, so the registry is shared
     * between this factory's source operator and the {@link ExternalFieldExtractOperator}'s
     * factory created from the same driver context.
     */
    private final Map<DriverContext, SourceExtractors> sourceExtractorsPerDriver = new ConcurrentHashMap<>();

    /**
     * One budget shared across every driver this factory hands out, so the informational-warning
     * channel is capped and deduplicated per source per node rather than per driver (see
     * {@link InformationalWarningBudget}). Every informational sink built below routes through it.
     */
    private final InformationalWarningBudget informationalWarningBudget = new InformationalWarningBudget(SkipWarnings.MAX_ADDED_WARNINGS);

    private AsyncExternalSourceOperatorFactory(
        StorageProvider storageProvider,
        FormatReader formatReader,
        @Nullable FormatReaderRegistry formatReaderRegistry,
        @Nullable FormatReader registryPrototype,
        StoragePath path,
        List<Attribute> attributes,
        int batchSize,
        int maxBufferSize,
        int rowLimit,
        Executor executor,
        Executor producerExecutor,
        FileList fileList,
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap,
        Set<String> partitionColumnNames,
        Map<String, Object> partitionValues,
        Map<String, String> renames,
        List<DatasetField> expandedColumns,
        Function<List<DatasetField>, String> readConfigFingerprinter,
        @Nullable List<DatasetField> unifiedReadSchema,
        ExternalSliceQueue sliceQueue,
        ErrorPolicy errorPolicy,
        int parsingParallelism,
        int maxConcurrentOpenSegments,
        int maxRecordBytes,
        long statsStripeSize,
        StripeColumnScope statsColumnScope,
        int statsMaxExtremumBytes,
        StreamingSegmentatorAdmission streamingSegmentatorAdmission,
        @Nullable List<Expression> pushedExpressions,
        @Nullable FilterPushdownSupport pushdownSupport,
        @Nullable Closeable onClose,
        int parallelism,
        boolean deferredExtraction,
        boolean limitBehindPushedFilter,
        int filteredLimitRampStart,
        ExternalSourceMetrics externalSourceMetrics,
        @Nullable Supplier<String> statsProducer
    ) {
        if (storageProvider == null) {
            throw new IllegalArgumentException("storageProvider cannot be null");
        }
        if (formatReader == null) {
            throw new IllegalArgumentException("formatReader cannot be null");
        }
        if (path == null) {
            throw new IllegalArgumentException("path cannot be null");
        }
        if (attributes == null) {
            throw new IllegalArgumentException("attributes cannot be null");
        }
        if (executor == null) {
            throw new IllegalArgumentException("executor cannot be null");
        }
        if (batchSize <= 0) {
            throw new IllegalArgumentException("batchSize must be positive, got: " + batchSize);
        }
        if (maxBufferSize <= 0) {
            throw new IllegalArgumentException("maxBufferSize must be positive, got: " + maxBufferSize);
        }

        this.storageProvider = storageProvider;
        this.formatReader = formatReader;
        this.formatReaderRegistry = formatReaderRegistry;
        this.registryPrototype = registryPrototype;
        this.path = path;
        this.attributes = attributes;
        this.readerResolvedAttributes = ExternalSchema.fieldsOf(stripRowPosition(attributes));
        this.executor = executor;
        // Fall back to the read/parse executor when no distinct consumer executor is supplied (single-pool callers,
        // e.g. tests). Production wires this to esql_worker via the builder so the drain is isolated from the parsers.
        this.producerExecutor = producerExecutor != null ? producerExecutor : executor;
        this.batchSize = batchSize;
        this.maxBufferSize = maxBufferSize;
        this.rowLimit = rowLimit;
        this.sourceLimiter = rowLimit == FormatReader.NO_LIMIT ? null : new Limiter(rowLimit);
        this.fileList = fileList;
        this.schemaMap = schemaMap != null ? schemaMap : Map.of();
        // Route bound ExternalMetadataAttribute names through VirtualColumnIterator's constant-block
        // path by unioning them into the partition-column set. Analyzer.ResolveExternalRelations builds
        // every ExternalMetadataAttribute from exactly two registries, so a third kind would fall
        // through both arms below and silently become an all-null column. Fail loud instead.
        Set<String> metadataNames = ExternalMetadataColumns.metadataNames(attributes);
        Set<String> stdMetaNames = new LinkedHashSet<>(metadataNames);
        stdMetaNames.retainAll(ExternalMetadataColumns.PER_FILE_CONSTANT_NAMES);
        for (String name : metadataNames) {
            if (stdMetaNames.contains(name) == false && FileMetadataColumns.isFileMetadataColumn(name) == false) {
                throw new IllegalStateException(
                    "metadata column [" + name + "] is neither a per-file constant nor a _file.* column and cannot be materialised"
                );
            }
        }
        this.standardMetadataPerFileNames = stdMetaNames.isEmpty() ? Set.of() : Set.copyOf(stdMetaNames);
        if (metadataNames.isEmpty()) {
            this.partitionColumnNames = partitionColumnNames != null ? partitionColumnNames : Set.of();
        } else {
            // Union every bound metadata name (per-file constants and {@code _file.*}) so
            // VirtualColumnIterator materialises them. Hive partition columns overlay last in
            // the per-file value merge; a physical column with the same name is already dropped
            // at bind time when METADATA requested the engine name.
            Set<String> union = new LinkedHashSet<>(metadataNames);
            if (partitionColumnNames != null) {
                union.addAll(partitionColumnNames);
            }
            this.partitionColumnNames = Collections.unmodifiableSet(union);
        }
        // Resolve queryDataSchema AFTER the effective partitionColumnNames (including any bound
        // metadata names unioned above) is final: the data-only schema must exclude
        // partition and virtual/metadata columns so its width matches the file-backed ColumnMapping
        // (a partition key may shadow a same-named physical column). See
        // ExternalSchema#dataAttributesOf(List, Set).
        this.queryDataSchema = ExternalSchema.dataAttributesOf(attributes, this.partitionColumnNames);
        this.partitionValues = partitionValues != null ? partitionValues : Map.of();
        this.renames = renames == null ? Map.of() : renames;
        this.expandedColumns = expandedColumns == null ? List.of() : expandedColumns;
        this.readConfigFingerprinter = readConfigFingerprinter == null ? schema -> "" : readConfigFingerprinter;
        this.unifiedReadSchema = unifiedReadSchema;
        this.statsProducer = statsProducer;
        this.sliceQueue = sliceQueue;
        if (this.sliceQueue != null) {
            this.sliceQueue.setThresholdSkip(split -> {
                DynamicThreshold live = dynamicThreshold();
                return live != null && SplitThresholdSkip.dominated(split, live, thresholdColumnName);
            });
            this.sliceQueue.setSkipPlan(this::noFurtherCandidates);
        }
        this.errorPolicy = errorPolicy != null ? errorPolicy : formatReader.defaultErrorPolicy();
        this.parsingParallelism = Math.max(1, parsingParallelism);
        this.statsStripeSize = statsStripeSize;
        this.statsColumnScope = statsColumnScope != null ? statsColumnScope : StripeColumnScope.PROJECTED;
        this.statsMaxExtremumBytes = statsMaxExtremumBytes;
        this.maxConcurrentOpenSegments = Math.max(1, maxConcurrentOpenSegments);
        this.maxRecordBytes = maxRecordBytes;
        this.streamingSegmentatorAdmission = streamingSegmentatorAdmission;
        this.pushedExpressions = pushedExpressions != null ? pushedExpressions : List.of();
        this.pushdownSupport = pushdownSupport;
        this.onClose = onClose;
        this.parallelism = Math.max(1, parallelism);
        this.deferredExtraction = deferredExtraction;
        this.limitBehindPushedFilter = limitBehindPushedFilter;
        if (limitBehindPushedFilter && rowLimit != FormatReader.NO_LIMIT) {
            readerRamp.setInitialCap(Math.max(FILTERED_LIMIT_READER_RAMP, filteredLimitRampStart));
        }
        this.externalSourceMetrics = externalSourceMetrics == null ? ExternalSourceMetrics.NOOP : externalSourceMetrics;
        if (deferredExtraction && onClose != null) {
            // Hold one ref on behalf of the factory; released when operatorRefCount enters OPERATOR_CLOSED.
            // Each registry creation (one per driver) takes an additional ref. See deferredCloseRefCount.
            deferredCloseRefCount.incrementAndGet();
        }
        if (deferredExtraction && (formatReader instanceof ColumnExtractorAware) == false) {
            throw new IllegalArgumentException(
                "deferredExtraction was enabled but format reader ["
                    + formatReader.formatName()
                    + "] does not implement ColumnExtractorAware"
            );
        }
        // Batch-read reads multiple files in a single iterator and would not let us register
        // one ColumnExtractor per file. Disable when deferred extraction is enabled.
        this.batchReadCapable = deferredExtraction == false
            && formatReader instanceof RangeAwareFormatReader rr
            && rr.supportsBatchRead()
            && this.partitionColumnNames.isEmpty();
    }

    public static Builder builder(
        StorageProvider storageProvider,
        FormatReader formatReader,
        StoragePath path,
        List<Attribute> attributes,
        int batchSize,
        int maxBufferSize,
        Executor executor
    ) {
        return new Builder(storageProvider, formatReader, path, attributes, batchSize, maxBufferSize, executor);
    }

    /**
     * Fluent builder for {@link AsyncExternalSourceOperatorFactory}. Required parameters are captured
     * via {@link #builder(StorageProvider, FormatReader, StoragePath, List, int, int, Executor)}.
     * Optional parameters default to: {@link FormatReader#NO_LIMIT} for rowLimit, empty collections
     * for partition/pushed-expression lists, {@code null} for opt-in hooks (sliceQueue,
     * pushdownSupport, etc.), and {@code 1} for parsingParallelism.
     */
    public static final class Builder {
        private final StorageProvider storageProvider;
        private final FormatReader formatReader;
        @Nullable
        private FormatReaderRegistry formatReaderRegistry;
        @Nullable
        private FormatReader registryPrototype;
        private final StoragePath path;
        private final List<Attribute> attributes;
        private final int batchSize;
        private final int maxBufferSize;
        private final Executor executor;

        @Nullable
        private Executor producerExecutor;
        private int rowLimit = FormatReader.NO_LIMIT;
        private FileList fileList;
        private Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap;
        private Set<String> partitionColumnNames;
        private Map<String, Object> partitionValues;
        private Map<String, String> renames = Map.of();
        private List<DatasetField> expandedColumns = List.of();
        /** Turns one file's read schema into its read-configuration identity; see the factory field. */
        private Function<List<DatasetField>, String> readConfigFingerprinter = schema -> "";
        @Nullable
        private List<DatasetField> unifiedReadSchema;
        @Nullable
        private Supplier<String> statsProducer;
        private ExternalSliceQueue sliceQueue;
        private ErrorPolicy errorPolicy;
        private int parsingParallelism = 1;
        // Production sets this from the external_max_concurrent_open_segments pragma via LocalExecutionPlanner; this
        // is the test/internal fallback, sourced from the single source of truth.
        private int maxConcurrentOpenSegments = SourceOperatorContext.DEFAULT_MAX_CONCURRENT_OPEN_SEGMENTS;
        private int maxRecordBytes = SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES;
        private long statsStripeSize = -1L;
        private StripeColumnScope statsColumnScope = StripeColumnScope.PROJECTED;
        private int statsMaxExtremumBytes = FormatReadContext.DEFAULT_MAX_EXTREMUM_BYTES;
        // Non-null default: test builders that never set one still get an (unbounded) controller, so the streaming
        // coordinator's admission is never null. Production (FileSourceFactory) overrides with the per-node gate.
        private StreamingSegmentatorAdmission streamingSegmentatorAdmission = StreamingSegmentatorAdmission.unbounded();
        private List<Expression> pushedExpressions;
        private FilterPushdownSupport pushdownSupport;
        private Closeable onClose;
        private int parallelism = 1;
        private boolean deferredExtraction = false;
        private boolean limitBehindPushedFilter = false;
        private int filteredLimitRampStart = FILTERED_LIMIT_READER_RAMP;
        private ExternalSourceMetrics externalSourceMetrics = ExternalSourceMetrics.NOOP;

        private Builder(
            StorageProvider storageProvider,
            FormatReader formatReader,
            StoragePath path,
            List<Attribute> attributes,
            int batchSize,
            int maxBufferSize,
            Executor executor
        ) {
            this.storageProvider = storageProvider;
            this.formatReader = formatReader;
            this.path = path;
            this.attributes = attributes;
            this.batchSize = batchSize;
            this.maxBufferSize = maxBufferSize;
            this.executor = executor;
        }

        /**
         * Executor for the page consumer (producer loop + drain), distinct from the read/parse executor passed to
         * {@link #builder}. Production wires this to {@code esql_worker} while the read/parse executor is the
         * {@code esql_external_io} pool, so a full I/O pool of blocked parser workers cannot starve the drain that
         * consumes their pages. When unset (or {@code null}), the consumer shares the read/parse executor — the prior
         * single-pool behavior, retained for tests and callers that pass one executor.
         */
        public Builder producerExecutor(@Nullable Executor producerExecutor) {
            this.producerExecutor = producerExecutor;
            return this;
        }

        public Builder rowLimit(int rowLimit) {
            this.rowLimit = rowLimit;
            return this;
        }

        public Builder fileList(@Nullable FileList fileList) {
            this.fileList = fileList;
            return this;
        }

        public Builder schemaMap(@Nullable Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaMap) {
            this.schemaMap = schemaMap;
            return this;
        }

        public Builder partitionColumnNames(@Nullable Set<String> partitionColumnNames) {
            this.partitionColumnNames = partitionColumnNames;
            return this;
        }

        public Builder partitionValues(@Nullable Map<String, Object> partitionValues) {
            this.partitionValues = partitionValues;
            return this;
        }

        /** Declared logical-&gt;physical column renames; applied to reader-facing names at the last mile. */
        public Builder renames(Map<String, String> renames) {
            this.renames = renames == null ? Map.of() : renames;
            return this;
        }

        /** See the factory field. A query column below one of them stays in every file's projection. */
        public Builder expandedColumns(List<DatasetField> expandedColumns) {
            this.expandedColumns = expandedColumns == null ? List.of() : expandedColumns;
            return this;
        }

        /**
         * The read-configuration encoder, bound to this query's declared read spec by the caller. Applied per FILE with that
         * file's own coordinator-minted schema — never with the schema a reader receives, which is physicalized and
         * projection-merged and would derive a different value than the coordinator did.
         */
        public Builder readConfigFingerprinter(Function<List<DatasetField>, String> readConfigFingerprinter) {
            this.readConfigFingerprinter = readConfigFingerprinter == null ? schema -> "" : readConfigFingerprinter;
            return this;
        }

        /**
         * The pre-prune unified schema, for the single-file rails that carry no split and therefore no per-split read
         * schema. A split-less read is by construction one whole file, so the unified schema IS that file's schema.
         */
        public Builder unifiedReadSchema(@Nullable List<DatasetField> unifiedReadSchema) {
            this.unifiedReadSchema = unifiedReadSchema;
            return this;
        }

        /** The token of the source this factory reads, for its statistics contributions; see the factory field. */
        public Builder statsProducer(@Nullable Supplier<String> statsProducer) {
            this.statsProducer = statsProducer;
            return this;
        }

        public Builder sliceQueue(@Nullable ExternalSliceQueue sliceQueue) {
            this.sliceQueue = sliceQueue;
            return this;
        }

        public Builder errorPolicy(@Nullable ErrorPolicy errorPolicy) {
            this.errorPolicy = errorPolicy;
            return this;
        }

        public Builder parsingParallelism(int parsingParallelism) {
            this.parsingParallelism = parsingParallelism;
            return this;
        }

        public Builder maxConcurrentOpenSegments(int maxConcurrentOpenSegments) {
            this.maxConcurrentOpenSegments = maxConcurrentOpenSegments;
            return this;
        }

        public Builder maxRecordBytes(int maxRecordBytes) {
            this.maxRecordBytes = maxRecordBytes;
            return this;
        }

        /**
         * Canonical-stripe grid for per-stripe stats accounting, in decompressed-stream bytes
         * ({@code <= 0} disables — the default). See {@code ExternalSourceCacheSettings#STRIPE_SIZE}
         * and {@code StreamingParallelParsingCoordinator}; stats-accounting overlay only, never a
         * partitioning or scheduling input.
         */
        public Builder statsStripeSize(long statsStripeSize) {
            this.statsStripeSize = statsStripeSize;
            return this;
        }

        /**
         * How much per-stripe statistics a fresh scan harvests (see
         * {@code ExternalSourceCacheSettings#STRIPE_COLUMNS} and {@link StripeColumnScope}). {@code null}
         * restores the {@link StripeColumnScope#PROJECTED} default. Orthogonal to {@link #statsStripeSize}.
         */
        public Builder statsColumnScope(@Nullable StripeColumnScope statsColumnScope) {
            this.statsColumnScope = statsColumnScope != null ? statsColumnScope : StripeColumnScope.PROJECTED;
            return this;
        }

        /**
         * The widest text extremum a harvest publishes, in bytes; {@link FormatReadContext} normalises it.
         */
        public Builder statsMaxExtremumBytes(int statsMaxExtremumBytes) {
            this.statsMaxExtremumBytes = statsMaxExtremumBytes;
            return this;
        }

        public Builder pushedExpressions(@Nullable List<Expression> pushedExpressions) {
            this.pushedExpressions = pushedExpressions;
            return this;
        }

        public Builder pushdownSupport(@Nullable FilterPushdownSupport pushdownSupport) {
            this.pushdownSupport = pushdownSupport;
            return this;
        }

        /**
         * @param onClose lifecycle callback owned by this factory, invoked exactly once when the last
         *                producer started by {@link AsyncExternalSourceOperatorFactory#get} has finished
         *                <em>and</em> the last operator it returned has closed (ref count drops to zero).
         *                A {@code get()} that throws before returning an operator still releases both
         *                holds, so the callback fires rather than leaking the resource. Used by the
         *                per-source concurrency budget to deregister from the allocator. May be
         *                {@code null} when no per-source cleanup is needed. Callers must ensure that
         *                {@code get()} is called at least once; otherwise the callback never fires and
         *                the resource it guards leaks.
         */
        public Builder onClose(@Nullable Closeable onClose) {
            this.onClose = onClose;
            return this;
        }

        public Builder parallelism(int parallelism) {
            this.parallelism = parallelism;
            return this;
        }

        /**
         * Opt into deferred field extraction: the source emits a synthetic
         * {@link ColumnExtractor#ROW_POSITION_COLUMN} column in encoded form (extractor id packed
         * with file-local position) and registers a {@link ColumnExtractor} per opened file. The
         * caller (typically {@code InsertExternalFieldExtraction} via {@code LocalExecutionPlanner})
         * pairs this with an {@link ExternalFieldExtractOperator} that resolves the extractor
         * by id and materializes the deferred columns post-TopN.
         * <p>
         * The configured {@link FormatReader} must implement {@link ColumnExtractorAware} —
         * verified at {@link #build} time.
         */
        public Builder deferredExtraction(boolean deferredExtraction) {
            this.deferredExtraction = deferredExtraction;
            return this;
        }

        /**
         * Marks the {@link #rowLimit} as sitting behind a filter pushed into the reader, so the number of rows to scan is
         * unknown and splits open through the filtered-LIMIT reader ramp. Ignored without a row limit.
         */
        public Builder limitBehindPushedFilter(boolean limitBehindPushedFilter) {
            this.limitBehindPushedFilter = limitBehindPushedFilter;
            return this;
        }

        /**
         * Readers the ramp starts with for a LIMIT pushed behind a pushed filter: the drivers the same LIMIT would start
         * without the filter, so a large LIMIT never starts below what it did before it ramped. Ignored otherwise.
         */
        public Builder filteredLimitRampStart(int filteredLimitRampStart) {
            this.filteredLimitRampStart = filteredLimitRampStart;
            return this;
        }

        /** Node telemetry sink for object-store read metrics; defaults to {@link ExternalSourceMetrics#NOOP}. */
        public Builder externalSourceMetrics(ExternalSourceMetrics externalSourceMetrics) {
            this.externalSourceMetrics = externalSourceMetrics == null ? ExternalSourceMetrics.NOOP : externalSourceMetrics;
            return this;
        }

        /**
         * Node-level gate bounding concurrent streaming segmentators on the shared {@code esql_external_io} pool
         * (see {@link StreamingSegmentatorAdmission}). Set by {@link FileSourceFactory} from node settings; when
         * unset the builder keeps its {@link StreamingSegmentatorAdmission#unbounded()} default.
         */
        public Builder streamingSegmentatorAdmission(StreamingSegmentatorAdmission streamingSegmentatorAdmission) {
            this.streamingSegmentatorAdmission = Objects.requireNonNull(streamingSegmentatorAdmission, "admission");
            return this;
        }

        /**
         * Registry used to wrap the configured reader with this file's compression codec. Null in tests
         * that omit it: {@code wrapForObject} is then a no-op and the factory's reader is used as-is.
         */
        public Builder formatReaderRegistry(@Nullable FormatReaderRegistry formatReaderRegistry) {
            this.formatReaderRegistry = formatReaderRegistry;
            return this;
        }

        /**
         * Prototype {@link FormatReader} from the registry this query copy was minted from.
         * When equal to {@link #formatReader} the query does not own close of that object.
         */
        public Builder registryPrototype(@Nullable FormatReader registryPrototype) {
            this.registryPrototype = registryPrototype;
            return this;
        }

        public AsyncExternalSourceOperatorFactory build() {
            return new AsyncExternalSourceOperatorFactory(
                storageProvider,
                formatReader,
                formatReaderRegistry,
                registryPrototype,
                path,
                attributes,
                batchSize,
                maxBufferSize,
                rowLimit,
                executor,
                producerExecutor,
                fileList,
                schemaMap,
                partitionColumnNames,
                partitionValues,
                renames,
                expandedColumns,
                readConfigFingerprinter,
                unifiedReadSchema,
                sliceQueue,
                errorPolicy,
                parsingParallelism,
                maxConcurrentOpenSegments,
                maxRecordBytes,
                statsStripeSize,
                statsColumnScope,
                statsMaxExtremumBytes,
                streamingSegmentatorAdmission,
                pushedExpressions,
                pushdownSupport,
                onClose,
                parallelism,
                deferredExtraction,
                limitBehindPushedFilter,
                filteredLimitRampStart,
                externalSourceMetrics,
                statsProducer
            );
        }
    }

    /**
     * Installs the shared numeric TopN threshold. Must be called during planning, before the
     * first {@link #get(DriverContext)} call creates source operators from this factory.
     */
    public synchronized void setNumericThresholdSupplier(
        SharedNumericThreshold.Supplier thresholdSupplier,
        String columnName,
        ElementType elementType,
        boolean ascending,
        boolean nullsFirst
    ) {
        if (operatorRefCount.get() != OPERATOR_UNSTARTED) {
            throw new IllegalStateException("numeric threshold must be installed before source operators are created");
        }
        this.thresholdSupplier = thresholdSupplier;
        // Numeric and BytesRef thresholds are mutually exclusive (one sort key, one type); clear the
        // other so a stale supplier can never be picked up by dynamicThreshold().
        this.minCompetitiveSupplier = null;
        this.thresholdColumnName = columnName;
        this.thresholdElementType = elementType;
        this.thresholdAscending = ascending;
        this.thresholdNullsFirst = nullsFirst;
        closeDynamicThreshold();
    }

    /**
     * Installs the shared competitive threshold for a leading sort key (keyword/text or fixed-width
     * numeric), fed by the generic {@code TopNOperator}'s {@link SharedMinCompetitive} side-channel.
     * Must be called during planning, before the first {@link #get(DriverContext)} call creates
     * source operators from this factory.
     */
    public synchronized void setMinCompetitiveSupplier(
        SharedMinCompetitive.Supplier minCompetitiveSupplier,
        String columnName,
        ElementType elementType,
        boolean ascending,
        boolean nullsFirst
    ) {
        if (operatorRefCount.get() != OPERATOR_UNSTARTED) {
            throw new IllegalStateException("min competitive threshold must be installed before source operators are created");
        }
        this.minCompetitiveSupplier = minCompetitiveSupplier;
        // Mutually exclusive with the numeric threshold; clear it so a stale supplier can never be
        // picked up by dynamicThreshold().
        this.thresholdSupplier = null;
        this.thresholdColumnName = columnName;
        this.thresholdElementType = elementType;
        this.thresholdAscending = ascending;
        this.thresholdNullsFirst = nullsFirst;
        closeDynamicThreshold();
    }

    /**
     * Reorders queued splits best-first for the installed TopN threshold so splits most likely to
     * tighten the bound open first. Safe to call after threshold installation and before source
     * operators start claiming splits; no-op if no threshold or slice queue is configured.
     */
    public void reorderSplitsForThreshold() {
        if (sliceQueue == null) {
            return;
        }
        final SplitThresholdSkip.SplitOrder order;
        synchronized (this) {
            if (thresholdColumnName == null || thresholdElementType == null) {
                return;
            }
            order = SplitThresholdSkip.bestFirstOrder(thresholdColumnName, thresholdElementType, thresholdAscending, thresholdNullsFirst);
        }
        // Invoke outside the factory monitor: sliceQueue methods acquire queue.lock and call back
        // into skipPlan/thresholdSkip -> dynamicThreshold(), so holding both locks in opposite
        // orders would invert the lock hierarchy.
        sliceQueue.reorder(order);
        sliceQueue.setFolderThresholdSupplier(this::dynamicThreshold);
    }

    /**
     * Installs the downstream {@link org.elasticsearch.compute.operator.LimitOperator} limiter so this source can stop producing once
     * that limiter is exhausted, and so a LIMIT above an unpushed filter opens splits through the filtered-LIMIT reader
     * ramp. Must be called during planning, before the first {@link #get(DriverContext)} call. Ignored when a pushed
     * {@link #sourceLimiter} is present: a pushed LIMIT behind a pushed filter ramps without it.
     */
    public void setObservedLimiter(Limiter limiter) {
        if (operatorRefCount.get() != OPERATOR_UNSTARTED) {
            throw new IllegalStateException("observed limiter must be installed before source operators are created");
        }
        this.observedLimiter = limiter;
    }

    /**
     * Assembles and sets the dataset label from its components. Delegates to
     * {@link ExternalException#buildDatasetLabel(String, String, String)} for the label format.
     * Must be called during planning, before the first {@link #get(DriverContext)} call.
     */
    public void setDatasetContext(String datasetName, String datasourceName, String datasourceType) {
        this.datasetLabel = ExternalException.buildDatasetLabel(datasetName, datasourceName, datasourceType);
    }

    @Override
    public String datasetLabel() {
        return datasetLabel;
    }

    @Override
    public SourceOperator get(DriverContext driverContext) {
        // Producer hold: released by existing {@link #releaseOperator} sites when this instance's
        // background read finishes or fails. Operator hold: released from the returned operator's
        // close() via {@code operatorHold}, so a fast-failing first producer cannot return the
        // storage lease before later {@code get()} calls during pipeline construction.
        // After startXxx returns, that path owns the producer hold (including noFurtherCandidates
        // already having released it). Until then, this method still owns both holds.
        Releasable operatorHold = null;
        boolean refsTaken = false;
        boolean producerOwnsHold = false;
        boolean succeeded = false;
        try {
            operatorRefCount.getAndUpdate(cur -> {
                if (cur < 0) {
                    throw new IllegalStateException("source operator factory is already closed");
                }
                return cur + 2;
            });
            refsTaken = true;
            // The operator's close also returns the producers' reserve; see ProducerMemory.
            ProducerMemory producerMemory = ProducerMemory.open(driverContext);
            long maxBufferBytes = (long) maxBufferSize * Operator.TARGET_PAGE_SIZE;
            AsyncExternalSourceBuffer buffer = new AsyncExternalSourceBuffer(maxBufferBytes);
            buffer.statsProvenance(this::statsProvenance);
            liveBuffers.add(buffer);
            operatorHold = Releasables.releaseOnce(() -> {
                if (buffer.readCancelled()) {
                    anyDriverReadCancelled = true;
                }
                liveBuffers.remove(buffer);
                notifyCaughtUp();
                Releasables.close(producerMemory, this::releaseOperator);
            });
            driverContext.addAsyncAction();
            // Implements async STOP semantics for coordinator-only external-source plans: when the user fires
            // {@code POST /_query/async/{id}/stop}, the task's stop-hook list fans out to each driver's
            // {@link DriverContext}, which calls this hook. {@code buffer.stop()} is {@code finish(false)}
            // that also records the cut in the same transition, so the operator status reports it as partial
            // even if the query stores its async response before STOP gets to mark it. It flips
            // {@code noMoreInputs} on the buffer — the {@code false} here (not draining) is what keeps
            // pages already accepted into the queue reachable to the driver loop so they flow through
            // the pipeline, while producer threads observe the flag and exit instead of accepting more
            // pages. This is independent of the CAS outcome below: a losing {@code finish(false)} still
            // leaves the queue untouched, exactly like a winning one.
            //
            // {@code finish} performs a CAS on {@code noMoreInputs} and returns {@code true} only when
            // it actually made the running→finishing transition; if the producer already EOF'd (natural
            // completion) or another thread finished the buffer first, it returns {@code false}. That
            // return value only reflects who won the transition — it does not indicate whether any pages
            // were discarded (that is governed solely by the {@code drainingPages} argument, see
            // {@link AsyncExternalSourceBuffer#finish}) — and eliminates the check-then-act race between
            // {@code buffer.noMoreInputs()} and {@code buffer.finish(false)}: STOP marking the response
            // {@code is_partial=true} now requires a genuine live cut, not merely observing "already
            // finished".
            driverContext.addStopHook(buffer::stop);

            // Mint per-operator counters so each parallel driver's reads accumulate independently.
            // The operator reader is the factory's shared reader — node-shared caches (footer
            // caches, I/O watermark) are naturally shared, not reallocated. Counters flow through
            // FormatReadContext so each read call writes into this operator's own counter struct.
            FormatReader operatorReader = formatReader;
            FormatReadCounters formatCounters = formatReader.newReadCounters();
            String scheme = path.scheme();
            String formatName = formatReader.formatName();
            if (sliceQueue != null) {
                // Defer prefetch until driver ownership exists so pre-driver planning failures never
                // leave an unclosed factory with an in-flight LIST or charged reservation.
                sliceQueue.kickPrefetch();
                startSliceQueueRead(buffer, driverContext, producerMemory, operatorReader, formatCounters);
            } else if (fileList != null && fileList.isResolved()) {
                List<String> projectedColumns = dataProjectedColumns();
                startMultiFileRead(projectedColumns, buffer, driverContext, producerMemory, operatorReader, formatCounters);
            } else {
                List<String> projectedColumns = dataProjectedColumns();
                StorageObject storageObject = storageProvider.newObject(path);
                // Attach the telemetry sink BEFORE any read: the first read (newStream) records on the
                // object's counters, so attaching after — as an earlier version did — loses the storage
                // request/bytes metrics for whole-file providers that finish the read at open.
                attachStorageMetrics(storageObject);
                buffer.trackStorageObject(storageObject);
                if (formatReader.supportsNativeAsync()) {
                    startNativeAsyncRead(
                        storageObject,
                        projectedColumns,
                        buffer,
                        driverContext,
                        producerMemory,
                        operatorReader,
                        formatCounters
                    );
                } else {
                    startSyncWrapperRead(
                        storageObject,
                        projectedColumns,
                        buffer,
                        driverContext,
                        producerMemory,
                        operatorReader,
                        formatCounters
                    );
                }
            }
            producerOwnsHold = true;

            SourceOperator operator = new AsyncExternalSourceOperator(
                buffer,
                driverContext,
                externalSourceMetrics,
                scheme,
                formatName,
                operatorHold,
                datasetLabel,
                filteredLimitRamp() ? this::onDriverPageCharged : null,
                filteredLimitRamp() ? this::onPageEmitted : null,
                filteredLimitRamp() ? this::notifyCaughtUp : null
            );
            succeeded = true;
            return operator;
        } finally {
            if (succeeded == false) {
                if (operatorHold != null) {
                    try {
                        operatorHold.close();
                    } finally {
                        if (producerOwnsHold == false) {
                            releaseOperator();
                        }
                    }
                } else if (refsTaken) {
                    try {
                        releaseOperator();
                    } finally {
                        releaseOperator();
                    }
                }
            }
        }
    }

    /**
     * Resolves (or lazily creates) the {@link SourceExtractors} registry shared between this
     * factory's source operator and a paired {@link ExternalFieldExtractOperator} for the same
     * driver. The registry is populated as files are opened and read via the registered
     * {@link ColumnExtractor#extract} contract.
     * <p>
     * Only meaningful when {@link Builder#deferredExtraction} was enabled. Calls during the
     * non-deferred mode return a fresh empty registry; callers in that mode should not depend on
     * its contents.
     */
    @Override
    public SourceExtractors sourceExtractorsFor(DriverContext driverContext) {
        return sourceExtractorsPerDriver.computeIfAbsent(driverContext, ctx -> {
            SourceExtractors registry = new SourceExtractors();
            attachOnCloseToRegistry(registry);
            return registry;
        });
    }

    /**
     * If deferred extraction is enabled and an {@link #onClose} resource is attached, hand it to
     * the registry as a trailing closeable. The registry is the natural rendezvous between the
     * source side (writes to it during the producer loop) and the
     * {@link ExternalFieldExtractOperator} side (reads from it during driver runtime, after the
     * source has already finished producing). Closing the registry then closes the resource only
     * once the last user has gone away — see {@link #deferredCloseRefCount} for the refcounting.
     */
    private void attachOnCloseToRegistry(SourceExtractors registry) {
        if (deferredExtraction == false || onClose == null) {
            return;
        }
        deferredCloseRefCount.incrementAndGet();
        // The releaser is registered LIFO via SourceExtractors#registerTrailingCloseable, so it
        // runs after every ColumnExtractor has been closed (and thus after the storage objects
        // they own have flushed any final permit releases through the budget).
        registry.registerTrailingCloseable(this::releaseDeferredCloseRef);
    }

    /**
     * Decrement the deferred-close refcount; once it hits zero the {@link #onClose} resource
     * (typically the per-query concurrency budget) is closed. Called from two places:
     * <ul>
     *   <li>{@link #releaseOperator} when the last source operator finishes — releases the
     *       factory's own ref;</li>
     *   <li>{@link SourceExtractors#close()} via the trailing closeable attached in
     *       {@link #attachOnCloseToRegistry} — releases each registry's ref.</li>
     * </ul>
     */
    private void releaseDeferredCloseRef() {
        if (deferredCloseRefCount.decrementAndGet() == 0) {
            closeQuietly(onClose);
        }
    }

    /**
     * Whether deferred field extraction is enabled on this factory. See
     * {@link Builder#deferredExtraction(boolean)} for semantics.
     */
    public boolean deferredExtractionEnabled() {
        return deferredExtraction;
    }

    /**
     * Build a {@link ColumnExtractor} from the iterator and register it with the given driver's
     * {@link SourceExtractors}. Returns the assigned extractor id, which the caller hands back to
     * the iterator via {@link ColumnExtractorProducer#setExtractorId(int)} so the iterator can
     * pre-encode every {@code _rowPosition} value it emits with that id. Caller must ensure the
     * reader implements {@link ColumnExtractorAware}; this is validated at
     * {@link Builder#build} time.
     * <p>
     * If registration fails (notably {@link SourceExtractors.ClosedException} when the driver finished while this
     * unit was being opened), the extractor is closed here, outside the registry's monitor, because nothing else
     * references it.
     */
    private int registerExtractorFromProducer(ColumnExtractorProducer producer, DriverContext driverContext) throws IOException {
        ColumnExtractor extractor = producer.createColumnExtractor(driverThreadInformationalWarningSink(driverContext));
        try {
            return sourceExtractorsFor(driverContext).register(extractor);
        } catch (Exception e) {
            Releasables.closeWhileHandlingException(extractor);
            throw e;
        }
    }

    /**
     * Whether {@code e} is the expected race of a driver that finished while this producer was opening its next
     * unit: the extract operator closed the {@link SourceExtractors} registry, which only happens after the driver
     * closed the source and so finished {@code buffer}. A closed registry with a live buffer is a wiring bug and
     * is not matched, so it still fails the query instead of silently truncating results. A match is logged at
     * {@code DEBUG} so the frequency of the race stays observable even though the exception is dropped.
     */
    private static boolean isRegistryClosedAfterBufferFinished(Throwable e, AsyncExternalSourceBuffer buffer) {
        if (e instanceof SourceExtractors.ClosedException && buffer.noMoreInputs()) {
            logger.debug("driver finished while the source was opening its next unit; ending the source without a failure");
            return true;
        }
        return false;
    }

    /**
     * Budget-gated informational-warning sink for readers that run off the driver thread (the eager
     * scan on a background reader thread). A surviving warning is recorded on {@code buffer} and
     * re-emitted on the driver thread when the source operator closes (see
     * {@link AsyncExternalSourceBuffer#recordInformationalWarning}); emitting from the reader thread
     * directly would land the header on a {@code ThreadContext} that is never merged into the response.
     */
    private Consumer<String> bufferedInformationalWarningSink(AsyncExternalSourceBuffer buffer) {
        return warning -> {
            String toRecord = informationalWarningBudget.accept(warning);
            if (toRecord != null) {
                buffer.recordInformationalWarning(toRecord);
            }
        };
    }

    /**
     * Budget-gated informational-warning sink for the deferred (TopN) extractor, which runs on the driver thread and
     * therefore deposits straight into that driver's {@link DriverContext} sink — the channel
     * {@code DriverCompletionInfo} carries back from whatever node ran the scan, so the warning reaches the client
     * whether or not that node is the coordinator. It must not route through the source buffer: {@code Driver} closes
     * the source operator (draining the buffer's pending warnings) as soon as it finishes, which can happen before the
     * paired extract operator runs, so a buffered extractor warning would never be drained.
     */
    private Consumer<String> driverThreadInformationalWarningSink(DriverContext driverContext) {
        return warning -> {
            String toRecord = informationalWarningBudget.accept(warning);
            if (toRecord != null) {
                driverContext.addWarning(toRecord);
            }
        };
    }

    /**
     * Returns the projected-column names the format reader should produce: real data columns plus
     * the synthetic {@link ColumnExtractor#ROW_POSITION_COLUMN} when deferred extraction is on.
     * Both Hive-style partition columns and {@code _file.*} virtual columns are stripped because
     * the reader cannot materialise them — they are filled in on the producer thread by
     * {@link VirtualColumnIterator}. Note that we cannot drive this entirely from
     * {@link #queryDataSchema} because that view drops every
     * {@link org.elasticsearch.xpack.esql.core.expression.MetadataAttribute}, including
     * {@link ColumnExtractor#ROW_POSITION_COLUMN}, which the deferred-extraction handshake
     * needs to find back in the projected channel layout (see {@link #rowPositionChannelIndex}).
     */
    private List<String> dataProjectedColumns() {
        List<String> cols = new ArrayList<>(attributes.size());
        for (Attribute attr : attributes) {
            // Engine-synthesized columns ({@code _file.*} today, anything implementing
            // {@link VirtualAttribute} tomorrow) are not present in the file's schema; the
            // format reader has nothing to project for them. They reach downstream operators
            // via {@link VirtualColumnIterator}'s constant-block injection.
            if (attr instanceof VirtualAttribute) {
                continue;
            }
            if (partitionColumnNames.contains(attr.name())) {
                continue;
            }
            // Standard ES metadata names ({@code _index}, {@code _score}, ...) are not file-resident
            // columns; the producer injects them later, through {@link VirtualColumnIterator}'s per-file
            // constant path via the {@code partitionColumnNames} union above.
            if (attr instanceof ExternalMetadataAttribute) {
                continue;
            }
            cols.add(attr.name());
        }
        return cols;
    }

    /**
     * Merge standard ES metadata per-file constants ({@code _index}, and the names that answer SQL
     * {@code NULL}) into {@code basePartitionValues}. Returns {@code basePartitionValues} unchanged
     * when no standard metadata names are bound.
     * <p>
     * Standard metadata names win on key collision: they are dedicated (the spec defines what
     * {@code _index} means; a layout cannot redefine it), so the constants overlay last.
     * {@code HivePartitionDetector} already renames colliding partition columns to
     * {@code _partition.*} upstream, so a collision here means a non-Hive path smuggled a
     * reserved key into the partition-value map — the overlay keeps the spec honest regardless.
     * {@code _file.*} keys cannot collide with standard names (disjoint namespace) and are
     * unaffected by the overlay order.
     */
    private Map<String, Object> mergeStandardMetadata(Map<String, Object> basePartitionValues) {
        // Any new standard-metadata name must also be added to
        // {@link ExternalMetadataColumns#PER_FILE_CONSTANT_NAMES} or this gate silently skips it.
        if (standardMetadataPerFileNames.isEmpty()) {
            return basePartitionValues;
        }
        Map<String, Object> stdConstants = ExternalMetadataColumns.extractPerFileConstants();
        Map<String, Object> merged = basePartitionValues != null ? new HashMap<>(basePartitionValues) : new HashMap<>();
        merged.putAll(stdConstants);
        return merged;
    }

    /**
     * Survivor maps omit {@code _file.path}, {@code _file.name}, and {@code _file.directory}.
     * Fill any of those that this read materialises from {@code filePath}. The shared map is not
     * mutated, and size / modified stay as the map already stores them.
     */
    private Map<String, Object> overlayFileLocation(Map<String, Object> partitionValues, StoragePath filePath) {
        return FileMetadataColumns.overlayLocation(mergeStandardMetadata(partitionValues), filePath, partitionColumnNames);
    }

    /**
     * Wraps {@code pages} in a {@link VirtualColumnIterator} when this factory has any virtual
     * partition / {@code _file.*} columns. The iterator allocates the constant blocks against
     * the producer {@link BlockFactory} ({@link ProducerMemory#blockFactory()}, never the driver-local factory wrapping
     * {@link org.elasticsearch.compute.data.LocalCircuitBreaker}). Returns
     * {@code pages} unchanged when there are no virtual columns to materialise — either the
     * dataset is unpartitioned, or the query projects no output columns at all (a zero-projection
     * {@code COUNT(*)} read, which forwards the reader's position-only pages untouched).
     */
    private CloseableIterator<Page> wrapWithVirtualColumns(
        CloseableIterator<Page> pages,
        Map<String, Object> partitionValuesForFile,
        @Nullable BlockFactory producerFactory
    ) {
        // Two independent skip axes. The DATASET axis: an unpartitioned dataset has no virtual
        // columns to materialise. The OUTPUT axis: a zero-projection read (a bare STATS COUNT(*),
        // whose argument is a literal and so references no columns) has an empty output schema —
        // there is no slot to render a partition column into, and the iterator's constructor
        // rejects an empty fullOutput. In both cases forwarding the reader's pages unchanged is
        // correct: the row count rides Page.getPositionCount(), and forwarding a page whole (rather
        // than narrowing it, the only reason inject must release surplus blocks) keeps every block
        // owned by its page, so nothing leaks even when a reader over-projects a zero projection to
        // the full file schema. This is the same passthrough the unpartitioned arm has always taken.
        // Testing `attributes` (the exact list handed to the iterator as fullOutput) rather than
        // `queryDataSchema` is deliberate: COUNT(partition_col) / KEEP partition_col project the
        // partition column, so `attributes` is non-empty there and the wrap still runs as required.
        if (partitionColumnNames.isEmpty() || attributes.isEmpty()) {
            return pages;
        }
        return new VirtualColumnIterator(pages, attributes, partitionColumnNames, partitionValuesForFile, producerFactory);
    }

    /**
     * The driver's request-level root factory, whose thread-safe breaker {@link ProducerMemory} reserves from.
     * Producers allocate from {@link ProducerMemory#blockFactory()}, not from this one directly.
     */
    @Nullable
    static BlockFactory producerBlockFactory(DriverContext driverContext) {
        BlockFactory factory = driverContext.blockFactory();
        return factory == null ? null : factory.parent();
    }

    /**
     * Binds {@code reader} to the producer-thread factory immediately before a read. Node-level
     * caches stay on the registry singleton. Page and per-read sample allocations go to this factory
     * once the format overrides {@link FormatReader#withBlockFactory}; otherwise this is a no-op.
     * When that wither returns a copy, the pre-bind mint ({@code withReadConfig} / {@code wrapForObject})
     * is closed so it is not dropped unclosed. {@code null} is a no-op (tests that mock a
     * {@link DriverContext} without one).
     */
    private FormatReader bindProducerFactory(FormatReader reader, @Nullable BlockFactory factory) {
        FormatReader bound = reader.withBlockFactory(factory);
        if (bound != reader) {
            closeMinted(reader);
        }
        return bound;
    }

    @Nullable
    private static CircuitBreaker producerBreaker(@Nullable BlockFactory factory) {
        return factory == null ? null : factory.breaker();
    }

    private static CircuitBreaker streamingBreaker(@Nullable BlockFactory producerFactory) {
        CircuitBreaker breaker = producerBreaker(producerFactory);
        if (breaker == null) {
            throw new IllegalArgumentException("streaming parse requires a block factory");
        }
        return breaker;
    }

    /**
     * Index of {@link ColumnExtractor#ROW_POSITION_COLUMN} in {@code projectedColumns} (the
     * post-projection, pre-virtual-column channel layout); {@code -1} when the column is absent.
     * Used by deferred-extraction wiring to know which channel the encoder must rewrite.
     */
    private static int rowPositionChannelIndex(List<String> projectedColumns) {
        return SyntheticColumns.rowPositionIndexInNames(projectedColumns);
    }

    /**
     * Performs the deferred-extraction handshake when active and the projection contains
     * {@link ColumnExtractor#ROW_POSITION_COLUMN}: registers the iterator's matching
     * {@link ColumnExtractor} with the driver's {@link SourceExtractors} and hands the assigned
     * id back to the iterator via {@link ColumnExtractorProducer#setExtractorId(int)} so it can
     * pre-encode every {@code _rowPosition} value it emits. Returns {@code pages} unchanged in
     * every case — there is no per-page wrapper iterator on the deferred path. Off the deferred
     * path, or when the optimizer hasn't injected {@code _rowPosition}, the call is a no-op.
     * <p>
     * Historically this method wrapped {@code pages} in an {@code EncodingRowRefIterator} that
     * rebuilt the {@code _rowPosition} block on every page; pushing the encoding into the
     * iterator removes a per-page allocation and a thread-safety hazard around the local
     * circuit breaker.
     */
    private CloseableIterator<Page> wrapWithEncoderIfNeeded(
        CloseableIterator<Page> pages,
        List<String> projectedColumns,
        DriverContext driverContext
    ) throws IOException {
        if (deferredExtraction == false) {
            // No paired extract operator: no registry, no refcount, nothing to decode downstream.
            // A ColumnExtractorAware reader's iterator still ORs the installed high bits into every
            // _rowPosition value, so install zero — the unencoded form — whenever the channel is
            // projected for plain _file.record_ref composition (which masks high bits anyway).
            // Gate on the READER capability, not the iterator: stats/schema wrappers implement
            // ColumnExtractorProducer as blind pass-throughs that throw when the delegate isn't one.
            if (formatReader instanceof ColumnExtractorAware
                && rowPositionChannelIndex(projectedColumns) >= 0
                && pages instanceof ColumnExtractorProducer producer) {
                producer.setExtractorId(0);
            }
            return pages;
        }
        int rpChannel = rowPositionChannelIndex(projectedColumns);
        if (rpChannel < 0) {
            // Optimizer hasn't injected _rowPosition into the projection. This can happen on
            // sub-plans the rule chose not to rewrite (e.g. no TopN above this source). Pass
            // through unchanged.
            return pages;
        }
        // Producer handshake: the iterator that emitted the synthetic _rowPosition is also the
        // authority on its addressing space (full file, range-restricted row groups, etc.). Use
        // its produced extractor so the lookup table is scoped exactly the same way as the
        // running counter — see {@link ColumnExtractor} for the contract this preserves. We
        // register the extractor first, then hand its id back to the iterator: from this point
        // on every page the iterator returns carries already-encoded values, no wrapping needed.
        if (pages instanceof ColumnExtractorProducer producer) {
            int id = registerExtractorFromProducer(producer, driverContext);
            producer.setExtractorId(id);
            return pages;
        }
        throw new IllegalStateException(
            "deferred extraction enabled but reader iterator ["
                + pages.getClass().getName()
                + "] does not implement ColumnExtractorProducer"
        );
    }

    /**
     * Applies the reader's {@link RowPositionStrategy} to {@code pages}. The strategy decides whether
     * the inner iterator already carries the {@code _rowPosition} column ({@link
     * org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy} — no-op), needs a
     * NULL splice ({@link org.elasticsearch.xpack.esql.datasources.spi.NullSpliceRowPositionStrategy}),
     * or some future shape. The dispatcher does not switch on reader type: it asks the reader for its
     * strategy and invokes {@code apply} polymorphically.
     */
    private static CloseableIterator<Page> applyRowPositionStrategy(
        FormatReader reader,
        CloseableIterator<Page> pages,
        List<String> projectedColumns
    ) {
        // Pre-compute the slot index once per reader.read() — strategies inspect a primitive
        // instead of walking projectedColumns per apply(). Returns -1 when _rowPosition is not
        // in the projection, which strategies short-circuit on.
        int rowPositionSlot = SyntheticColumns.rowPositionIndexInNames(projectedColumns);
        return reader.rowPositionStrategy().apply(pages, rowPositionSlot);
    }

    /**
     * Translates the unified query projection (column names in unified-schema shape, identical for every
     * file in the query) into a per-file query projection (the subset present in this file's schema,
     * ordered to match the file's natural layout).
     * <p>
     * Under UBN the unified projection may name columns that are missing from a given file. Handing
     * those names to the reader would throw "Column not found in schema"; the reader is the wrong
     * place to handle missing columns. The {@link SchemaAdaptingIterator} wrapping the reader output
     * does the null-filling via the per-file {@code ColumnMapping}. This narrowing matches the
     * adapter's input contract: the reader produces only columns that exist in the file, in the
     * file's natural order.
     * <p>
     * Under FFW and STRICT (and single-file), {@code perFileReadSchema} either equals or contains
     * every name in {@code queryProjection}, so the result equals {@code queryProjection} (modulo
     * order). When {@code perFileReadSchema} is null (no pin from the coordinator), the original
     * projection passes through unchanged.
     * <p>
     * A read that expands is different. The query's columns below a column to expand, such as {@code items.qty}, are kept
     * even though the read schema does not list them. The reader fills them from the elements. The result then keeps the
     * query's order, also when the query reads no column below one to expand.
     *
     * @param expandedColumns empty when the read expands nothing
     * @param renames the declared renames, which give a query column's name in the file
     */
    static List<String> perFileQueryProjection(
        List<String> queryProjection,
        @Nullable List<DatasetField> perFileReadSchema,
        List<DatasetField> expandedColumns,
        Map<String, String> renames
    ) {
        if (perFileReadSchema == null || perFileReadSchema.isEmpty() || queryProjection == null || queryProjection.isEmpty()) {
            return queryProjection;
        }
        Set<String> wanted = new HashSet<>(queryProjection);
        List<String> result = new ArrayList<>(Math.min(queryProjection.size(), perFileReadSchema.size()));
        if (expandedColumns.isEmpty() == false) {
            // Keep the query's order. Columns below a column to expand are not file columns, so the file's order cannot place
            // them. A split with no column mapping takes the page as the reader returns it.
            Set<String> inFile = new HashSet<>();
            for (DatasetField attr : perFileReadSchema) {
                inFile.add(attr.name());
            }
            for (String name : queryProjection) {
                if (inFile.contains(name) || ExpandedColumns.isBelow(expandedColumns, name, renames)) {
                    result.add(name);
                }
            }
        } else {
            for (DatasetField attr : perFileReadSchema) {
                if (wanted.contains(attr.name())) {
                    result.add(attr.name());
                }
            }
        }
        // The synthetic deferred-extraction signal is never present in the file's read schema (it
        // is optimizer-inserted and resolved at read time by the format reader). Preserve it at the
        // tail of the per-file projection so the reader's _rowPosition emission path fires for
        // every file, regardless of how many of the user's data columns the file is missing.
        if (wanted.contains(ColumnExtractor.ROW_POSITION_COLUMN)) {
            // Defensive: only append once. If a future caller decides _rowPosition should also be
            // present in perFileReadSchema, the loop above would already have added it and we
            // skip the appender to keep the projection unique.
            if (result.contains(ColumnExtractor.ROW_POSITION_COLUMN) == false) {
                result.add(ColumnExtractor.ROW_POSITION_COLUMN);
            }
        }
        return result;
    }

    /**
     * Returns {@code attributes} without the synthetic deferred-extraction marker so a reader's
     * {@code resolvedAttributes} / {@code readSchema} reflect only real file columns. Returns the
     * input list unchanged when the marker is absent (deferred extraction off, or the optimizer
     * never injected the synthetic), so callers without deferred extraction pay nothing.
     * <p>
     * Package-private for unit tests.
     */
    static List<Attribute> stripRowPosition(List<Attribute> attributes) {
        if (attributes == null || attributes.isEmpty()) {
            return attributes;
        }
        int idx = -1;
        for (int i = 0; i < attributes.size(); i++) {
            if (ColumnExtractor.ROW_POSITION_COLUMN.equals(attributes.get(i).name())) {
                idx = i;
                break;
            }
        }
        if (idx < 0) {
            return attributes;
        }
        List<Attribute> result = new ArrayList<>(attributes.size() - 1);
        for (int i = 0; i < attributes.size(); i++) {
            if (i != idx) {
                result.add(attributes.get(i));
            }
        }
        return result;
    }

    private CloseableIterator<Page> adaptSchema(
        CloseableIterator<Page> pages,
        ColumnMapping mapping,
        @Nullable BlockFactory producerFactory,
        @Nullable List<DatasetField> perFileReadSchema,
        @Nullable List<String> perFileCols,
        @Nullable Consumer<String> informationalWarningSink,
        @Nullable ColumnarRowDropHelper dropHelper
    ) {
        // Empty queryDataSchema = no data columns projected (COUNT(*), _file.*-only, or a TopN with
        // all data columns deferred to _rowPosition): nothing to reshape, and the full-width mapping
        // would trip SchemaAdaptingIterator's size-vs-width guard. Treat it like identity and pass the
        // pages through (deferred extraction is handled in wrapWithEncoderIfNeeded).
        if (mapping == null || queryDataSchema.isEmpty()) {
            return pages;
        }
        // Name-driven realign: the mapping that arrived may still be unified-width, file-natural,
        // or ordered by unified schema, while the iterator emits queryDataSchema. Width equality
        // is not a sufficient proxy (Hive partition keys that are not last keep width and still
        // index into the unprojected page). alignToQuery is correct for the equal-width case too.
        assert perFileCols != null : "perFileQueryProjection always yields a list when a mapping is present";
        mapping = ColumnMapping.alignToQuery(queryDataSchema, perFileReadSchema, perFileCols);
        // Identity mappings are no longer short-circuited here: SchemaAdaptingIterator validates
        // output block element types on every page, catching reader bugs (wrong block type for a
        // declared column) before they reach a consumer that casts and throws a bare
        // ClassCastException with no column name. The overhead is O(columns) per page —
        // ref-counting for identity slots plus the type check — which is negligible.
        // The reader appends the synthetic {@link ColumnExtractor#ROW_POSITION_COLUMN} to the
        // per-file projection whenever the query projection carries it — for deferred extraction
        // AND for plain _file.record_ref composition (see {@link #perFileQueryProjection}).
        // Its input slot is its position in the per-file projection: the reader emits blocks in
        // projection order, so this index addresses the reader's output page directly. Deriving
        // the slot from the deferred flag or from {@code mapping.width()} is wrong on both arms:
        // non-deferred readers also emit the channel (dropping it here starves the downstream
        // VirtualColumnIterator of a block it counts on), and width() is the OUTPUT width, which
        // diverges from the input slot whenever the file is missing query columns under UBN.
        int rowPositionInputIndex = SyntheticColumns.rowPositionIndexInNames(perFileCols);
        // Per-file source types are only needed to disambiguate LongBlock under a KEYWORD cast.
        // Every other cast path is self-contained and ignores the array, so we skip the lookup
        // for mappings that have no KEYWORD slots — i.e. virtually every file split outside the
        // UBN cross-type-drift path.
        DataType[] perFileColumnTypes = mapping.hasKeywordCast()
            ? ColumnMapping.buildPerFileColumnTypes(perFileReadSchema, perFileCols)
            : null;
        // Use the producer-thread factory: SchemaAdaptingIterator allocates null-fill / cast
        // blocks while the reader is draining pages off the generic pool, off the driver thread.
        return new SchemaAdaptingIterator(
            pages,
            queryDataSchema.attributes(),
            mapping,
            producerFactory,
            rowPositionInputIndex,
            perFileColumnTypes,
            informationalWarningSink,
            dropHelper
        );
    }

    /**
     * Returns a format reader with an adapted pushed filter for this mapping, or the original
     * reader if no adaptation is needed. The mapping must already be query-width (as
     * {@link ColumnMapping#mapFilters} indexes {@code queryDataSchema} by mapping slot).
     */
    FormatReader readerForMapping(@Nullable ColumnMapping mapping) {
        FormatReader reader = formatReader;
        if (pushedExpressions.isEmpty() == false && pushdownSupport != null && mapping != null) {
            List<Expression> adapted = mapping.mapFilters(pushedExpressions, queryDataSchema);
            if (adapted != pushedExpressions) {
                if (adapted.isEmpty()) {
                    // Every adapted conjunct was dropped — typically because this file has a one-way
                    // widening cast (e.g. int32→KEYWORD) and every conjunct referenced that column.
                    // Do NOT clear the filter entirely: YES-pushed conjuncts on non-cast (including
                    // missing) columns were removed from FilterExec and must still be enforced by
                    // the reader. YES conjuncts that reference a cast column of this file cannot be
                    // evaluated against pre-cast physical blocks and are already retained in
                    // FilterExec via castConjuncts, so exclude them here.
                    Set<String> castColumns = mapping.castColumnNames(queryDataSchema);
                    List<Expression> yesConjuncts = pushedExpressions.stream()
                        .filter(e -> pushdownSupport.canPush(physicalForCanPush(e)) == FilterPushdownSupport.Pushability.YES)
                        .filter(e -> castColumns.isEmpty() || e.references().stream().noneMatch(r -> castColumns.contains(r.name())))
                        .toList();
                    reader = applyPushedFilter(yesConjuncts);
                } else {
                    // adapted is logical (mapFilters + queryDataSchema); physicalize it so the re-minted opaque
                    // predicate references the file's physical columns, matching the plan-time mint.
                    reader = applyPushedFilter(adapted);
                }
            }
        }
        return readerWithDynamicThreshold(reader);
    }

    /**
     * Physicalizes {@code logicalExprs}, re-mints them through {@link #pushdownSupport}, and
     * returns a reader variant carrying the resulting pushed filter, or one with no filter when
     * nothing pushes. Shared by both branches of {@link #readerForMapping}.
     */
    private Expression physicalForCanPush(Expression logicalExpr) {
        if (renames.isEmpty()) {
            return logicalExpr;
        }
        return PhysicalNames.translateExpressionNames(List.of(logicalExpr), renames).get(0);
    }

    private FormatReader applyPushedFilter(List<Expression> logicalExprs) {
        if (logicalExprs.isEmpty()) {
            return formatReader.withPushedFilter(null);
        }
        List<Expression> physical = PhysicalNames.translateExpressionNames(logicalExprs, renames);
        // Same invariant as the plan-time mint: no logical rename-source name may reach the reader's filter.
        assert PhysicalNames.noLogicalNamesRemain(
            physical.stream().flatMap(e -> e.references().stream()).map(Attribute::name).toList(),
            renames
        ) : "logical rename-source name leaked into the re-minted pushed filter: " + physical;
        FilterPushdownSupport.PushdownResult result = pushdownSupport.pushFilters(physical);
        return result.hasPushedFilter() ? formatReader.withPushedFilter(result.pushedFilter()) : formatReader.withPushedFilter(null);
    }

    /**
     * Returns a format reader with an adapted pushed filter for this file, or the original reader
     * if no adaptation is needed. Adaptation is needed when the file has missing columns and
     * pushed expressions reference those columns.
     *
     * @param operatorReader the per-operator minted reader to use as the base for any new forks
     */
    private FormatReader readerForFile(FileSplit fileSplit, FormatReader operatorReader) {
        // Stamp how THIS file is read, from the split's own coordinator-minted schema. Deliberately not from the
        // schema handed to the reader below: that one is physicalized and narrowed to the per-file projection, so a
        // value derived from it would not match the coordinator's.
        // Filter adaptation uses the query-width mapping. An empty queryDataSchema (COUNT(*),
        // metadata-only) skips adaptSchema and must not hand mapFilters a unified-width mapping.
        FormatReader reader = readerForMapping(queryDataSchema.isEmpty() ? null : fileSplit.columnMapping()).withReadConfig(
            readConfigFingerprinter.apply(fileSplit.readSchema())
        );
        return wrapForObject(reader, fileSplit.path().objectName());
    }

    /**
     * Wraps the already-configured reader with this object's compression codec. Does not allocate a fresh
     * inner via {@link FormatReaderRegistry#byNameForObject}. No-op when the builder was given no registry.
     */
    private FormatReader wrapForObject(FormatReader reader, String objectName) {
        if (formatReaderRegistry == null || objectName == null || objectName.isEmpty()) {
            return reader;
        }
        return formatReaderRegistry.wrapForObject(reader, objectName);
    }

    /** Node-wide I/O byte tickets for extra SPPC chunk buffers; {@code null} when the registry has none. */
    @Nullable
    private NodeByteBudget nodeByteBudget() {
        return formatReaderRegistry == null ? null : formatReaderRegistry.nodeByteBudget();
    }

    @Nullable
    private static String objectNameOf(@Nullable StorageObject storageObject) {
        if (storageObject == null) {
            return null;
        }
        StoragePath objectPath = storageObject.path();
        return objectPath == null ? null : objectPath.objectName();
    }

    /** Whether planning installed a numeric or {@code BYTES_REF} TopN threshold supplier for this factory. */
    private boolean thresholdInstalled() {
        return thresholdSupplier != null || minCompetitiveSupplier != null;
    }

    /**
     * The shared TopN threshold for this factory's readers, built on first active use and torn down
     * by {@link #closeDynamicThreshold()} once the last operator hold is released. Returns
     * {@code null} when no threshold supplier is installed, before the first {@link #get} call
     * ({@link #OPERATOR_UNSTARTED}), and once the factory has reached {@link #OPERATOR_CLOSED}:
     * building the threshold acquires a reference on the TopN side channel, and outside the active
     * window no {@link #releaseOperator} will run {@link #closeDynamicThreshold()}. Unstarted and
     * closed probes skip the factory monitor entirely; active probes recheck {@link #operatorRefCount}
     * under the same monitor {@link #closeDynamicThreshold()} takes so a caller either observes
     * {@code <= 0} and builds nothing, or builds before the closer tears it down.
     */
    @Nullable
    private DynamicThreshold dynamicThreshold() {
        DynamicThreshold threshold = cachedThreshold;
        if (threshold != null || thresholdInstalled() == false) {
            return threshold;
        }
        int state = operatorRefCount.get();
        if (state <= 0) {
            if (state < 0 && logger.isDebugEnabled()) {
                logger.debug(
                    () -> "threshold probe after the last operator hold was released; not building a threshold for [" + path + "]",
                    new IllegalStateException("late threshold probe")
                );
            }
            return null;
        }
        synchronized (this) {
            threshold = cachedThreshold;
            if (threshold == null) {
                int holds = operatorRefCount.get();
                if (holds <= 0) {
                    if (holds < 0 && logger.isDebugEnabled()) {
                        logger.debug(
                            () -> "threshold probe after the last operator hold was released; not building a threshold for [" + path + "]",
                            new IllegalStateException("late threshold probe")
                        );
                    }
                    return null;
                }
                if (thresholdColumnName == null) {
                    throw new IllegalStateException("threshold descriptor is incomplete");
                }
                if (thresholdSupplier != null) {
                    if (thresholdElementType == null) {
                        throw new IllegalStateException("numeric threshold descriptor is incomplete");
                    }
                    threshold = new DynamicThreshold(
                        PhysicalNames.translate(thresholdColumnName, renames),
                        thresholdElementType,
                        thresholdAscending,
                        thresholdNullsFirst,
                        thresholdSupplier.get()
                    );
                } else if (minCompetitiveSupplier != null) {
                    if (thresholdElementType == null) {
                        throw new IllegalStateException("min competitive threshold descriptor is incomplete");
                    }
                    threshold = new DynamicThreshold(
                        PhysicalNames.translate(thresholdColumnName, renames),
                        thresholdElementType,
                        thresholdAscending,
                        thresholdNullsFirst,
                        minCompetitiveSupplier.get()
                    );
                }
                cachedThreshold = threshold;
            }
            return threshold;
        }
    }

    /**
     * Whether the readers can stop opening units: the TopN threshold reports no further
     * candidates, the pushed/observed LIMIT is exhausted, or a threshold is installed and the
     * factory has reached {@link #OPERATOR_CLOSED}. Before the first {@link #get} call
     * ({@link #OPERATOR_UNSTARTED}), probes skip threshold creation and fall through to the
     * limiter rather than treating an unstarted factory as closed (a listing prefetch kicked
     * during planning can probe while {@link #operatorRefCount} is still zero).
     * Package-private so tests can issue a probe after the last operator hold was released (see
     * {@link #dynamicThreshold()}).
     */
    boolean noFurtherCandidates() {
        if (thresholdInstalled()) {
            int state = operatorRefCount.get();
            if (state < 0) {
                return true;
            }
            if (state > 0) {
                DynamicThreshold threshold = dynamicThreshold();
                if (threshold != null) {
                    if (threshold.noFurtherCandidates()) {
                        return true;
                    }
                } else if (operatorRefCount.get() < 0) {
                    return true;
                }
            }
        }
        Limiter limiter = activeRampLimiter();
        return limiter != null && limiter.remaining() == 0;
    }

    /**
     * Checks {@link #noFurtherCandidates()} and closes any paged {@link ExternalSliceQueue}
     * immediately so TopN dominance or satisfied LIMIT drops prefetches and refunds page leases
     * without waiting for the last driver operator close. Must not be called while holding
     * {@code sliceQueue}'s monitor or {@code this} monitor.
     */
    private boolean stopIfNoFurtherCandidates() {
        if (noFurtherCandidates() == false) {
            return false;
        }
        if (sliceQueue != null) {
            sliceQueue.close();
        }
        return true;
    }

    /**
     * Row cap to hand a reader that is about to open a unit already gated by
     * {@link #noFurtherCandidates()}. Strict pushed LIMIT may prefetch-clip at
     * {@code remaining()}. Non-strict policies ({@code skip_row}) pass
     * {@link FormatReader#NO_LIMIT} so adapter drops after the reader can still
     * fill N; the producer limiter charges in {@code deliverPage}. The slice-queue
     * text/CSV path keeps {@link FormatReader#NO_LIMIT} regardless.
     */
    int sourceReaderRowLimit() {
        if (sourceLimiter == null || errorPolicy.isStrict() == false) {
            return FormatReader.NO_LIMIT;
        }
        return sourceLimiter.remaining();
    }

    /**
     * Effective per-reader open-segment window. A pushed LIMIT ({@code hasPushedLimit}) skips parallel parsing and
     * keeps one segment open per reader; an observed downstream LIMIT without a pushed LIMIT
     * ({@code hasObservedLimit}) caps to {@link #FILTERED_LIMIT_SEGMENT_WINDOW}; everything else uses the configured
     * cap.
     */
    public static int effectiveOpenSegmentWindow(boolean hasPushedLimit, boolean hasObservedLimit, int maxConcurrentOpenSegments) {
        if (hasPushedLimit) {
            return 1;
        }
        int configured = Math.max(1, maxConcurrentOpenSegments);
        return hasObservedLimit ? Math.min(FILTERED_LIMIT_SEGMENT_WINDOW, configured) : configured;
    }

    /**
     * Open-segment window for this operator.
     */
    private int parallelParseWindow() {
        return effectiveOpenSegmentWindow(sourceLimiter != null, observedLimiter != null, maxConcurrentOpenSegments);
    }

    private FormatReader readerWithDynamicThreshold(FormatReader reader) {
        DynamicThreshold threshold = dynamicThreshold();
        if (threshold != null && reader instanceof DynamicThresholdAware aware) {
            return aware.withDynamicThreshold(threshold);
        }
        return reader;
    }

    private synchronized void closeDynamicThreshold() {
        DynamicThreshold threshold = cachedThreshold;
        cachedThreshold = null;
        if (threshold != null) {
            IOUtils.closeWhileHandlingException(threshold);
        }
    }

    private void startSliceQueueRead(
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ProducerMemory memory,
        FormatReader operatorReader,
        @Nullable FormatReadCounters formatCounters
    ) {
        ActionListener<Void> finishBuffer = ActionListener.assertOnce(ActionListener.wrap(v -> {
            buffer.finish(false);
            driverContext.removeAsyncAction();
            releaseOperator();
        }, e -> {
            buffer.onFailure(e);
            driverContext.removeAsyncAction();
            releaseOperator();
        }));
        buffer.setSplitsTotal(sliceQueue.totalSlices());
        ProducerState state = new ProducerState(
            sliceQueue,
            null,
            null,
            buffer,
            driverContext,
            memory.blockFactory(),
            operatorReader,
            formatCounters
        );
        try {
            submitSliceQueueProducer(state, finishBuffer);
        } catch (Exception e) {
            finishBuffer.onFailure(e);
        }
    }

    /**
     * Starts the producer immediately, parks it until a filtered-LIMIT slot opens, or completes
     * it without I/O once the LIMIT is exhausted. A pushed LIMIT without a pushed filter and full
     * scans skip the ramp: every {@link #get(DriverContext)} submits as before.
     */
    private void submitSliceQueueProducer(ProducerState state, ActionListener<Void> finishBuffer) {
        if (filteredLimitRamp() == false) {
            // Initial submit is not force-execution: a saturated esql_worker can reject start-of-slice.
            // Park resumes (executeProducer) are force-execution; T8 covers resume only.
            executeProducer(state, finishBuffer, () -> runProducerLoop(state, finishBuffer), false);
            return;
        }
        ActionListener<Void> started = ActionListener.runAfter(finishBuffer, this::onFilteredLimitProducerFinished);
        ParkedProducer candidate = new ParkedProducer(state, finishBuffer);
        FilteredLimitReaderRamp.Submit submit = readerRamp.submit(candidate, stopIfNoFurtherCandidates() || state.buffer.noMoreInputs());
        switch (submit) {
            case START -> {
                try {
                    executeProducer(state, started, () -> runProducerLoop(state, started), false);
                } catch (Exception e) {
                    started.onFailure(e);
                }
            }
            case SKIP -> candidate.finishBuffer().onResponse(null);
            case PARK -> {
                // Cap is full. Candidate stays queued until a drain starts or skips it.
            }
        }
    }

    /**
     * Whether splits open through the filtered-LIMIT reader ramp, because nothing tells the source how many rows it must
     * scan: either no LIMIT was pushed and a downstream LIMIT is observed (a filter stays above the source), or the
     * pushed LIMIT sits behind a pushed filter ({@link #limitBehindPushedFilter}).
     */
    private boolean filteredLimitRamp() {
        return sourceLimiter == null ? observedLimiter != null : limitBehindPushedFilter;
    }

    private void onFilteredLimitProducerFinished() {
        if (filteredLimitRamp() == false) {
            return;
        }
        FilteredLimitReaderRamp.Drain<ParkedProducer> drain = readerRamp.onProducerFinished();
        dispatchParked(drain.toStart(), drain.toSkip());
    }

    /**
     * A unit finished and the LIMIT (observed, or pushed behind a pushed filter) still wants rows,
     * so open more of the parked drivers. Doubling (rather than +1) is what lets a selective filter reach
     * {@code task_concurrency} without waiting out one split per extra reader. Two such widenings that
     * accept no new hits start the rest at once.
     */
    private void maybeRampAfterUnit(ProducerState state) {
        if (filteredLimitRamp() == false || stopIfNoFurtherCandidates()) {
            return;
        }
        // A pushed LIMIT is charged in deliverPage. An observed one is not until LimitOperator sees the page:
        // read size() before outstandingEmitted, as pollPage raises the latter before dropping the former.
        boolean uncharged = sourceLimiter == null && (state.buffer.size() > 0 || outstandingEmitted.get() > 0);
        FilteredLimitReaderRamp.Drain<ParkedProducer> drain = readerRamp.onUnitEof(uncharged);
        dispatchParked(drain.toStart(), drain.toSkip());
    }

    /** Limiter the ramp watches. Pushed LIMIT wins over the downstream observed one. */
    @Nullable
    private Limiter activeRampLimiter() {
        return sourceLimiter != null ? sourceLimiter : observedLimiter;
    }

    private void onPageEmitted() {
        outstandingEmitted.incrementAndGet();
    }

    /**
     * LimitOperator has charged the previous page ({@code pendingPagePolled} handshake). Remaining
     * is current; a parked refill can decide whether another LIST is needed.
     */
    private void onDriverPageCharged() {
        outstandingEmitted.decrementAndGet();
        notifyCaughtUp();
        onFilteredLimitPagePolled();
    }

    private boolean allBuffersEmpty() {
        for (AsyncExternalSourceBuffer buffer : liveBuffers) {
            if (buffer.size() > 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * Empty-buffer before outstanding: {@code pollPage} increments outstanding, then drops
     * {@code size()}. Reading outstanding first lets a producer see 0, then empty, and LIST
     * while the page is still on its way to Limit.
     */
    private boolean isCaughtUp() {
        if (sliceQueue != null && sliceQueue.claimed() > 0) {
            return false;
        }
        if (allBuffersEmpty() == false) {
            return false;
        }
        return outstandingEmitted.get() == 0;
    }

    private void notifyCaughtUp() {
        if (isCaughtUp() == false) {
            return;
        }
        SubscribableListener<Void> toNotify;
        synchronized (caughtUpLock) {
            if (isCaughtUp() == false) {
                return;
            }
            toNotify = caughtUp;
            caughtUp = null;
        }
        if (toNotify != null) {
            toNotify.onResponse(null);
        }
    }

    private SubscribableListener<Void> waitUntilCaughtUp() {
        if (isCaughtUp()) {
            return SubscribableListener.newSucceeded(null);
        }
        synchronized (caughtUpLock) {
            if (isCaughtUp()) {
                return SubscribableListener.newSucceeded(null);
            }
            if (caughtUp == null) {
                caughtUp = new SubscribableListener<>();
            }
            return caughtUp;
        }
    }

    private void onFilteredLimitPagePolled() {
        FilteredLimitReaderRamp.Drain<ParkedProducer> drain = readerRamp.onProcessedPage();
        if (drain.isEmpty()) {
            return;
        }
        try {
            producerExecutor.execute(() -> dispatchParked(drain.toStart(), drain.toSkip()));
        } catch (Exception e) {
            dispatchParked(drain.toStart(), drain.toSkip());
        }
    }

    void setFilteredLimitRampProgressPages(int pages) {
        if (operatorRefCount.get() != OPERATOR_UNSTARTED) {
            throw new IllegalStateException("filtered limit ramp progress pages must be set before source operators are created");
        }
        readerRamp.setProgressPages(pages);
    }

    int filteredLimitRampCap() {
        return readerRamp.cap();
    }

    /** Whether this factory opens splits through the filtered-LIMIT reader ramp. Visible for tests. */
    boolean filteredLimitRampEnabled() {
        return filteredLimitRamp();
    }

    int filteredLimitParkedCount() {
        return readerRamp.parkedCount();
    }

    /** Visible for tests waiting for {@code quiesceThenRefill} to park on {@link #caughtUp}. */
    boolean hasCaughtUpWaiter() {
        synchronized (caughtUpLock) {
            return caughtUp != null;
        }
    }

    private void dispatchParked(List<ParkedProducer> toStart, List<ParkedProducer> toSkip) {
        for (ParkedProducer parked : toSkip) {
            parked.finishBuffer().onResponse(null);
        }
        for (ParkedProducer parked : toStart) {
            ActionListener<Void> started = ActionListener.runAfter(parked.finishBuffer(), this::onFilteredLimitProducerFinished);
            try {
                executeProducer(parked.state(), started, () -> runProducerLoop(parked.state(), started), false);
            } catch (Exception e) {
                started.onFailure(e);
            }
        }
    }

    private record ParkedProducer(ProducerState state, ActionListener<Void> finishBuffer) {}

    /**
     * Multi-file read path (legacy, non-slice-queue). Per-file {@link ColumnMapping} still arrives
     * via {@code schemaMap}. {@link #openNextMultiFile} realigns it to {@code queryDataSchema} and
     * runs the same filter adaptation as the slice-queue path ({@link #readerForMapping}) before
     * the reader sees {@code pushedExpressions}.
     */
    private void startMultiFileRead(
        List<String> projectedColumns,
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ProducerMemory memory,
        FormatReader operatorReader,
        @Nullable FormatReadCounters formatCounters
    ) {
        ActionListener<Void> completionListener = ActionListener.assertOnce(ActionListener.wrap(v -> {
            buffer.finish(false);
            driverContext.removeAsyncAction();
            releaseOperator();
        }, e -> {
            buffer.onFailure(e);
            driverContext.removeAsyncAction();
            releaseOperator();
        }));
        buffer.setSplitsTotal(fileList.fileCount());
        ProducerState state = new ProducerState(
            null,
            fileList,
            projectedColumns,
            buffer,
            driverContext,
            memory.blockFactory(),
            operatorReader,
            formatCounters
        );
        state.schemaInfo = schemaMap;
        try {
            // Initial submit is not force-execution. Park resumes are; T8 covers resume only.
            executeProducer(state, completionListener, () -> runProducerLoop(state, completionListener), false);
        } catch (Exception e) {
            completionListener.onFailure(e);
        }
    }

    /**
     * Producer-loop state. One instance per producer path (slice-queue OR multi-file).
     * Tracks iteration position across splits/leaves/files, the currently active page iterator,
     * and the shared outputs (buffer + DriverContext).
     * <p>
     * {@code pages} is assigned on {@code esql_external_io} then read on {@code esql_worker}.
     * The handoff is {@code producerExecutor.execute} after the open (happens-before). Duplicate
     * signals during an open fail via {@link #opening} rather than racing two assigns.
     */
    private static final class ProducerState {
        @Nullable
        final ExternalSliceQueue queue;
        @Nullable
        final FileList fileList;
        @Nullable
        final List<String> projectedColumns;
        final AsyncExternalSourceBuffer buffer;
        final DriverContext driverContext;
        /**
         * The operator's producer factory from {@link ProducerMemory#blockFactory()}: thread-safe, charging the
         * operator's own reserve. Never the driver-local factory wrapping
         * {@link org.elasticsearch.compute.data.LocalCircuitBreaker}. Null when tests mock a {@link DriverContext}
         * with no factory.
         */
        @Nullable
        final BlockFactory producerBlockFactory;
        /**
         * The factory's shared reader instance. Used as the base for per-file withers (pushed filter,
         * read config) but does not hold per-operator counters — those flow through
         * {@link FormatReadContext#readCounters()}, owned by {@link #formatCounters}.
         */
        final FormatReader operatorReader;
        /**
         * Per-operator counter struct, or {@code null} when the format reader does not participate
         * in instrumentation. Owned here; readers write into it via {@link FormatReadContext#readCounters()}.
         * {@link #snapshotFormatReaderStatus(ProducerState)} reads the accumulated snapshot.
         */
        @Nullable
        final FormatReadCounters formatCounters;

        int fileIndex;
        @Nullable
        List<ExternalSplit> leaves;
        int leafIndex;
        /** Splits from {@link ExternalSliceQueue#nextSplit()} not yet {@link ExternalSliceQueue#releaseClaim()}ed. */
        final AtomicInteger holdingClaims = new AtomicInteger();
        @Nullable
        CloseableIterator<Page> pages;
        @Nullable
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo;
        @Nullable
        StoragePath lastRangeFilePath;
        @Nullable
        Object lastFileContext;
        @Nullable
        StoragePath lastSchemaPath;
        @Nullable
        List<DatasetField> lastBoundSchema;
        // The header columns last read for a split of a file with several, and that file: saves the re-read when
        // this operator opens consecutive splits of one file. A null value is a real answer; the path says it was read.
        @Nullable
        StoragePath lastHeaderPath;
        @Nullable
        List<String> lastHeaderColumns;
        // 1-based index of the split / file the producer is currently working on (0 = not started).
        int currentSplitIndex;
        /**
         * Exclusive producer run (non-reentrant). Each {@code doRun} installs a unique token.
         * Park and the post-open hop release that token before submitting the next task so an
         * already-done {@code addListener} (DIRECT) or a fast I/O completion cannot trip a false
         * overlap. The outer {@code finally} CAS uses the same token so it cannot steal a nested
         * run's slot. A second {@code doRun} that still finds a token is a bug: close and fail.
         */
        final AtomicReference<Object> producerRun = new AtomicReference<>();
        /** Terminal success or failure recorded; {@link #deliverProducerFailure} may still be pending. */
        final AtomicBoolean producerFinished = new AtomicBoolean();
        /** First overlap/IO failure; delivered once the resource owner has closed the iterator. */
        final AtomicReference<Exception> producerFailure = new AtomicReference<>();
        /** {@code onFailure} already fired; pairs with {@link #producerFailure}. */
        final AtomicBoolean producerNotified = new AtomicBoolean();
        /**
         * An open is in flight on {@code esql_external_io}. The run token is released for that hop
         * so the post-open drain can claim; this bit covers the gap so a duplicate signal cannot
         * start a second {@code advanceToNextUnit}.
         */
        final AtomicBoolean opening = new AtomicBoolean();
        /** Set when {@link ExternalSliceQueue#nextSplit()} is null but a listing page may still arrive. */
        @Nullable
        SubscribableListener<Void> refillSignal;
        /** True only when {@link #refillSignal} is an unfinished {@link ExternalSliceQueue#refill} wait. */
        boolean refillFromQueue;

        ProducerState(
            @Nullable ExternalSliceQueue queue,
            @Nullable FileList fileList,
            @Nullable List<String> projectedColumns,
            AsyncExternalSourceBuffer buffer,
            DriverContext driverContext,
            @Nullable BlockFactory producerBlockFactory,
            FormatReader operatorReader,
            @Nullable FormatReadCounters formatCounters
        ) {
            if ((queue == null) == (fileList == null)) {
                throw new IllegalArgumentException("ProducerState requires exactly one of queue or fileList");
            }
            this.queue = queue;
            this.fileList = fileList;
            this.projectedColumns = projectedColumns;
            this.buffer = buffer;
            this.driverContext = driverContext;
            this.producerBlockFactory = producerBlockFactory;
            this.operatorReader = operatorReader;
            this.formatCounters = formatCounters;
        }
    }

    private enum DrainResult {
        /** Hit EOF on the current iterator; caller should advance to the next unit. */
        EOF,
        /** Buffer is full; a callback is registered to resume the loop. */
        BLOCKED,
        /** Row limit exhausted or buffer finished; the whole producer is done. */
        DONE
    }

    /**
     * Single-step producer loop, split across two pools so the parser workers and the consumer that drains their
     * pages never contend for the same threads. When no unit is open it opens the next one on the read/parse
     * executor ({@code esql_external_io}) — that phase does the blocking {@code length()}/{@code computeSegments}
     * probes, and for uncompressed splits dispatches parser workers, all of which belong on the I/O pool.
     * Streaming iterators only admit a segmentator here; {@code newStream()} and parsers start later.
     * Then hands off to the (non-blocking) drain on the consumer executor ({@code esql_worker}). When a unit is
     * already open it drains directly on the consumer executor. Keeping the blocking open off the consumer pool
     * and the drain off the parser pool is what breaks the multi-file parallel-parse stall: a full I/O pool of
     * blocked parser workers can no longer starve the drain that must consume their pages.
     */
    private void runProducerLoop(ProducerState state, ActionListener<Void> completionListener) {
        if (state.opening.get()) {
            // Spurious signal while an open is on esql_external_io. Record the failure only;
            // the in-flight open owns the stream (often still a local) and delivers after close.
            markProducerFailed(state, new IllegalStateException("overlapping producer open"));
            return;
        }
        if (state.producerFinished.get()) {
            releaseProducerResources(state);
            deliverProducerFailure(state, completionListener);
            return;
        }
        if (state.pages == null) {
            openUnitThenDrain(state, completionListener);
        } else {
            drainCurrentUnit(state, completionListener);
        }
    }

    /**
     * Open phase (runs on the read/parse executor). Advances to the next unit — blocking {@code length()} /
     * {@code computeSegments} probes. Uncompressed splits also dispatch parser workers here; streaming
     * paths only admit a segmentator ({@code newStream()} and parsers start later). Then resumes the
     * drain on the consumer executor.
     * A {@code false} return from {@link #advanceToNextUnit} means the producer is exhausted (terminal success).
     */
    private void openUnitThenDrain(ProducerState state, ActionListener<Void> completionListener) {
        if (state.opening.compareAndSet(false, true) == false) {
            markProducerFailed(state, new IllegalStateException("overlapping producer open"));
            return;
        }
        // This task is handing off to the I/O pool; release so the post-open drain hop can claim
        // the run without a false overlap if that hop lands before onAfter.
        releaseProducerRun(state);
        AbstractRunnable openTask = new AbstractRunnable() {
            @Override
            protected void doRun() {
                boolean handedOff = false;
                try {
                    // Install the hard-cancel signal as the ambient StorageRetryCancellation scope for the blocking
                    // open probes (length()/computeSegments/reader open) so a parked storage retry/throttle backoff on
                    // the runtime read path aborts on cancel instead of sleeping out its budget. Mirrors the scope the
                    // coordinator installs in ExternalSourceResolver for discovery/resolution footer reads.
                    boolean opened;
                    while (true) {
                        opened = StorageRetryCancellation.callWithCancellation(state.buffer::readCancelled, () -> advanceToNextUnit(state));
                        if (opened) {
                            break;
                        }
                        SubscribableListener<Void> refill = state.refillSignal;
                        boolean refillFromQueue = state.refillFromQueue;
                        state.refillSignal = null;
                        state.refillFromQueue = false;
                        if (refill == null || stopIfNoFurtherCandidates() || state.buffer.noMoreInputs()) {
                            state.buffer.commitInFlightBytes();
                            snapshotFormatReaderStatus(state);
                            completeProducer(state, completionListener);
                            return;
                        }
                        if (refill.isDone() == false) {
                            if (refillFromQueue) {
                                state.queue.recordEmptyWait();
                            }
                            state.opening.set(false);
                            handedOff = true;
                            parkUntilReady(refill, state, completionListener);
                            return;
                        }
                        Holder<Exception> failure = new Holder<>();
                        refill.addListener(ActionListener.wrap(v -> {}, failure::set));
                        if (failure.get() != null) {
                            abortProducer(state, completionListener, failure.get());
                            return;
                        }
                        state.buffer.setSplitsTotal(state.queue.totalSlices());
                        emitPageWarnings(state);
                    }
                    if (state.producerFinished.get()) {
                        // Duplicate signal already failed the query; this thread owns the iterator.
                        releaseProducerResources(state);
                        deliverProducerFailure(state, completionListener);
                        return;
                    }
                    // Drop the bit before the drain hop: EOF re-enters runProducerLoop to open the
                    // next unit. Tests (and DIRECT executors) run that hop inline on this stack.
                    state.opening.set(false);
                    handedOff = true;
                    // Unit opened (iterator built, segmentator admitted — not necessarily running yet). Drain
                    // on the consumer pool so later parser tasks cannot starve their own consumer.
                    try {
                        executeProducer(state, completionListener, () -> drainCurrentUnit(state, completionListener));
                    } catch (Exception e) {
                        abortProducer(state, completionListener, e);
                    }
                } catch (Exception e) {
                    abortProducer(state, completionListener, e);
                } catch (AssertionError e) {
                    abortProducer(state, completionListener, new IllegalStateException(e.getMessage(), e));
                } finally {
                    // A second clear after handoff drops the next open's bit when EOF re-enters
                    // inline (DIRECT) or finishes before this finally (esql_worker).
                    if (handedOff == false) {
                        state.opening.set(false);
                    }
                }
            }

            @Override
            public void onFailure(Exception e) {
                state.opening.set(false);
                abortProducer(state, completionListener, e);
            }
        };
        try {
            executor.execute(openTask);
        } catch (Exception e) {
            state.opening.set(false);
            abortProducer(state, completionListener, e);
        }
    }

    /**
     * Drain phase (runs on the consumer executor). Drains ready pages from the currently-open iterator; the drain
     * is non-blocking and parks via {@link #parkUntilReady} when the buffer is full or the parser workers have not
     * yet produced. On EOF it re-enters {@link #runProducerLoop}, which opens the next unit back on the read/parse
     * executor.
     */
    private void drainCurrentUnit(ProducerState state, ActionListener<Void> completionListener) {
        try {
            // Same StorageRetryCancellation scope as the open phase: the page pulls (tryAdvance)
            // drive the storage reads whose retry/throttle backoff must observe a hard cancel here.
            DrainResult result = StorageRetryCancellation.callWithCancellation(
                state.buffer::readCancelled,
                () -> drainHotPath(state, completionListener)
            );
            switch (result) {
                case DONE -> {
                    // Buffer finished (externally or by row-limit exhaustion) while an iterator is still open.
                    // Stream reads publish in 256 KiB chunks and flush the tail only on close, so the
                    // iterator must close while the object is still tracked. Commit published chunks
                    // first so a reader that invalidates metrics() on close cannot drop that delta.
                    snapshotFormatReaderStatus(state);
                    closeCurrentIteratorAndFinishBytes(state);
                    completeProducer(state, completionListener);
                }
                case EOF -> {
                    // Finished consuming this unit: capture deltas, count the split as processed,
                    // and re-enter to advance to the next unit (openUnitThenDrain re-dispatches to the I/O pool).
                    snapshotFormatReaderStatus(state);
                    state.buffer.incSplitsProcessed();
                    closeCurrentIteratorAndFinishBytes(state);
                    maybeRampAfterUnit(state);
                    runProducerLoop(state, completionListener);
                }
                case BLOCKED -> {
                    // A listener has been registered that will re-submit the drain. Do not mutate
                    // producer state after park: addListener may already have run the resume inline.
                }
            }
        } catch (Exception e) {
            abortProducer(state, completionListener, e);
        } catch (AssertionError e) {
            abortProducer(state, completionListener, new IllegalStateException(e.getMessage(), e));
        }
    }

    /** Refreshes the buffer's view of the format reader's counter snapshot; best-effort. */
    private static void snapshotFormatReaderStatus(ProducerState state) {
        if (state.formatCounters == null) {
            return;
        }
        try {
            state.buffer.recordFormatReaderStatus(state.formatCounters.snapshot());
        } catch (Exception e) {
            logger.trace(() -> "telemetry: format-reader statusSnapshot failed", e);
        }
    }

    /**
     * Closes the current page iterator (if any) so the next {@link #advanceToNextUnit} call starts
     * cleanly. Safe to call multiple times. Nulls the slot before close so a concurrent drain
     * cannot observe a dying iterator.
     */
    private static void clearCurrentIterator(ProducerState state) {
        CloseableIterator<Page> previous = state.pages;
        state.pages = null;
        closeQuietly(previous);
    }

    /**
     * Commits live published chunks, closes the iterator so {@link
     * org.elasticsearch.xpack.esql.datasources.spi.MeteredInputStream} flushes its last partial
     * 256 KiB, then folds the remainder. Closing first is what makes {@code bytes_read} exact for
     * stream formats; committing first keeps already-published chunks if {@code metrics()} throws
     * after close.
     */
    private static void closeCurrentIteratorAndFinishBytes(ProducerState state) {
        state.buffer.commitInFlightBytes();
        clearCurrentIterator(state);
        state.buffer.finishInFlightBytes();
    }

    /**
     * Install {@code next} as the live iterator. A previous live iterator is a bug (two opens
     * racing): close it and fail the query rather than leak it or skip a file. Closing the
     * replaced iterator is the leak fix (text S3 permit, Parquet byte hold).
     */
    static CloseableIterator<Page> occupyPagesSlot(CloseableIterator<Page> previous, CloseableIterator<Page> next) {
        if (previous != null) {
            closeQuietly(previous);
            assert false : "replaced live iterator";
            throw new IllegalStateException("replaced live iterator");
        }
        return next;
    }

    /**
     * {@code pages == null} mid-drain is a bug; fail the query rather than treat it as EOF.
     * There is no leftover iterator to close: null is the empty slot (close lives in
     * {@link #occupyPagesSlot} / {@link #clearCurrentIterator}).
     */
    static CloseableIterator<Page> requirePages(CloseableIterator<Page> pages) {
        if (pages == null) {
            assert false : "null pages mid-drain";
            throw new IllegalStateException("null pages mid-drain");
        }
        return pages;
    }

    /** {@link #occupyPagesSlot} into {@code state.pages}; closes {@code pages} if the slot was live. */
    private static void assignPages(ProducerState state, CloseableIterator<Page> pages) {
        CloseableIterator<Page> previous = state.pages;
        state.pages = null;
        try {
            state.pages = occupyPagesSlot(previous, pages);
        } catch (IllegalStateException e) {
            closeQuietly(pages);
            throw e;
        } catch (AssertionError e) {
            closeQuietly(pages);
            throw e;
        }
    }

    /**
     * Exclusive producer-run CAS. {@code true} means this token owns the run until
     * {@link #releaseProducerRun} or {@code doRun}'s {@code finally}. A failed claim is a
     * duplicate {@code doRun}; the caller records the failure and does not close or notify
     * (the token holder cleans up when it sees {@code producerFinished}).
     */
    static boolean claimProducerRun(AtomicReference<Object> run, Object token) {
        return run.compareAndSet(null, token);
    }

    /**
     * Per-thread token for the current {@code doRun}, so park/open can release before handoff
     * without a shared field a nested run on another {@code esql_worker} thread could clobber.
     */
    private static final ThreadLocal<Object> PRODUCER_RUN_TOKEN = new ThreadLocal<>();

    private static void releaseProducerRun(ProducerState state) {
        Object token = PRODUCER_RUN_TOKEN.get();
        if (token != null) {
            state.producerRun.compareAndSet(token, null);
        }
    }

    /**
     * Drain pages from the currently-open iterator into the buffer.
     * Runs synchronously while the buffer has space; when full, registers a callback that
     * re-submits {@link #runProducerLoop} via the executor and returns {@link DrainResult#BLOCKED}.
     */
    private DrainResult drainHotPath(ProducerState state, ActionListener<Void> completionListener) {
        CloseableIterator<Page> pages = requirePages(state.pages);
        AsyncExternalSourceBuffer buffer = state.buffer;
        while (true) {
            if (state.producerFinished.get()) {
                return DrainResult.DONE;
            }
            if (stopIfNoFurtherCandidates()) {
                return DrainResult.DONE;
            }
            if (buffer.noMoreInputs()) {
                return DrainResult.DONE;
            }
            // Yield on upstream-blocked (e.g. streaming-parallel iterator waiting on parser threads)
            // — symmetric to the downstream-buffer-full yield below. Without this the producer-loop
            // would spin inside {@code hasNext()} holding its executor slot while the iterator's
            // segmenter/parser sub-tasks compete for slots on the same pool: with default
            // {@code external_parsing_parallelism = cores} and F concurrent file readers we'd need
            // F + F + F×cores slots, exhausting the generic pool on multi-file gzip globs.
            // Synchronous iterators ({@code CloseableIterator}'s default) return an
            // immediately-completed listener and fall straight through.
            SubscribableListener<Void> ready = pages.waitForReady();
            if (ready.isDone() == false) {
                return parkUntilReady(ready, state, completionListener);
            }

            Holder<DrainResult> drainResultHolder = new Holder<>();
            Page page = buffer.readCounters().meteredCpu(() -> {
                Holder<SubscribableListener<Void>> blockedOn = new Holder<>();
                Page tryPage = ExternalSourceDrainUtils.tryAdvanceOrPark(pages, blockedOn);
                if (blockedOn.get() != null) {
                    drainResultHolder.set(parkUntilReady(blockedOn.get(), state, completionListener));
                    return null;
                }
                if (tryPage == null) {
                    drainResultHolder.set(DrainResult.EOF);
                    return null;
                }
                return tryPage;
            });
            if (drainResultHolder.get() != null) {
                return drainResultHolder.get();
            }
            assert page != null : "page should not be null";

            // Check downstream space BEFORE committing the page to the buffer. The page is
            // already consumed from the iterator (tryAdvance/next popped it), so if we must
            // park on space we hold it in the listener closure and deliver it on resume.
            SubscribableListener<Void> space = buffer.waitForSpace();
            if (space.isDone() == false) {
                pages.revokeOvershootOnPark();
                return parkUntilReadyWithPage(space, page, state, completionListener);
            }
            if (buffer.noMoreInputs() || stopIfNoFurtherCandidates()) {
                page.releaseBlocks();
                return DrainResult.DONE;
            }
            deliverPage(page, state);
        }
    }

    /**
     * Register a single listener that resumes the producer loop when {@code signal} fires, and
     * return synchronously. {@link DrainResult#BLOCKED} is returned immediately after listener
     * registration; the producer resumes asynchronously when {@code signal} completes.
     * <p>
     * Cleanup semantics by branch:
     * <ul>
     * <li>Success branch (happy path): re-submits {@link #runProducerLoop} on {@code producerExecutor} (the
     *     consumer pool) since a park only ever happens mid-drain (a unit is open), so the resumed loop drains
     *     rather than opens; the current iterator stays open across the park. Only if
     *     {@code producerExecutor.execute()} itself throws (e.g. shutting-down pool) is the iterator cleared and
     *     the failure routed through {@code completionListener.onFailure}.</li>
     * <li>Failure branch: clears the current iterator and routes the signal's failure through
     *     {@code completionListener.onFailure}.</li>
     * </ul>
     * Both cleanup paths match what the surrounding {@link #runProducerLoop} {@code catch} block
     * does on a synchronous throw.
     * <p>
     * Collapses three structurally identical {@code addListener} blocks (page-ready, page-ready
     * recheck, buffer-space) into one site, removing copy-paste drift risk between branches.
     * <p>
     * The park is registered through {@link AsyncExternalSourceBuffer#waitForReadyOrFinished}, so a
     * finished buffer (cancel / DELETE / LIMIT teardown, STOP, producer failure) ends it even when
     * {@code signal} is the iterator's own readiness (a byte-budget ticket, an in-flight GET) that
     * nothing on the cancel path completes. The woken loop returns {@link DrainResult#DONE} on
     * {@code noMoreInputs} and closes the iterator from its own run, which is what cancels the
     * iterator's pending ticket / GET.
     *
     * @param signal a not-done listener from {@code waitForReady()} or {@code waitForSpace()};
     *               callers must verify {@code signal.isDone() == false} before invoking this
     *               helper, otherwise the producer will be re-submitted immediately.
     */
    private DrainResult parkUntilReady(SubscribableListener<Void> signal, ProducerState state, ActionListener<Void> completionListener) {
        // Snapshot before unlock: BLOCKED must not mutate after addListener (inline resume).
        snapshotFormatReaderStatus(state);
        // Unlock before addListener. SubscribableListener completes an already-done signal inline
        // (DIRECT) even when an executor is passed, and addListener(producerExecutor) is not
        // force-execution (T8). Release so an inline resume can claim the run; this task must not
        // mutate producer state after this point. An already-finished buffer completes the park
        // inline too, so the same ordering covers a cancel that raced this park.
        releaseProducerRun(state);
        state.buffer.waitForReadyOrFinished(signal).addListener(ActionListener.wrap(v -> {
            try {
                emitPageWarnings(state);
                executeProducer(state, completionListener, () -> runProducerLoop(state, completionListener));
            } catch (Exception e) {
                clearCurrentIterator(state);
                failProducer(state, completionListener, e);
            }
        }, e -> {
            clearCurrentIterator(state);
            failProducer(state, completionListener, e);
        }));
        return DrainResult.BLOCKED;
    }

    /**
     * Like {@link #parkUntilReady} but holds an already-consumed page across the park. On resume
     * the page is delivered to the buffer (or released if the buffer was finished); then the
     * producer loop continues. {@code signal} is {@code waitForSpace()}, which the buffer already
     * completes on finish; it goes through {@code waitForReadyOrFinished} anyway so every producer
     * park follows the one rule.
     */
    private DrainResult parkUntilReadyWithPage(
        SubscribableListener<Void> signal,
        Page page,
        ProducerState state,
        ActionListener<Void> completionListener
    ) {
        snapshotFormatReaderStatus(state);
        releaseProducerRun(state);
        state.buffer.waitForReadyOrFinished(signal).addListener(ActionListener.wrap(v -> {
            boolean consumed = false;
            try {
                if (state.buffer.noMoreInputs() || stopIfNoFurtherCandidates()) {
                    consumed = true;
                    page.releaseBlocks();
                } else {
                    consumed = true;
                    deliverPage(page, state);
                }
                executeProducer(state, completionListener, () -> runProducerLoop(state, completionListener));
            } catch (Exception e) {
                if (consumed == false) {
                    page.releaseBlocks();
                }
                clearCurrentIterator(state);
                failProducer(state, completionListener, e);
            }
        }, e -> {
            page.releaseBlocks();
            clearCurrentIterator(state);
            failProducer(state, completionListener, e);
        }));
        return DrainResult.BLOCKED;
    }

    /**
     * Submits one producer continuation on {@code producerExecutor}. Park/open hops use
     * force-execution so a full {@code esql_worker} queue cannot drop the resume (T8).
     * Wrapping {@code producerExecutor} itself in a lambda would drop that flag;
     * {@link ExternalIoExecutors#preserving} already forwards it.
     * Each signal is one submit: no queued/dirty mailbox. The run lock asserts one
     * {@code doRun} at a time; a pile of forced resumes is accepted.
     */
    private void executeProducer(ProducerState state, ActionListener<Void> completionListener, Runnable work) {
        executeProducer(state, completionListener, work, true);
    }

    private void executeProducer(ProducerState state, ActionListener<Void> completionListener, Runnable work, boolean forceExecution) {
        AbstractRunnable task = new AbstractRunnable() {
            @Override
            public boolean isForceExecution() {
                return forceExecution;
            }

            @Override
            protected void doRun() {
                Object token = new Object();
                if (claimProducerRun(state.producerRun, token) == false) {
                    // Token holder may be mid-tryAdvance; do not close or notify here.
                    markProducerFailed(state, new IllegalStateException("overlapping producer run"));
                    return;
                }
                Object previousToken = PRODUCER_RUN_TOKEN.get();
                PRODUCER_RUN_TOKEN.set(token);
                try {
                    if (state.producerFinished.get()) {
                        if (state.opening.get()) {
                            return;
                        }
                        releaseProducerResources(state);
                        deliverProducerFailure(state, completionListener);
                        return;
                    }
                    work.run();
                } finally {
                    state.producerRun.compareAndSet(token, null);
                    if (previousToken != null) {
                        PRODUCER_RUN_TOKEN.set(previousToken);
                    } else {
                        PRODUCER_RUN_TOKEN.remove();
                    }
                }
            }

            @Override
            public void onFailure(Exception e) {
                abortProducer(state, completionListener, e);
            }
        };
        producerExecutor.execute(task);
    }

    /**
     * Later LIST pages run on the blob-store pool. Deposit into the source buffer so
     * {@code AsyncExternalSourceOperator#close} re-emits on the driver thread into
     * {@link DriverContext}, which {@code DriverCompletionInfo} carries to the response.
     */
    private static void emitPageWarnings(ProducerState state) {
        if (state.queue == null) {
            return;
        }
        for (String warning : state.queue.takePageWarnings()) {
            state.buffer.recordInformationalWarning(warning);
        }
    }

    private static void completeProducer(ProducerState state, ActionListener<Void> listener) {
        releaseQueueClaim(state);
        emitPageWarnings(state);
        if (state.producerFinished.compareAndSet(false, true) == false) {
            deliverProducerFailure(state, listener);
            return;
        }
        if (state.producerFailure.get() != null) {
            deliverProducerFailure(state, listener);
            return;
        }
        listener.onResponse(null);
    }

    /** Record a terminal failure without notifying. The resource owner delivers after close. */
    private static void markProducerFailed(ProducerState state, Exception e) {
        // Exception first so a volatile read of producerFinished happens-after producerFailure.
        state.producerFailure.compareAndSet(null, e);
        state.producerFinished.set(true);
    }

    /** {@code onFailure} once, after this thread has closed the iterator (or there is none). */
    private static void deliverProducerFailure(ProducerState state, ActionListener<Void> listener) {
        Exception e = state.producerFailure.get();
        if (e != null && state.producerNotified.compareAndSet(false, true)) {
            listener.onFailure(e);
        }
    }

    private static void failProducer(ProducerState state, ActionListener<Void> listener, Exception e) {
        releaseQueueClaim(state);
        markProducerFailed(state, e);
        deliverProducerFailure(state, listener);
    }

    /** Bytes + iterator. Used when this run owns cleanup (holder, or a terminal failure on this task). */
    private static void releaseProducerResources(ProducerState state) {
        closeCurrentIteratorAndFinishBytes(state);
    }

    private static void abortProducer(ProducerState state, ActionListener<Void> listener, Exception e) {
        releaseProducerResources(state);
        failProducer(state, listener, e);
    }

    private static void releaseQueueClaim(ProducerState state) {
        int n = state.holdingClaims.getAndSet(0);
        if (n > 0 && state.queue != null) {
            state.queue.releaseClaims(n);
        }
    }

    private void deliverPage(Page page, ProducerState state) {
        deliverPage(page, state.buffer);
    }

    private void deliverPage(Page page, AsyncExternalSourceBuffer buffer) {
        boolean consumed = false;
        try {
            if (sourceLimiter != null) {
                int accepted = sourceLimiter.tryAccumulateHits(page.getPositionCount());
                if (accepted == 0) {
                    return;
                }
            }
            // Full page: downstream LimitOperator slices overflow. Do not slice here.
            page.allowPassingToDifferentDriver();
            consumed = true;
            buffer.addPage(page);
        } finally {
            if (consumed == false) {
                page.releaseBlocks();
            }
        }
    }

    /**
     * Advance the iteration position to the next unit (slice-queue leaf or multi-file file) and
     * open a fresh page iterator for it. Returns {@code false} if iteration is exhausted or the
     * buffer has been finished externally, including when the driver finished while this unit was opening and its
     * extractor could no longer be registered.
     */
    private boolean advanceToNextUnit(ProducerState state) throws IOException {
        try {
            return advanceToNextUnitUnguarded(state);
        } catch (SourceExtractors.ClosedException e) {
            // The driver finished while this unit was opening (the open paths already released the iterator).
            if (isRegistryClosedAfterBufferFinished(e, state.buffer)) {
                return false;
            }
            throw e;
        }
    }

    private boolean advanceToNextUnitUnguarded(ProducerState state) throws IOException {
        while (true) {
            if (stopIfNoFurtherCandidates()) {
                return false;
            }
            if (state.buffer.noMoreInputs()) {
                return false;
            }
            if (state.queue != null) {
                if (openNextSliceQueueLeaf(state)) {
                    return true;
                }
                // queue is exhausted
                if (state.leaves == null) {
                    return false;
                }
                // current split's leaves exhausted; fall through to pull the next split
                state.leaves = null;
                state.leafIndex = 0;
            } else {
                if (openNextMultiFile(state)) {
                    return true;
                }
                return false;
            }
        }
    }

    /**
     * Starts a LIST refill, or parks until every claimed split is released, every buffer is empty,
     * and LimitOperator has charged those pages. Otherwise page N+1 is listed while remaining still
     * counts the matches sitting in the pipeline.
     * <p>
     * Splits that land after {@code nextSplit() == null} set a done {@code refillSignal} so the
     * open loop retries {@code nextSplit} instead of parking on caught-up. {@link
     * ExternalSliceQueue#listingState()} is one lock hold so remaining and needsRefill cannot
     * disagree. Always calling {@link ExternalSliceQueue#refill} here would skip the quiesce wait.
     */
    private void maybeStartRefill(ProducerState state) {
        if (stopIfNoFurtherCandidates() || state.buffer.noMoreInputs()) {
            return;
        }
        ExternalSliceQueue.ListingState listing = state.queue.listingState();
        // Splits landed after nextSplit() returned null. Retry instead of parking on caught-up:
        // a sibling would claim them and this producer would sleep through the whole page.
        if (listing.remaining() > 0) {
            state.refillSignal = SubscribableListener.nullSuccess();
            state.refillFromQueue = false;
            return;
        }
        if (listing.needsRefill() == false) {
            return;
        }
        if (shouldQuiesceBeforeRefill() && isCaughtUp() == false) {
            state.refillSignal = quiesceThenRefill(state);
            state.refillFromQueue = false;
            return;
        }
        SubscribableListener<Void> refill = state.queue.refill(this::refillCancelled);
        if (refill.isDone()) {
            Holder<Exception> failure = new Holder<>();
            refill.addListener(ActionListener.wrap(v -> {}, failure::set));
            if (failure.get() != null) {
                state.refillSignal = refill;
                state.refillFromQueue = false;
                return;
            }
            // Listing exhausted: do not set refillSignal or the open loop retries forever.
            // A 0-split page that still has a continuation must retry (needsRefill stays true).
            listing = state.queue.listingState();
            if (listing.remaining() == 0 && listing.needsRefill() == false) {
                return;
            }
        }
        state.refillSignal = refill;
        state.refillFromQueue = refill.isDone() == false;
        state.buffer.setSplitsTotal(state.queue.totalSlices());
    }

    /**
     * Unpushed WHERE | LIMIT: remaining lives on {@link #observedLimiter}, charged by LimitOperator
     * after it polls. Pushed LIMIT charges in {@link #deliverPage} and does not need this wait.
     * <p>
     * Sink backpressure can count {@code outstandingEmitted} as charged on the source's next
     * {@code isBlocked} while a page still sits in Filter/Eval/Project. Worst case is one extra
     * LIST page per query, not per page; {@link #noFurtherCandidates()} then stops further refills.
     */
    private boolean shouldQuiesceBeforeRefill() {
        return sourceLimiter == null && observedLimiter != null;
    }

    private SubscribableListener<Void> quiesceThenRefill(ProducerState state) {
        SubscribableListener<Void> done = new SubscribableListener<>();
        class Arm implements ActionListener<Void> {
            @Override
            public void onResponse(Void ignored) {
                if (state.buffer.noMoreInputs() || stopIfNoFurtherCandidates()) {
                    done.onResponse(null);
                    return;
                }
                if (state.queue.claimed() > 0) {
                    state.queue.waitForNoClaimed().addListener(this);
                    return;
                }
                if (isCaughtUp() == false) {
                    waitUntilCaughtUp().addListener(this);
                    return;
                }
                // refill() re-checks pending/continuation under the lock. Do not gate on
                // needsRefill() here: a concurrent append between that check and refill()
                // would complete the producer while splits sit in pending.
                SubscribableListener<Void> refill = state.queue.refill(AsyncExternalSourceOperatorFactory.this::refillCancelled);
                if (refill.isDone() == false) {
                    state.queue.recordEmptyWait();
                }
                refill.addListener(ActionListener.wrap(v -> {
                    state.buffer.setSplitsTotal(state.queue.totalSlices());
                    done.onResponse(null);
                }, done::onFailure));
            }

            @Override
            public void onFailure(Exception e) {
                done.onFailure(e);
            }
        }
        new Arm().onResponse(null);
        return done;
    }

    /**
     * Task/factory-level read-cancellation check for shared {@link ExternalSliceQueue#refill} calls:
     * returns {@code true} only when every live driver buffer has finished and at least one was
     * hard-cut ({@code readCancelled}). One driver's hard-cut must not cancel a shared refill while
     * sibling drivers are still reading.
     */
    private boolean refillCancelled() {
        boolean anyReadCancelled = false;
        for (AsyncExternalSourceBuffer buffer : liveBuffers) {
            if (buffer.noMoreInputs() == false) {
                return false;
            }
            if (buffer.readCancelled()) {
                anyReadCancelled = true;
            }
        }
        // Check anyDriverReadCancelled after scanning liveBuffers: operatorHold records it before
        // removing the buffer, so a refill running after all drivers closed still observes the cut.
        return anyReadCancelled || anyDriverReadCancelled;
    }

    /**
     * Open the next leaf iterator in the slice-queue path. Pulls a new split from the queue when
     * the current split's leaves are exhausted. Returns {@code false} if the queue is exhausted.
     * <p>
     * When {@link #batchReadCapable} is set, delegates to {@link #openNextBatch} to claim and
     * process multiple splits at once via {@link RangeAwareFormatReader#readAll}.
     */
    private boolean openNextSliceQueueLeaf(ProducerState state) throws IOException {
        if (batchReadCapable && state.leaves == null) {
            if (stopIfNoFurtherCandidates()) {
                return false;
            }
            return openNextBatch(state);
        }
        ExternalSplit leaf;
        while (true) {
            if (stopIfNoFurtherCandidates()) {
                return false;
            }
            if (state.leaves == null || state.leafIndex >= state.leaves.size()) {
                releaseQueueClaim(state);
                ExternalSplit split = state.queue.nextSplit();
                if (split == null) {
                    state.leaves = null;
                    state.leafIndex = 0;
                    maybeStartRefill(state);
                    return false;
                }
                state.holdingClaims.set(1);
                state.buffer.setSplitsTotal(state.queue.totalSlices());
                state.leaves = flattenToLeaves(split);
                state.leafIndex = 0;
                state.currentSplitIndex++;
                state.buffer.setCurrentSplit(state.currentSplitIndex);
            }
            leaf = state.leaves.get(state.leafIndex++);
            DynamicThreshold threshold = dynamicThreshold();
            if (threshold != null && SplitThresholdSkip.dominated(leaf, threshold, thresholdColumnName)) {
                state.queue.recordThresholdSkip();
                continue;
            }
            break;
        }
        if (leaf instanceof FileSplit == false) {
            throw new IllegalArgumentException("Unsupported split type: " + leaf.getClass().getName());
        }
        FileSplit fileSplit = (FileSplit) leaf;
        List<String> cols = dataProjectedColumns();
        // Per-file view of the projection, used identically by the reader call (range or non-range
        // branch) and by the adapter below. Sourced from the FileSplit: readSchema() is this file's
        // physical schema the coordinator inferred (null when no pin is set — single-file / legacy —
        // in which case the reader falls back to per-file inference). Under UBN the query projection
        // may include columns absent from this file; perFileQueryProjection narrows to the columns
        // actually present, and the adapter (SchemaAdaptingIterator) null-fills the rest.
        List<DatasetField> perFileReadSchema = fileSplit.readSchema();
        List<String> perFileCols = perFileQueryProjection(cols, perFileReadSchema, expandedColumns, renames);

        CloseableIterator<Page> pages = null;
        SharedErrorBudget splitBudget = SharedErrorBudget.forPolicy(errorPolicy, fileSplit.path().objectName());
        // true on text-reader path: reader owns its parse-error budget separately; adapter must own rowCount
        // so max_error_ratio applies to reconciliation-cast drops (parse-error drops stay in reader's budget).
        boolean adapterOwnsRowCount = false;
        FormatReader fileReader = null;
        try {
            fileReader = bindProducerFactory(readerForFile(fileSplit, state.operatorReader), state.producerBlockFactory);
            boolean isRangeSplit = "true".equals(fileSplit.config().get(FileSplitProvider.RANGE_SPLIT_KEY));
            if (isRangeSplit && fileReader instanceof RangeAwareFormatReader rangeReader) {
                StorageObject fullObj = FileSplitProvider.newObjectForFile(storageProvider, fileSplit);
                attachStorageMetrics(fullObj); // before any read — see note at the single-object dispatch above
                state.buffer.trackStorageObject(fullObj);
                long rangeEnd = fileSplit.offset() + fileSplit.length();
                Object fileContext = fileSplit.path().equals(state.lastRangeFilePath) ? state.lastFileContext : null;
                // Pin the reader to this file's physical projection/schema — mirroring the non-range
                // branch below. The per-file ColumnMapping applied by adaptSchema is built against the
                // file's physical column order and types, so the reader must deliver its page in that
                // same shape. Feeding the query-unified projection/attributes here instead makes the
                // reader emit columns in unified order and at unified (widened) types, and ColumnMapping
                // then re-permutes/re-casts an already-adapted page — silently swapping columns whose
                // per-file order differs from the query, or failing with an "Unsupported block cast"
                // when a per-file type was widened. Fall back to the query-unified attributes only when
                // no per-file pin is present (single-file / legacy). readSchema() is already free of the
                // _rowPosition synthetic (that channel is optimizer-injected later), so it can serve as
                // the RangeReadContext resolved attributes directly.
                List<DatasetField> perFileResolvedAttributes = perFileReadSchema != null && perFileReadSchema.isEmpty() == false
                    ? perFileReadSchema
                    : readerResolvedAttributes;
                RangeReadContext rangeCtx = new RangeReadContext(
                    // main pins the reader to the PER-FILE projection/attributes (ColumnMapping owns position/cast);
                    // our rename applies the last-mile logical->physical translation on top. Both are reader-facing, so
                    // translate main's per-file values; the adapter below keeps them untranslated (reconciliation stays
                    // logical). readSchema()/perFile* are in logical names — see rename-reconcile-merge-plan.
                    PhysicalNames.translateNames(perFileCols, renames),
                    batchSize,
                    fileSplit.offset(),
                    rangeEnd,
                    PhysicalNames.translateSchema(perFileResolvedAttributes, renames),
                    errorPolicy,
                    bufferedInformationalWarningSink(state.buffer),
                    sourceReaderRowLimit(),
                    splitBudget,
                    state.formatCounters
                );
                if (fileContext != null) {
                    rangeCtx.setFileContext(fileContext);
                }
                pages = state.buffer.readCounters().meteredCpu(() -> rangeReader.readRange(fullObj, rangeCtx));
                state.lastRangeFilePath = fileSplit.path();
                state.lastFileContext = rangeCtx.fileContext();
            } else {
                StorageObject obj = FileSplitProvider.storageObjectForSplit(storageProvider, fileSplit);
                attachStorageMetrics(obj); // before any read — see note at the single-object dispatch above
                state.buffer.trackStorageObject(obj);
                boolean recordAlignedMacro = FileSplitProvider.isRecordAlignedMacroSplit(fileSplit);
                boolean firstSplit = FileSplitProvider.isFirstInFile(fileSplit);
                if (cols.isEmpty() && recordAlignedMacro && firstSplit == false) {
                    // COUNT(*)/empty-projection on a non-leading record-aligned macro-split. The coordinator
                    // pin is already on the split; bind it in memory and skip execution metadata() (an
                    // unranged GET from byte 0). Translate to physical names — same as FormatReadContext
                    // below. Do not seed lastBoundSchema from the pin; that cache is metadata()-only.
                    // Unpinned / empty pin still infers from the file (matches PPC; FileSplit empty→null,
                    // but a deserialized empty list must not withSchema(width 0)). When that GET does
                    // run, fold its bytes into the tracked split so bytes_read keeps both reads.
                    if (perFileReadSchema != null && perFileReadSchema.isEmpty() == false) {
                        fileReader = fileReader.withSchema(PhysicalNames.translateSchema(perFileReadSchema, renames));
                    } else {
                        // Cache per file path to avoid redundant metadata fetches across splits of the same file.
                        List<DatasetField> cachedSchema = fileSplit.path().equals(state.lastSchemaPath) ? state.lastBoundSchema : null;
                        if (cachedSchema == null) {
                            StorageObject schemaObj = FileSplitProvider.newObjectForFile(storageProvider, fileSplit);
                            attachStorageMetrics(schemaObj);
                            SourceMetadata meta = fileReader.metadata(schemaObj);
                            foldObjectMetrics(state.buffer, schemaObj);
                            if (meta != null && meta.schema() != null && meta.schema().isEmpty() == false) {
                                cachedSchema = meta.schema();
                            }
                        }
                        if (cachedSchema != null) {
                            fileReader = fileReader.withSchema(cachedSchema);
                            state.lastSchemaPath = fileSplit.path();
                            state.lastBoundSchema = cachedSchema;
                        }
                    }
                }
                // Compressed-offset splits (bzip2 block-aligned / zstd-indexed): splitStartByte is a
                // COMPRESSED position while text readers anchor _rowPosition in decompressed bytes —
                // a _file.record_ref built from that mix is not split-invariant. Take the slot out of the
                // reader's projection and null-splice it instead: null _file.record_ref over these
                // layouts, same honest carve-out columnar readers get. Only the reader's column list is
                // narrowed (readerCols); the shared perFileCols still feeds the adapter below at full
                // width, matching the pre-hoist behaviour where the adapter recomputed the projection.
                boolean compressedOffsetSplit = "true".equals(fileSplit.config().get(FileSplitProvider.COMPRESSED_OFFSET_SPLIT_KEY));
                int compressedRowPosSlot = compressedOffsetSplit ? SyntheticColumns.rowPositionIndexInNames(perFileCols) : -1;
                List<String> readerCols = perFileCols;
                if (compressedRowPosSlot >= 0) {
                    List<String> withoutRowPosition = new ArrayList<>(perFileCols);
                    withoutRowPosition.remove(compressedRowPosSlot);
                    readerCols = withoutRowPosition;
                }
                // Owning the file's trailing bytes means the last segment may close its last stripe to EOF.
                // Same fact as the reader's lastSplit below — one derivation, so the two cannot disagree.
                boolean splitIsFileFinal = FileSplitProvider.isLastInFile(fileSplit);
                // Every split of a file is handed its header columns, read once per file and kept for the next split. The
                // exception is a split that is both the file's first and last: it has no later split to share them with, and
                // the dispatch modes that stream it (compressed files, bracket multi-value CSV) read the header from the
                // stream they are already reading, so a read here would be a whole extra open per file. Only a reader of
                // header lines has columns to hand over, and an empty schema (which the read context drops) has no use
                // for them.
                boolean soleSplitOfItsFile = firstSplit && splitIsFileFinal;
                List<String> headerColumns = soleSplitOfItsFile
                    || perFileReadSchema == null
                    || perFileReadSchema.isEmpty()
                    || fileReader.readsHeaderLine() == false ? null : headerColumnsFor(fileSplit, fileReader, state);
                pages = openWithParallelism(
                    fileReader,
                    obj,
                    PhysicalNames.translateNames(readerCols, renames),
                    errorPolicy,
                    recordAlignedMacro,
                    firstSplit,
                    splitIsFileFinal,
                    // Reader + stats harvester key off this schema; hand them the PHYSICAL (translated) names so harvest
                    // keys stay physical — the declared-overlay stats boundary rekeys physical->logical, not the factory.
                    PhysicalNames.translateSchema(perFileReadSchema, renames),
                    fileSplit.offset(),
                    statisticsCaptureSink(state.buffer),
                    state.buffer::recordWarning,
                    bufferedInformationalWarningSink(state.buffer),
                    state.buffer.readCounters(),
                    state.formatCounters,
                    state.producerBlockFactory,
                    headerColumns
                );
                adapterOwnsRowCount = pages != null;
                if (pages == null) {
                    FormatReadContext ctx = FormatReadContext.builder()
                        .projectedColumns(PhysicalNames.translateNames(readerCols, renames))
                        .batchSize(batchSize)
                        .rowLimit(FormatReader.NO_LIMIT)
                        .errorPolicy(errorPolicy)
                        .firstSplit(firstSplit)
                        .lastSplit(splitIsFileFinal)
                        .recordAligned(recordAlignedMacro)
                        .readSchema(PhysicalNames.translateSchema(perFileReadSchema, renames))
                        .fileHeaderColumns(headerColumns)
                        .splitStartByte(fileSplit.offset())
                        .maxRecordBytes(maxRecordBytes)
                        .readCounters(state.formatCounters)
                        // Per-stripe stats addressing for record-aligned macro-splits (a large file read at
                        // external_parsing_parallelism<=1 is still cut into newline-aligned macro-splits, each a
                        // recordAligned chunk). The readers gate stripe harvest on chunkMode == recordAligned,
                        // so a genuine whole-file read (recordAligned=false) ignores statsStripeSize and keeps
                        // the authoritative whole-file emit; a macro-split harvests per-stripe and the
                        // coordinator's byte-range cover folds the chunks. statsBaseOffset is the split's
                        // file-global offset; statsFileFinal marks the last split (the only one that may close
                        // its trailing stripe to EOF).
                        .stats(fileSplit.offset(), statsStripeSize, splitIsFileFinal)
                        .statsColumnScope(statsColumnScope)
                        .statsMaxExtremumBytes(statsMaxExtremumBytes)
                        .informationalWarningSink(bufferedInformationalWarningSink(state.buffer))
                        .breaker(producerBreaker(state.producerBlockFactory))
                        .sharedErrorBudget(splitBudget)
                        .build();
                    final var finalReader = fileReader;
                    pages = state.buffer.readCounters().meteredCpu(() -> finalReader.read(obj, ctx));
                }
                if (compressedRowPosSlot >= 0) {
                    pages = new NullSpliceRowPositionStrategy(
                        state.producerBlockFactory,
                        "compressed-offset split has no decompressed _rowPosition anchor"
                    ).apply(pages, compressedRowPosSlot);
                } else {
                    pages = applyRowPositionStrategy(fileReader, pages, readerCols);
                }
                pages = StatsCapturingIterator.wrap(pages, statisticsCaptureSink(state.buffer));
            }
            // The adapter uses the same per-file schema and projected column order pinned above so it
            // can disambiguate LongBlock sources when stringifying under UBN; sharing the one source of
            // truth keeps the cast's source-type view consistent with what the reader was told to emit.
            CloseableIterator<Page> adapted = adaptSchema(
                pages,
                fileSplit.columnMapping(),
                state.producerBlockFactory,
                perFileReadSchema,
                perFileCols,
                bufferedInformationalWarningSink(state.buffer),
                adapterOwnsRowCount
                    ? ColumnarRowDropHelper.forSharedBudgetOwner(splitBudget)
                    : ColumnarRowDropHelper.forSharedBudget(splitBudget)
            );
            // Deferred extraction: register one extractor per opened file split. Range-splits of
            // the same file therefore register multiple extractors; this is benign — each row's
            // encoded id maps back to the registered extractor that produced it, addressing the
            // split's owned row groups in extractor-local coordinates (see {@link ColumnExtractor}).
            CloseableIterator<Page> withEncoder = wrapWithEncoderIfNeeded(adapted, cols, state.driverContext);
            // Per-split virtual-column iterator: each slice-queue leaf has its own _file.* values
            // (different path/name/dir/size/mtime), so the wrapper is bound to *this* iterator's pages.
            CloseableIterator<Page> wrapped = wrapWithVirtualColumns(
                withEncoder,
                overlayFileLocation(fileSplit.partitionValues(), fileSplit.path()),
                state.producerBlockFactory
            );
            wrapped = releasingReader(wrapped, fileReader);
            pages = null;
            assignPages(state, wrapped);
            return true;
        } catch (Exception e) {
            state.buffer.commitInFlightBytes();
            closeQuietly(pages);
            closeMinted(fileReader);
            state.buffer.finishInFlightBytes();
            if (e instanceof IOException io) throw io;
            if (e instanceof RuntimeException re) throw re;
            throw new IOException(e);
        }
    }

    /**
     * The header columns of {@code fileSplit}'s file, read over the whole file rather than the split's range so a
     * compressed file is decompressed from its start. Remembered for the next split of the same file.
     */
    @Nullable
    private List<String> headerColumnsFor(FileSplit fileSplit, FormatReader fileReader, ProducerState state) throws IOException {
        if (fileSplit.path().equals(state.lastHeaderPath)) {
            return state.lastHeaderColumns;
        }
        StorageObject headerObject = FileSplitProvider.newObjectForFile(storageProvider, fileSplit);
        attachStorageMetrics(headerObject); // before any read, as for the schema probe above
        List<String> headerColumns;
        try {
            headerColumns = fileReader.fileHeaderColumns(headerObject);
        } finally {
            foldObjectMetrics(state.buffer, headerObject);
        }
        state.lastHeaderPath = fileSplit.path();
        state.lastHeaderColumns = headerColumns;
        return headerColumns;
    }

    /**
     * Batch-read path: claims {@code max(1, ceil(remaining / (parallelism * 2)))} splits from the
     * queue at once and opens a single {@link RangeAwareFormatReader#readAll} iterator over all of
     * them. This allows the reader to process the files concurrently in a single
     * async call rather than paying one sequential S3 round-trip per file.
     * <p>
     * Only called when {@link #batchReadCapable} is {@code true}, which requires no partition-column
     * injection (incompatible with a unified batch iterator) — and which no reader satisfies today, so
     * this method is currently never entered.
     */
    private boolean openNextBatch(ProducerState state) throws IOException {
        if (stopIfNoFurtherCandidates()) {
            return false;
        }
        int remaining = state.queue.remaining();
        if (remaining == 0) {
            releaseQueueClaim(state);
            maybeStartRefill(state);
            return false;
        }
        int claimSize = Math.max(1, Math.ceilDiv(remaining, parallelism * 2));
        releaseQueueClaim(state);
        List<ExternalSplit> claims = state.queue.nextSplits(claimSize);
        if (claims.isEmpty()) {
            maybeStartRefill(state);
            return false;
        }
        state.holdingClaims.set(claims.size());

        List<RangeAwareFormatReader.SplitRef> splitRefs = new ArrayList<>(claims.size());
        for (ExternalSplit claim : claims) {
            for (ExternalSplit leaf : flattenToLeaves(claim)) {
                if (leaf instanceof FileSplit fs) {
                    StorageObject obj = FileSplitProvider.newObjectForFile(storageProvider, fs);
                    // Batch path reads several objects together — attach each before readAll() opens them.
                    attachStorageMetrics(obj);
                    splitRefs.add(new RangeAwareFormatReader.SplitRef(obj, fs.offset(), fs.length()));
                }
            }
        }

        if (splitRefs.isEmpty()) {
            return false;
        }

        // Batch-read path is gated on partitionColumnNames.isEmpty() in {@link #batchReadCapable},
        // so dataProjectedColumns() returns the full attribute list and no virtual-column wrapping
        // is needed. Wrap the operator-minted reader with the first claimed object's codec so a
        // future homogeneous gzip batch decompresses. Mixed gzip+plain in one batch still cannot
        // share one RangeAwareFormatReader — keep batchReadCapable false until readAll is per-split.
        // readerForMapping(null, ...) skips per-file filter adaptation (no single mapping covers the
        // whole batch) but still applies dynamic threshold — consistent with the slice-queue and
        // multi-file paths, and correct once filter adaptation is extended to the batch path.
        List<String> cols = dataProjectedColumns();
        String firstObjectName = objectNameOf(splitRefs.get(0).object());
        RangeAwareFormatReader rangeReader = (RangeAwareFormatReader) bindProducerFactory(
            wrapForObject(readerForMapping(null), firstObjectName),
            state.producerBlockFactory
        );
        CloseableIterator<Page> pages = null;
        try {
            pages = rangeReader.readAll(splitRefs, cols, batchSize);
            pages = applyRowPositionStrategy(rangeReader, pages, cols);
            pages = releasingReader(pages, rangeReader);
            CloseableIterator<Page> toAssign = pages;
            pages = null;
            assignPages(state, toAssign);
            return true;
        } catch (Exception e) {
            closeQuietly(pages);
            closeMinted(rangeReader);
            if (e instanceof IOException io) throw io;
            if (e instanceof RuntimeException re) throw re;
            throw new IOException(e);
        }
    }

    /**
     * Open the next file iterator in the multi-file path. Returns {@code false} if all files
     * have been processed.
     */
    private boolean openNextMultiFile(ProducerState state) throws IOException {
        if (noFurtherCandidates()) {
            return false;
        }
        FileList files = state.fileList;
        assert files != null;
        if (state.fileIndex >= files.fileCount()) {
            return false;
        }
        int fileIndex = state.fileIndex++;
        state.currentSplitIndex = fileIndex + 1;
        state.buffer.setCurrentSplit(state.currentSplitIndex);
        List<String> cols = state.projectedColumns;

        // Per-file partition values so _file.path/name/directory/size/modified reflect *this*
        // file rather than the factory's pre-resolution values. Merge precedence (base -> top):
        // Hive partition values, then standard ES metadata constants (dedicated names win on a
        // smuggled-key collision — same order mergeStandardMetadata applies on the slice-queue
        // and single-file paths), then _file.* values (disjoint namespace, must reflect this file).
        Map<String, Object> perFileValues = partitionValues;
        if (partitionColumnNames.isEmpty() == false) {
            perFileValues = new HashMap<>(partitionValues);
            if (standardMetadataPerFileNames.isEmpty() == false) {
                perFileValues.putAll(ExternalMetadataColumns.extractPerFileConstants());
            }
            perFileValues.putAll(FileMetadataColumns.extractValues(files, fileIndex));
        }

        CloseableIterator<Page> pages = null;
        FormatReader fileReader = null;
        try {
            StoragePath filePath = files.path(fileIndex);
            long size = files.size(fileIndex);
            long mtime = files.lastModifiedMillis(fileIndex);
            StorageObject obj = FileSplitProvider.newObject(storageProvider, filePath, size, mtime, files.version(fileIndex));
            attachStorageMetrics(obj); // before any read — see note at the single-object dispatch above
            state.buffer.trackStorageObject(obj);
            // Pull this file's coordinator-inferred schema from schemaInfo when available, so the
            // reader is pinned to the same inference the per-file ColumnMapping was built against.
            ColumnMapping mapping = null;
            List<DatasetField> perFileReadSchema = null;
            if (state.schemaInfo != null) {
                SchemaReconciliation.FileSchemaInfo info = state.schemaInfo.get(filePath);
                if (info != null) {
                    mapping = info.mapping();
                    perFileReadSchema = info.fileSchema().withUnsupported(queryDataSchema.unsupportedNames()).attributes();
                }
            }
            List<String> perFileCols = perFileQueryProjection(cols, perFileReadSchema, expandedColumns, renames);
            if (mapping != null && queryDataSchema.isEmpty() == false) {
                mapping = ColumnMapping.alignToQuery(queryDataSchema, perFileReadSchema, perFileCols);
            }
            // Filter adaptation uses the query-width mapping. An empty queryDataSchema (COUNT(*),
            // KEEP-partition-only) skips adaptSchema and must not hand mapFilters a unified-width
            // mapping; pass null so pushedExpressions reach the reader unchanged, as before.
            fileReader = bindProducerFactory(
                wrapForObject(
                    readerForMapping(queryDataSchema.isEmpty() ? null : mapping).withReadConfig(
                        readConfigFingerprinter.apply(perFileReadSchema)
                    ),
                    filePath.objectName()
                ),
                state.producerBlockFactory
            );
            SharedErrorBudget fileBudget = SharedErrorBudget.forPolicy(errorPolicy, filePath.objectName());
            pages = openWithParallelism(
                fileReader,
                obj,
                PhysicalNames.translateNames(perFileCols, renames),
                errorPolicy,
                false,
                true,
                // Whole-file read of one file in a multi-file list: the file is its own final split, so its
                // trailing segment reaches EOF and may close the last stripe.
                true,
                // Physical (translated) names so harvest keys stay physical; see the split path above.
                PhysicalNames.translateSchema(perFileReadSchema, renames),
                0L,
                statisticsCaptureSink(state.buffer),
                state.buffer::recordWarning,
                bufferedInformationalWarningSink(state.buffer),
                state.buffer.readCounters(),
                state.formatCounters,
                state.producerBlockFactory
            );
            boolean adapterOwnsRowCount = pages != null;
            if (pages == null) {
                FormatReadContext ctx = FormatReadContext.builder()
                    .projectedColumns(PhysicalNames.translateNames(perFileCols, renames))
                    .batchSize(batchSize)
                    .rowLimit(sourceReaderRowLimit())
                    .errorPolicy(errorPolicy)
                    .readSchema(PhysicalNames.translateSchema(perFileReadSchema, renames))
                    .maxRecordBytes(maxRecordBytes)
                    .statsColumnScope(statsColumnScope)
                    .statsMaxExtremumBytes(statsMaxExtremumBytes)
                    .informationalWarningSink(bufferedInformationalWarningSink(state.buffer))
                    .breaker(producerBreaker(state.producerBlockFactory))
                    .sharedErrorBudget(fileBudget)
                    .readCounters(state.formatCounters)
                    .build();
                final var thisFileReader = fileReader;
                pages = state.buffer.readCounters().meteredCpu(() -> thisFileReader.read(obj, ctx));
            }
            pages = applyRowPositionStrategy(fileReader, pages, perFileCols);
            pages = StatsCapturingIterator.wrap(pages, statisticsCaptureSink(state.buffer));
            CloseableIterator<Page> adapted = adaptSchema(
                pages,
                mapping,
                state.producerBlockFactory,
                perFileReadSchema,
                perFileCols,
                bufferedInformationalWarningSink(state.buffer),
                adapterOwnsRowCount
                    ? ColumnarRowDropHelper.forSharedBudgetOwner(fileBudget)
                    : ColumnarRowDropHelper.forSharedBudget(fileBudget)
            );
            CloseableIterator<Page> withEncoder = wrapWithEncoderIfNeeded(adapted, perFileCols, state.driverContext);
            // Per-file virtual-column iterator (built with FileMetadataColumns.extractValues for
            // this file) so {@code _file.*} columns carry the right values for the current file.
            CloseableIterator<Page> wrapped = wrapWithVirtualColumns(withEncoder, perFileValues, state.producerBlockFactory);
            wrapped = releasingReader(wrapped, fileReader);
            pages = null;
            assignPages(state, wrapped);
            return true;
        } catch (Exception e) {
            state.buffer.commitInFlightBytes();
            closeQuietly(pages);
            closeMinted(fileReader);
            state.buffer.finishInFlightBytes();
            if (e instanceof IOException io) throw io;
            if (e instanceof RuntimeException re) throw re;
            throw new IOException(e);
        }
    }

    /**
     * Publishes the just-opened object's read/retry events to the node {@link ExternalSourceMetrics}. The
     * sink stays attached to the object's counters for the rest of its life. Best-effort: an
     * instrumentation failure must never break the producer loop. The raw storage scheme is stored on the sink;
     * {@link ExternalSourceMetrics} folds it to one canonical token (s3/gcs/azure/http/file) on lookup, so the
     * scheme is the only, low-cardinality, dimension. This guard wraps the non-record {@code attachMetrics} /
     * {@code path()} calls, so it stays (the record methods self-guard separately).
     * <p>
     * <b>Attach ordering vs the scope invariant:</b> the sink is attached before the first READ so read requests are
     * counted, but attach ordering relative to metadata probes is NOT what keeps the read-scoped {@code storage.*}
     * registry metrics read-only. Some metadata probes actually run AFTER attach (the COUNT(*) macro-split
     * {@code fileReader.metadata()} and {@code ParallelParsingCoordinator}'s opening {@code storageObject.length()}),
     * so the real guard is profile-only routing of metadata ops, not attach ordering: on a retryable provider
     * {@code RetryableStorageObject} runs {@code length}/{@code lastModified}/{@code exists} with
     * {@code RetryPolicy.RetryTelemetry.NONE} and routes their retries through the profile-only counter, so a metadata
     * retry/error/stall never feeds the registry sink and cannot leak past {@code storage.requests.total}
     * (retries/errors/read_stall &le; requests) regardless of when the probe fires relative to this attach.
     */
    private void attachStorageMetrics(StorageObject obj) {
        // Before any read, so this is the listed version and never a pin the read acquired.
        String version = obj.version();
        if (version != null) {
            listedVersions.merge(obj.path().toString(), version, (prior, next) -> prior.equals(next) ? prior : "");
        }
        try {
            obj.attachMetrics(externalSourceMetrics, obj.path().scheme());
        } catch (Exception e) {
            logger.trace(() -> "telemetry: attachMetrics failed for " + obj, e);
        }
    }

    /** The provenance keys a statistics contribution for {@code path} carries; empty when none is known. */
    private Map<String, Object> statsProvenance(String path) {
        String producer = statsProducer == null ? null : statsProducer.get();
        String version = listedVersions.get(path);
        if (version != null && version.isEmpty()) {
            version = null;
        }
        if (producer == null) {
            return version == null ? Map.of() : Map.of(ExternalStats.OBJECT_VERSION_KEY, version);
        }
        return version == null
            ? Map.of(ExternalStats.SOURCE_IDENTITY_KEY, producer)
            : Map.of(ExternalStats.SOURCE_IDENTITY_KEY, producer, ExternalStats.OBJECT_VERSION_KEY, version);
    }

    /**
     * Folds an untracked object's full snapshot into the buffer. Used for COUNT(*) schema
     * probes that must not {@link AsyncExternalSourceBuffer#trackStorageObject} the schema
     * object (the file object is already tracked).
     */
    private static void foldObjectMetrics(AsyncExternalSourceBuffer buffer, StorageObject obj) {
        if (obj == null) {
            return;
        }
        try {
            buffer.addDiskCacheStats(obj.diskCacheStats());
        } catch (Exception e) {
            logger.trace(() -> "telemetry: foldObjectMetrics diskCacheStats failed for " + obj, e);
        }
        try {
            StorageObjectMetrics metrics = obj.metrics();
            if (metrics == null) {
                return;
            }
            buffer.addBytesRead(metrics.bytesRead());
            buffer.addRequestCount(metrics.requestCount());
            buffer.addRetryCount(metrics.retryCount());
        } catch (Exception e) {
            logger.trace(() -> "telemetry: foldObjectMetrics failed for " + obj, e);
        }
    }

    private void startNativeAsyncRead(
        StorageObject storageObject,
        List<String> projectedColumns,
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ProducerMemory memory,
        FormatReader operatorReader,
        @Nullable FormatReadCounters formatCounters
    ) {
        if (noFurtherCandidates()) {
            buffer.finish(false);
            driverContext.removeAsyncAction();
            releaseOperator();
            return;
        }
        buffer.setSplitsTotal(1);
        buffer.setCurrentSplit(1);
        FormatReadContext ctx = FormatReadContext.builder()
            .projectedColumns(PhysicalNames.translateNames(projectedColumns, renames))
            .batchSize(batchSize)
            .rowLimit(sourceReaderRowLimit())
            .errorPolicy(errorPolicy)
            .maxRecordBytes(maxRecordBytes)
            .statsColumnScope(statsColumnScope)
            .statsMaxExtremumBytes(statsMaxExtremumBytes)
            .informationalWarningSink(bufferedInformationalWarningSink(buffer))
            .readCounters(formatCounters)
            .build();
        // No split here — this rail reads one whole file, so the pre-prune unified schema IS that file's schema.
        FormatReader reader = bindProducerFactory(
            wrapForObject(
                readerWithDynamicThreshold(operatorReader).withReadConfig(readConfigFingerprinter.apply(unifiedReadSchema)),
                objectNameOf(storageObject)
            ),
            memory.blockFactory()
        );
        long wallStart = System.nanoTime();
        reader.readAsync(storageObject, ctx, executor, buffer.readCounters(), ActionListener.wrap(iterator -> {
            // record wall time async took
            buffer.readCounters().add(System.nanoTime() - wallStart, 0L);
            CloseableIterator<Page> wrapped;
            try {
                wrapped = applyRowPositionStrategy(reader, iterator, projectedColumns);
                wrapped = releasingReader(wrapped, reader);
            } catch (Exception ex) {
                closeQuietly(iterator);
                closeMinted(reader);
                throw ex;
            }
            consumePagesInBackground(wrapped, buffer, driverContext, memory, storageObject, projectedColumns, formatCounters);
        }, e -> {
            closeMinted(reader);
            buffer.onFailure(e);
            driverContext.removeAsyncAction();
            releaseOperator();
        }));
    }

    private void startSyncWrapperRead(
        StorageObject storageObject,
        List<String> projectedColumns,
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ProducerMemory memory,
        FormatReader operatorReader,
        @Nullable FormatReadCounters formatCounters
    ) {
        if (noFurtherCandidates()) {
            buffer.finish(false);
            driverContext.removeAsyncAction();
            releaseOperator();
            return;
        }
        buffer.setSplitsTotal(1);
        buffer.setCurrentSplit(1);
        ActionListener<Void> failureListener = failureListener(buffer, driverContext);
        executor.execute(ActionRunnable.run(failureListener, () -> {
            // Split-less whole-file read, as in the native-async branch above: the unified schema is this file's.
            FormatReader reader = bindProducerFactory(
                wrapForObject(
                    readerWithDynamicThreshold(operatorReader).withReadConfig(readConfigFingerprinter.apply(unifiedReadSchema)),
                    objectNameOf(storageObject)
                ),
                memory.blockFactory()
            );
            boolean owned = false;
            try {
                // Install the hard-cancel signal as the ambient StorageRetryCancellation scope for the blocking open,
                // so a parked storage retry/throttle backoff aborts on cancel rather than sleeping out its budget.
                CloseableIterator<Page> pages = StorageRetryCancellation.callWithCancellation(buffer::readCancelled, () -> {
                    CloseableIterator<Page> opened = openWithParallelism(
                        reader,
                        storageObject,
                        PhysicalNames.translateNames(projectedColumns, renames),
                        errorPolicy,
                        false,
                        true,
                        // Single whole-file read: the file is its own final split, so its trailing segment reaches EOF.
                        true,
                        null,
                        0L,
                        statisticsCaptureSink(buffer),
                        buffer::recordWarning,
                        bufferedInformationalWarningSink(buffer),
                        buffer.readCounters(),
                        formatCounters,
                        memory.blockFactory()
                    );
                    if (opened == null) {
                        FormatReadContext ctx = FormatReadContext.builder()
                            .projectedColumns(PhysicalNames.translateNames(projectedColumns, renames))
                            .batchSize(batchSize)
                            .rowLimit(sourceReaderRowLimit())
                            .errorPolicy(errorPolicy)
                            .maxRecordBytes(maxRecordBytes)
                            .statsColumnScope(statsColumnScope)
                            .statsMaxExtremumBytes(statsMaxExtremumBytes)
                            .informationalWarningSink(bufferedInformationalWarningSink(buffer))
                            .breaker(memory.breaker())
                            .readCounters(formatCounters)
                            .build();
                        opened = buffer.readCounters().meteredCpu(() -> reader.read(storageObject, ctx));
                    }
                    return opened;
                });
                // Wrap with the deferred-extraction encoder (no-op when not enabled), then with the
                // virtual-column iterator so {@code _file.*} columns flow through the producer pipeline
                // alongside the data columns.
                final CloseableIterator<Page> finalPages;
                try {
                    pages = applyRowPositionStrategy(reader, pages, projectedColumns);
                    pages = StatsCapturingIterator.wrap(pages, statisticsCaptureSink(buffer));
                    CloseableIterator<Page> withEncoder = wrapWithEncoderIfNeeded(pages, projectedColumns, driverContext);
                    finalPages = releasingReader(
                        wrapWithVirtualColumns(withEncoder, overlayFileLocation(partitionValues, path), memory.blockFactory()),
                        reader
                    );
                    owned = true;
                } catch (Exception e) {
                    closeQuietly(pages);
                    throw e;
                }
                drainPagesAsync(
                    finalPages,
                    buffer,
                    // Cold-path drain resumes on the consumer pool (esql_worker), not the read/parse pool, so the
                    // drain never competes with parser workers for I/O threads. See runProducerLoop's split.
                    producerExecutor,
                    // Ambient hard-cancel signal so the drain's page-pull backoff aborts on cancel.
                    buffer::readCancelled,
                    this::noFurtherCandidates,
                    page -> deliverPage(page, buffer),
                    // Close the iterator chain and record telemetry BEFORE notifying the buffer:
                    // closing publishes the finalize marker into the capture sink (via
                    // StatsCapturingIterator and the parallel coordinators' finalize hook) and
                    // flushes MeteredInputStream's last partial 256 KiB into the still-tracked
                    // object. recordSingleFileTelemetry then folds bytes_read / splits_processed /
                    // format-reader status. The Driver may snapshot status() synchronously the
                    // moment buffer.finish(false) flips isFinished() to true; notifying the buffer
                    // first opens a window where the snapshot lacks the marker (reconciler discards
                    // the partial contributions) and the telemetry counters (profile shows zeros
                    // for an operator that did real work). Telemetry runs on both success and
                    // failure to match the previous runAfter semantics.
                    ActionListener.runAfter(ActionListener.wrap(v -> {
                        closeAndRecordSingleFileTelemetry(buffer, formatCounters, finalPages);
                        buffer.finish(false);
                    }, e -> {
                        closeAndRecordSingleFileTelemetry(buffer, formatCounters, finalPages);
                        buffer.onFailure(e);
                    }), () -> {
                        driverContext.removeAsyncAction();
                        releaseOperator();
                    })
                );
            } finally {
                if (owned == false) {
                    closeMinted(reader);
                }
            }
        }));
    }

    /**
     * The sink per-file statistics are captured into, or {@code null} under {@link StripeColumnScope#NONE}.
     * A {@code null} sink is the off switch {@link StatsCapturingIterator#wrap} and both parsing coordinators
     * guard on.
     * <p>
     * Not {@code FormatReadContext.statsStripeSink}, whose {@code null} means the chunk publishes its own stripe
     * pieces instead of staging them.
     */
    @Nullable
    private ConcurrentMap<String, List<Map<String, Object>>> statisticsCaptureSink(AsyncExternalSourceBuffer buffer) {
        return statsColumnScope == StripeColumnScope.NONE ? null : buffer.capturedSourceMetadataSink();
    }

    private void consumePagesInBackground(
        CloseableIterator<Page> pages,
        AsyncExternalSourceBuffer buffer,
        DriverContext driverContext,
        ProducerMemory memory,
        StorageObject storageObject,
        List<String> projectedColumns,
        @Nullable FormatReadCounters formatCounters
    ) {
        final CloseableIterator<Page> capturing = StatsCapturingIterator.wrap(pages, statisticsCaptureSink(buffer));
        ActionListener<Void> failureListener = ActionListener.wrap(v -> {}, e -> {
            closeQuietly(capturing);
            if (isRegistryClosedAfterBufferFinished(e, buffer) == false) {
                buffer.onFailure(e);
            }
            driverContext.removeAsyncAction();
            releaseOperator();
        });
        executor.execute(ActionRunnable.run(failureListener, () -> {
            CloseableIterator<Page> withEncoder = wrapWithEncoderIfNeeded(capturing, projectedColumns, driverContext);
            CloseableIterator<Page> wrapped = wrapWithVirtualColumns(
                withEncoder,
                overlayFileLocation(partitionValues, path),
                memory.blockFactory()
            );
            drainPagesAsync(
                wrapped,
                buffer,
                // Cold-path drain resumes on the consumer pool (esql_worker); see startSyncWrapperRead / runProducerLoop.
                producerExecutor,
                // Ambient hard-cancel signal so the drain's page-pull backoff aborts on cancel.
                buffer::readCancelled,
                this::noFurtherCandidates,
                page -> deliverPage(page, buffer),
                // See startSyncWrapperRead: close the iterator chain and record telemetry
                // before notifying the buffer so the finalize marker and the telemetry
                // counters reach the operator status snapshot before isFinished() flips.
                ActionListener.runAfter(ActionListener.wrap(v -> {
                    closeAndRecordSingleFileTelemetry(buffer, formatCounters, wrapped);
                    buffer.finish(false);
                }, e -> {
                    closeAndRecordSingleFileTelemetry(buffer, formatCounters, wrapped);
                    buffer.onFailure(e);
                }), () -> {
                    driverContext.removeAsyncAction();
                    releaseOperator();
                })
            );
        }));
    }

    /**
     * Commits published chunks, closes {@code pages} so {@link
     * org.elasticsearch.xpack.esql.datasources.spi.MeteredInputStream} flushes its last partial
     * 256 KiB, then records single-file telemetry. Closing while the object is still tracked is
     * what makes {@code bytes_read} exact for stream formats.
     */
    private static void closeAndRecordSingleFileTelemetry(
        AsyncExternalSourceBuffer buffer,
        @Nullable FormatReadCounters formatCounters,
        CloseableIterator<Page> pages
    ) {
        buffer.commitInFlightBytes();
        closeQuietly(pages);
        recordSingleFileTelemetry(buffer, formatCounters);
    }

    /**
     * Records final telemetry for the single-file producer paths
     * ({@link #startNativeAsyncRead}, {@link #startSyncWrapperRead}): increments
     * splits_processed, folds the tracked object's live bytes into committed, and
     * forwards the latest format-reader counter snapshot. Best-effort: any
     * accessor that misbehaves (e.g. returns {@code null} from a test mock) is
     * tolerated so telemetry can never short-circuit the lifecycle callbacks.
     * Callers must close the iterator first so the stream remainder is published,
     * then invoke this while {@code metrics()} is still valid.
     */
    private static void recordSingleFileTelemetry(AsyncExternalSourceBuffer buffer, @Nullable FormatReadCounters formatCounters) {
        buffer.incSplitsProcessed();
        buffer.finishInFlightBytes();
        if (formatCounters == null) {
            return;
        }
        try {
            buffer.recordFormatReaderStatus(formatCounters.snapshot());
        } catch (Exception e) {
            logger.trace(() -> "telemetry: format-reader statusSnapshot failed", e);
        }
    }

    private static List<ExternalSplit> flattenToLeaves(ExternalSplit split) {
        if (split instanceof CoalescedSplit coalesced == false) {
            return List.of(split);
        }
        List<ExternalSplit> leaves = new ArrayList<>();
        ArrayDeque<ExternalSplit> stack = new ArrayDeque<>();
        stack.push(split);
        while (stack.isEmpty() == false) {
            ExternalSplit current = stack.pop();
            if (current instanceof CoalescedSplit nested) {
                List<ExternalSplit> children = nested.children();
                for (int i = children.size() - 1; i >= 0; i--) {
                    stack.push(children.get(i));
                }
            } else {
                leaves.add(current);
            }
        }
        return leaves;
    }

    /**
     * Failure-only listener for {@link #startSyncWrapperRead}: fires when the blocking open or
     * wrapping phase throws before the drain is reached, so the drain's own {@code runAfter}
     * never executes. Mirrors the inline listener in {@link #consumePagesInBackground} — both
     * must call {@code releaseOperator()} or the per-query concurrency budget never deregisters
     * from the allocator.
     */
    private ActionListener<Void> failureListener(AsyncExternalSourceBuffer buffer, DriverContext driverContext) {
        return ActionListener.wrap(v -> {}, e -> {
            if (isRegistryClosedAfterBufferFinished(e, buffer) == false) {
                buffer.onFailure(e);
            }
            driverContext.removeAsyncAction();
            releaseOperator();
        });
    }

    /** Package-private for tests verifying over-release clamps at {@link #OPERATOR_CLOSED}. */
    void releaseOperator() {
        int prev = operatorRefCount.getAndUpdate(cur -> {
            assert cur > 0 : "operator hold released more often than acquired: " + cur;
            return releaseStateTransition(cur);
        });
        if (prev >= 0 && prev <= 1) {
            if (sliceQueue != null) {
                // An Error escaping sliceQueue.close() skips closeDynamicThreshold()/onClose below;
                // RuntimeException from abort hooks is absorbed by closeAbortBestEffort.
                sliceQueue.close();
            }
            closeDynamicThreshold();
            FormatReaders.closeDistinctFrom(formatReader, registryPrototype);
            if (onClose != null) {
                if (deferredExtraction) {
                    // Don't close onClose here — the deferred extraction path keeps using the storage
                    // (and thus the per-query budget) after the last source operator finishes
                    // producing. Release the factory's ref instead; the budget closes once every
                    // SourceExtractors registry has also been closed.
                    releaseDeferredCloseRef();
                } else {
                    closeQuietly(onClose);
                }
            }
        }
    }

    /**
     * Pure release state transition: decrements active holds and clamps {@code <= 1} to
     * {@link #OPERATOR_CLOSED} so an unexpected over-release in production never escapes the
     * closed state. Package-private for unit tests.
     */
    static int releaseStateTransition(int cur) {
        return cur <= 1 ? OPERATOR_CLOSED : cur - 1;
    }

    /** Package-private for tests verifying lifecycle state clamping. */
    int operatorStateForTest() {
        return operatorRefCount.get();
    }

    /**
     * Close page-iterator {@code pages} together with any per-file remints distinct from
     * {@link #formatReader}. {@code null} pages still close the remints (failed open).
     */
    private CloseableIterator<Page> releasingReader(CloseableIterator<Page> pages, FormatReader... minted) {
        return FormatReaders.releasing(pages, formatReader, minted);
    }

    private void closeMinted(FormatReader... minted) {
        FormatReaders.closeAll(formatReader, minted);
    }

    private static void closeQuietly(Closeable closeable) {
        if (closeable != null) {
            IOUtils.closeWhileHandlingException(closeable);
        }
    }

    private static void closeQuietly(CloseableIterator<?> iterator) {
        if (iterator != null) {
            IOUtils.closeWhileHandlingException(iterator);
        }
    }

    /**
     * Resolves the effective inner reader and codec from a possibly-wrapped format reader.
     * Used by dispatch sites to determine whether streaming parallel parsing is applicable.
     */
    static SegmentableFormatReader resolveSegmentableReader(FormatReader reader) {
        if (reader instanceof SegmentableFormatReader seg) {
            return seg;
        }
        if (reader instanceof CompressionDelegatingFormatReader cdr && cdr.unwrap() instanceof SegmentableFormatReader seg) {
            return seg;
        }
        return null;
    }

    /**
     * Single source of truth for how a {@link FormatReader} should be dispatched against parsing parallelism.
     * Both {@link #openWithParallelism} and {@link #describe} resolve the same enum so the runtime path
     * and the diagnostic string cannot drift.
     */
    enum ParallelDispatchMode {
        /** Reader is a {@link SegmentableFormatReader} over an uncompressed input whose splitter supports strided probing. */
        SEGMENTABLE_UNCOMPRESSED,
        /**
         * Reader is a {@link SegmentableFormatReader} over an uncompressed input whose splitter cannot be probed at
         * arbitrary offsets (quoted CSV/TSV with embedded newlines). Read the whole file as one sequential stream through
         * the streaming coordinator so boundaries are found quote-aware in a single pass.
         */
        SEGMENTABLE_UNCOMPRESSED_SEQUENTIAL,
        /** Reader wraps a stream-only codec (gzip, zstd); use the streaming-parallel coordinator. */
        STREAM_ONLY_COMPRESSED,
        /** Reader wraps a splittable / indexed codec (bzip2); falls back to single-threaded reads for now. */
        SPLITTABLE_OR_INDEXED_COMPRESSED,
        /** Reader is not segmentable; parallel parsing does not apply. */
        NOT_PARALLELIZABLE
    }

    static ParallelDispatchMode resolveDispatchMode(FormatReader reader) {
        SegmentableFormatReader seg = resolveSegmentableReader(reader);
        if (seg == null) {
            return ParallelDispatchMode.NOT_PARALLELIZABLE;
        }
        // Compression is resolved first so a compressed file stays on the compressed path (decoding correctly) rather
        // than the uncompressed one.
        if (reader instanceof CompressionDelegatingFormatReader cdr) {
            DecompressionCodec codec = cdr.codec();
            if (codec instanceof SplittableDecompressionCodec || codec instanceof IndexedDecompressionCodec) {
                return ParallelDispatchMode.SPLITTABLE_OR_INDEXED_COMPRESSED;
            }
            return ParallelDispatchMode.STREAM_ONLY_COMPRESSED;
        }
        RecordSplitter splitter = seg.recordSplitter();
        // A null splitter (only reachable from mocks) keeps the strided default.
        if (splitter != null && splitter.supportsStridedProbing() == false) {
            return ParallelDispatchMode.SEGMENTABLE_UNCOMPRESSED_SEQUENTIAL;
        }
        return ParallelDispatchMode.SEGMENTABLE_UNCOMPRESSED;
    }

    /**
     * As the overload with file header columns, without any.
     */
    CloseableIterator<Page> openWithParallelism(
        FormatReader reader,
        StorageObject obj,
        List<String> cols,
        ErrorPolicy policy,
        boolean recordAlignedMacroSplit,
        boolean splitIncludesFileLeader,
        boolean splitIsFileFinal,
        @Nullable List<DatasetField> perFileReadSchema,
        long baseFileOffset,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        @Nullable Consumer<String> partialResultsWarningSink,
        @Nullable Consumer<String> warningSink,
        @Nullable ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters,
        @Nullable BlockFactory producerFactory
    ) throws IOException {
        return openWithParallelism(
            reader,
            obj,
            cols,
            policy,
            recordAlignedMacroSplit,
            splitIncludesFileLeader,
            splitIsFileFinal,
            perFileReadSchema,
            baseFileOffset,
            captureSink,
            partialResultsWarningSink,
            warningSink,
            readCounters,
            formatCounters,
            producerFactory,
            null
        );
    }

    /**
     * As the overload without it, plus the file's header columns, read once per file by the caller; {@code null} for a
     * split that reads its own header (the file's only split).
     */
    CloseableIterator<Page> openWithParallelism(
        FormatReader reader,
        StorageObject obj,
        List<String> cols,
        ErrorPolicy policy,
        boolean recordAlignedMacroSplit,
        boolean splitIncludesFileLeader,
        boolean splitIsFileFinal,
        @Nullable List<DatasetField> perFileReadSchema,
        long baseFileOffset,
        @Nullable ConcurrentMap<String, List<Map<String, Object>>> captureSink,
        @Nullable Consumer<String> partialResultsWarningSink,
        @Nullable Consumer<String> warningSink,
        @Nullable ExternalReadCounters readCounters,
        @Nullable FormatReadCounters formatCounters,
        @Nullable BlockFactory producerFactory,
        @Nullable List<String> fileHeaderColumns
    ) throws IOException {
        if (rowLimit != FormatReader.NO_LIMIT || parsingParallelism <= 1) {
            // LIMIT and p<=1 never enter SPPC, so they take no streaming floor / extra
            // NodeByteBudget charges. The single-thread reader owns its own buffers.
            return null;
        }
        ParallelDispatchMode mode = resolveDispatchMode(reader);
        switch (mode) {
            case NOT_PARALLELIZABLE -> {
                return null;
            }
            case SEGMENTABLE_UNCOMPRESSED -> {
                SegmentableFormatReader seg = resolveSegmentableReader(reader);
                return ParallelParsingCoordinator.parallelRead(
                    seg,
                    obj,
                    cols,
                    batchSize,
                    parsingParallelism,
                    executor,
                    policy,
                    recordAlignedMacroSplit,
                    splitIncludesFileLeader,
                    perFileReadSchema,
                    baseFileOffset,
                    parallelParseWindow(),
                    captureSink,
                    maxRecordBytes,
                    statsStripeSize,
                    statsColumnScope,
                    statsMaxExtremumBytes,
                    splitIsFileFinal,
                    externalSourceMetrics,
                    warningSink,
                    readCounters,
                    formatCounters,
                    this::noFurtherCandidates,
                    fileHeaderColumns
                );
            }
            case SEGMENTABLE_UNCOMPRESSED_SEQUENTIAL -> {
                SegmentableFormatReader seg = resolveSegmentableReader(reader);
                RecordSplitter splitter = seg.recordSplitter();
                // Proven-capable quoted/escaped CSV/TSV: the proven probe and exact walk guarantee every split
                // boundary is a true record start, so the seekable coordinator reads any range correctly - a
                // non-leader macro-split range or the whole file alike (leader-aware, baseFileOffset-correct,
                // absolute _stats coverage). It is also size-aware: a file below twice the reader's minimum
                // segment size reads single-threaded and a larger one range-macro-splits with a bounded
                // as-ready queue, so the buffer footprint scales with the open-segment window. The streaming
                // coordinator below eagerly allocates parallelism-many segment-sized (1 MiB) buffers per file
                // up front; that is necessary for a sequential-only stream but wastes memory on a seekable
                // file, and at high parallelism and concurrency it exhausts the heap.
                if (splitter != null && splitter.supportsProvenProbing()) {
                    return ParallelParsingCoordinator.parallelRead(
                        seg,
                        obj,
                        cols,
                        batchSize,
                        parsingParallelism,
                        executor,
                        policy,
                        recordAlignedMacroSplit,
                        splitIncludesFileLeader,
                        perFileReadSchema,
                        baseFileOffset,
                        parallelParseWindow(),
                        captureSink,
                        maxRecordBytes,
                        statsStripeSize,
                        statsColumnScope,
                        statsMaxExtremumBytes,
                        splitIsFileFinal,
                        externalSourceMetrics,
                        warningSink,
                        readCounters,
                        formatCounters,
                        this::noFurtherCandidates,
                        fileHeaderColumns
                    );
                }
                // Bracket multi-value CSV cannot prove a record start at a mid-file offset (bracket depth is
                // unbounded), so it is never macro-split: discovery gates it to a single whole-file split, read
                // as one sequential stream through the streaming coordinator, which finds record boundaries
                // quote-aware in a single pass and parses the resulting chunks in parallel. The stream begins at
                // the file leader, so chunk 0 carries the header exactly as the streaming path expects.
                //
                // A non-leader or mid-file range here has no correct read: its arbitrary start cannot be probed
                // (an in-quote newline would be misread as a record terminator), so neither this streaming path
                // nor a single-threaded fallback can read it. The reachable cause is a mixed-version cluster
                // where an older coordinator that predates whole-file gating produced such a split (FileSplit is
                // a NamedWriteable). Declining to a single-threaded mid-file read would read mid-file and
                // silently miscount, so throw instead.
                if (splitIncludesFileLeader == false || baseFileOffset != 0L || recordAlignedMacroSplit) {
                    throw new IllegalStateException(
                        "quoted uncompressed reads must be whole-file splits; got leader="
                            + splitIncludesFileLeader
                            + " offset="
                            + baseFileOffset
                            + " recordAlignedMacroSplit="
                            + recordAlignedMacroSplit
                    );
                }
                return StreamingParallelParsingCoordinator.parallelRead(
                    seg,
                    obj::newStream,
                    obj,
                    cols,
                    batchSize,
                    parsingParallelism,
                    executor,
                    policy,
                    perFileReadSchema,
                    baseFileOffset,
                    maxRecordBytes,
                    captureSink,
                    statsStripeSize,
                    statsColumnScope,
                    statsMaxExtremumBytes,
                    new StreamingParallelParsingCoordinator.WarningSinks(partialResultsWarningSink, warningSink),
                    streamingSegmentatorAdmission,
                    streamingBreaker(producerFactory),
                    readCounters,
                    formatCounters,
                    this::noFurtherCandidates,
                    nodeByteBudget()
                );
            }
            case STREAM_ONLY_COMPRESSED -> {
                // No open-segment cap here, unlike SEGMENTABLE_UNCOMPRESSED: a compressed file is read as a
                // single serial decompressing stream in chunks clamped to the known object size (compressed
                // size for gzip/zstd wrappers), else minimumSegmentSize(), so it has natural
                // back-pressure and never fans out into many concurrent per-segment streams/buffers.
                CompressionDelegatingFormatReader cdr = (CompressionDelegatingFormatReader) reader;
                SegmentableFormatReader seg = resolveSegmentableReader(reader);
                DecompressionCodec codec = cdr.codec();
                // Shared by both the codec's native-footprint accounting and the coordinator's chunk
                // buffers, so the whole streaming pipeline reports against a single breaker.
                var streamingBreaker = streamingBreaker(producerFactory);
                // Route through the production decorator so every failure path releases both the codec's
                // native handle (e.g. the PanamaZstdInputStream Arena) and the raw connection without
                // draining it. DecompressingStorageObject.newStream() wraps raw in UncloseableInputStream
                // before handing it to the codec, so the decompressor's close() never cascades into a
                // draining raw.close(). On a segmentator-side open failure abortStream() closes the
                // decompressor first (releasing the Arena) then aborts raw through the provider's abort
                // path (S3 ResponseInputStream.abort()), matching the abort-chain contract tested in
                // StorageObjectAbortChainTests. newStream() itself runs inside the admitted segmentator
                // so this thread returns without holding a storage permit.
                DecompressingStorageObject decompressing = new DecompressingStorageObject(
                    obj,
                    codec,
                    streamingBreaker,
                    cdr.maxDecompressionRatio()
                );
                return StreamingParallelParsingCoordinator.parallelRead(
                    seg,
                    decompressing::newStream,
                    decompressing,
                    cols,
                    batchSize,
                    parsingParallelism,
                    executor,
                    policy,
                    perFileReadSchema,
                    baseFileOffset,
                    maxRecordBytes,
                    captureSink,
                    statsStripeSize,
                    statsColumnScope,
                    statsMaxExtremumBytes,
                    new StreamingParallelParsingCoordinator.WarningSinks(partialResultsWarningSink, warningSink),
                    streamingSegmentatorAdmission,
                    streamingBreaker,
                    readCounters,
                    formatCounters,
                    this::noFurtherCandidates,
                    nodeByteBudget()
                );
            }
            case SPLITTABLE_OR_INDEXED_COMPRESSED -> {
                // Splittable / indexed codecs (e.g. bzip2) need codec-aware segmenting because
                // ParallelParsingCoordinator works in raw-file byte space and would feed the inner
                // line-oriented reader compressed bytes (yielding "Unrecognized token 'BZh91A...'"
                // for bzip2). Until we wire splittable parallel decompression here, fall back to
                // the single-threaded path through the CompressionDelegatingFormatReader, which
                // wraps the StorageObject in a DecompressingStorageObject before reading.
                CompressionDelegatingFormatReader cdr = (CompressionDelegatingFormatReader) reader;
                // Mirror the uncompressed guard: a quoted (non-strided) file cannot be read from an arbitrary
                // mid-file offset, so a block-aligned or otherwise mid-file split of one has no correct read.
                // Discovery gates such files to a single whole-file split, so this can only happen with a stale
                // split from an older coordinator that predates whole-file gating (FileSplit is a
                // NamedWriteable). Fail loud instead of
                // dropping to the single-threaded fallback below, which would read mid-file and silently
                // miscount. A null splitter (mocks) keeps the strided default and takes the normal fallback.
                SegmentableFormatReader compressedSeg = resolveSegmentableReader(reader);
                RecordSplitter compressedSplitter = compressedSeg == null ? null : compressedSeg.recordSplitter();
                boolean midFileSplit = recordAlignedMacroSplit || baseFileOffset != 0L;
                if (compressedSplitter != null && compressedSplitter.supportsStridedProbing() == false && midFileSplit) {
                    throw new IllegalStateException(
                        "quoted compressed reads must be whole-file splits; got codec="
                            + cdr.codec().name()
                            + " offset="
                            + baseFileOffset
                            + " recordAlignedMacroSplit="
                            + recordAlignedMacroSplit
                    );
                }
                logger.debug(
                    "falling back to single-threaded read for splittable/indexed codec [{}]: "
                        + "codec-aware parallel decompression not yet wired",
                    cdr.codec().name()
                );
                return null;
            }
            default -> throw new IllegalStateException("Unhandled dispatch mode: " + mode);
        }
    }

    @Override
    public String describe() {
        String asyncMode;
        if (formatReader instanceof RangeAwareFormatReader) {
            asyncMode = "range-split";
        } else if (parsingParallelism > 1) {
            asyncMode = switch (resolveDispatchMode(formatReader)) {
                case SEGMENTABLE_UNCOMPRESSED -> "parallel-parse(" + parsingParallelism + ")";
                case SEGMENTABLE_UNCOMPRESSED_SEQUENTIAL -> "quoted-sequential-parse(" + parsingParallelism + ")";
                case STREAM_ONLY_COMPRESSED -> "streaming-parallel-parse(" + parsingParallelism + ")";
                // Splittable / indexed compressed paths fall back to single-threaded reads
                // until codec-aware parallel decompression is wired in openWithParallelism.
                case SPLITTABLE_OR_INDEXED_COMPRESSED -> "sync-wrapper";
                case NOT_PARALLELIZABLE -> formatReader.supportsNativeAsync() ? "native-async" : "sync-wrapper";
            };
        } else if (formatReader.supportsNativeAsync()) {
            asyncMode = "native-async";
        } else {
            asyncMode = "sync-wrapper";
        }
        String skipped = sliceQueue != null && sliceQueue.skippedByThreshold() > 0
            ? ", splits_skipped_by_threshold=" + sliceQueue.skippedByThreshold()
            : "";
        return "ExternalDataSourceOperator["
            + "storage="
            + storageProvider.getClass().getSimpleName()
            + ", format="
            + formatReader.formatName()
            + ", mode="
            + asyncMode
            + ", path="
            + path.objectName()
            + ", batchSize="
            + batchSize
            + ", maxBufferBytes="
            + ((long) maxBufferSize * Operator.TARGET_PAGE_SIZE)
            + skipped
            + "]";
    }

    public StorageProvider storageProvider() {
        return storageProvider;
    }

    public FormatReader formatReader() {
        return formatReader;
    }

    public StoragePath path() {
        return path;
    }

    public List<Attribute> attributes() {
        return attributes;
    }

    public int batchSize() {
        return batchSize;
    }

    public int maxBufferSize() {
        return maxBufferSize;
    }

    public int rowLimit() {
        return rowLimit;
    }

    @Nullable
    Limiter sourceLimiter() {
        return sourceLimiter;
    }

    @Nullable
    Limiter observedLimiter() {
        return observedLimiter;
    }

    public Executor executor() {
        return executor;
    }

    /** Test accessor for the consumer/drain executor; equals {@link #executor()} when no distinct pool was wired. */
    Executor producerExecutor() {
        return producerExecutor;
    }

    public FileList fileList() {
        return fileList;
    }

    public Set<String> partitionColumnNames() {
        return partitionColumnNames;
    }

    public Map<String, Object> partitionValues() {
        return partitionValues;
    }

    public ExternalSliceQueue sliceQueue() {
        return sliceQueue;
    }

    public ErrorPolicy errorPolicy() {
        return errorPolicy;
    }

    public int parsingParallelism() {
        return parsingParallelism;
    }

}
