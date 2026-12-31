/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.automaton.ByteRunAutomaton;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.Maps;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.RunOnce;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.util.concurrent.ThrottledIterator;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.operator.ThreadCpuTimer;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.predicate.operator.comparison.BinaryComparison;
import org.elasticsearch.xpack.esql.core.expression.predicate.regex.AbstractStringPattern;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.ByteMatchers;
import org.elasticsearch.xpack.esql.core.util.Check;
import org.elasticsearch.xpack.esql.datasources.cache.ExternalSourceCacheService;
import org.elasticsearch.xpack.esql.datasources.cache.ListingCacheKey;
import org.elasticsearch.xpack.esql.datasources.cache.StorageProviderCache;
import org.elasticsearch.xpack.esql.datasources.glob.DiscoveredFilesLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.ExclusionConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FileOrderConfig;
import org.elasticsearch.xpack.esql.datasources.glob.FolderRangePredicate;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.glob.ListedObjectsLimitException;
import org.elasticsearch.xpack.esql.datasources.glob.ListingExtents;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownPredicates;
import org.elasticsearch.xpack.esql.datasources.spi.Configured;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.DecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalException;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.FrameIndex;
import org.elasticsearch.xpack.esql.datasources.spi.IndexedDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.InvalidListingContinuationException;
import org.elasticsearch.xpack.esql.datasources.spi.ListingResume;
import org.elasticsearch.xpack.esql.datasources.spi.PartitionSortKey;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.RangeAwareFormatReader.SplitRange;
import org.elasticsearch.xpack.esql.datasources.spi.RecordSplitter;
import org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceStatistics;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.SplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.SplitStats;
import org.elasticsearch.xpack.esql.datasources.spi.SplittableDecompressionCodec;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.utils.BoundedParallelGather;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvCompare;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvContains;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvGreater;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvInRange;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvIntersects;
import org.elasticsearch.xpack.esql.expression.function.scalar.multivalue.MvLess;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.AutomataMatch;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.RLike;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.regex.WildcardLike;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.SplitFilterClassifier;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.NoSuchFileException;
import java.time.Instant;
import java.util.AbstractList;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.AtomicReferenceArray;
import java.util.function.BiConsumer;
import java.util.function.BiFunction;
import java.util.function.BiPredicate;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.function.Supplier;

/**
 * Default {@link SplitProvider} for file-based sources.
 * Converts each file in the {@link FileList} into a {@link FileSplit},
 * applying L1 partition pruning when filter hints and partition metadata are available.
 *
 * <p>When filter hints contain resolved {@link Expression} objects, evaluates them against
 * each file's partition values to prune files that cannot match the filter.
 *
 * <p><b>Splitting modes.</b>
 * This provider supports two distinct splitting strategies. The downstream reader's behaviour
 * (partial-line skip vs. no skip) differs between them, gated by
 * {@link org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext#recordAligned()}.
 *
 * <ul>
 *   <li><b>Record-aligned macro splits</b> — for uncompressed line-oriented formats
 *       (NDJSON/JSONL/JSON, CSV/TSV). {@link RecordSplitter#findNextRecordBoundary}
 *       probes near {@code target_split_size} strides so each {@link FileSplit} starts on a
 *       record boundary. Splits are tagged with {@link #RECORD_ALIGNED_MACRO_SPLIT_KEY} and
 *       readers receive {@code recordAligned=true}, so they must <em>not</em> drop any leading
 *       bytes.
 *       See {@link #newlineMacroSplitCandidate} and {@link #buildNewlineMacroSplits}.</li>
 *   <li><b>Block-aligned splits</b> — for splittable compressed formats (e.g. bzip2) via
 *       {@link SplittableDecompressionCodec#findBlockBoundaries}. Splits land on compression
 *       block boundaries, not record boundaries. Readers receive {@code recordAligned=false}
 *       and must skip a leading partial record on every non-first split.
 *       See {@link #tryBlockAlignedSplits}.</li>
 * </ul>
 *
 * <p>Production Phase-2 ({@link #discoverSplitsAsync}) fans out footer/probe reads with
 * {@link ThrottledIterator} on {@code esql_external_io} and never joins: {@code SEARCH} and
 * {@code GENERIC} must not issue those GETs, and {@code esql_external_io} must not sit in a gather
 * latch. Parsed-footer cache hits ({@link RangeAwareFormatReader#cachedSplitRanges}) skip the
 * throttle entirely — the permit exists to bound in-flight GETs, not hash lookups.
 * {@link #discoverSplits} remains for tests and other non-pool callers that are allowed to join.
 */
public class FileSplitProvider implements SplitProvider {

    private static final Logger LOGGER = LogManager.getLogger(FileSplitProvider.class);

    /**
     * A node before this version cannot bind a headered CSV/TSV split past the file's first byte by the file's header,
     * so below it such files stay one whole-file split.
     */
    static final TransportVersion ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT = TransportVersion.fromName(
        "esql_external_text_header_every_split"
    );

    /**
     * In-flight {@link FileTask} shells for this provider. One discovery runs at a time.
     * Released when the planning slot completes. Test-only; not a liveness GC signal.
     */
    private final AtomicInteger liveFileTasks = new AtomicInteger();
    private final AtomicInteger peakLiveFileTasks = new AtomicInteger();

    /** Test hook. Resets the in-flight {@link FileTask} window counters. */
    void resetLiveFileTasks() {
        liveFileTasks.set(0);
        peakLiveFileTasks.set(0);
    }

    /** Test hook. Highest simultaneous {@link FileTask} count since {@link #resetLiveFileTasks()}. */
    int peakLiveFileTasks() {
        return peakLiveFileTasks.get();
    }

    /** Test hook. {@link FileTask} shells whose planning slot has not completed. */
    int liveFileTasks() {
        return liveFileTasks.get();
    }

    /**
     * Test hook. Concurrency argument of the last miss-planning {@link #gatherAsync} call.
     * Zero until that call. One discovery runs at a time.
     */
    private volatile int planningGatherConcurrency;

    int planningGatherConcurrency() {
        return planningGatherConcurrency;
    }

    private void trackFileTaskCreated() {
        int now = liveFileTasks.incrementAndGet();
        peakLiveFileTasks.accumulateAndGet(now, Math::max);
    }

    private void releaseFileTask() {
        liveFileTasks.decrementAndGet();
    }

    // 64 MB — 2x the maximum compression block target (DEFAULT_MACRO_SPLIT_TARGET) to keep
    // memory pressure low while still enabling meaningful cross-node parallelism.
    // DuckDB uses ~32 MB buffers; increase to 128+ MB for high-throughput clusters.
    static final long DEFAULT_TARGET_SPLIT_SIZE = 64 * 1024 * 1024;
    static final long DEFAULT_MACRO_SPLIT_TARGET = 32 * 1024 * 1024; // 32MB compressed
    static final String FIRST_SPLIT_KEY = "_first_split";
    static final String LAST_SPLIT_KEY = "_last_split";

    /**
     * Config for a split that covers an entire file, so it is both the first and the last split of that file.
     * <p>
     * Readers run a split-boundary protocol off these flags: a non-first split drops its leading partial
     * record and a non-last split drops its trailing one, because the neighbouring split owns those bytes.
     * A whole-file split has no neighbours, so leaving the flags unstamped makes a reader discard a final
     * record that is not newline-terminated — no other split will read it. Multi-split paths stamp the same
     * keys on their edge splits, so after this every line-oriented split states its own position rather than
     * leaving a whole-file read to be inferred from an absent key. Range splits are the exception: they share
     * one config across all ranges and carry no position keys, because byte ranges are not a record-boundary
     * protocol and their readers never consult these flags.
     */
    private static Map<String, Object> wholeFileSplitConfig(Map<String, Object> config) {
        Map<String, Object> splitConfig = new HashMap<>(config);
        splitConfig.put(FIRST_SPLIT_KEY, "true");
        splitConfig.put(LAST_SPLIT_KEY, "true");
        return splitConfig;
    }

    /**
     * The single split covering a whole file, stamped as both first and last per {@link #wholeFileSplitConfig}.
     * Every path in this class that gives up on splitting a file ends here, so they all stamp the same way.
     */
    private static FileSplit wholeFileSplit(
        StoragePath filePath,
        long fileLength,
        @Nullable String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<DatasetField> readSchema
    ) {
        return FileSplit.withReadSchema(
            "file",
            filePath,
            0,
            fileLength,
            format,
            wholeFileSplitConfig(config),
            partitionValues,
            columnMapping,
            readSchema
        );
    }

    /**
     * How many survivors get a footer/probe plan before leaving the rest as whole-file splits with
     * no object-store I/O; a cached footer can still prune those (see {@link #pastWavePlanResult}).
     * Applies to filtered LIMITs and to paged non-reducing LIMITs without a usable {@link RowBudget}
     * (e.g. {@code MV_EXPAND | LIMIT} or {@code on_error: skip}), where no row budget can stop the
     * scan early. Wave size is {@code taskConcurrency}: that is how many
     * drivers the planner will start, so extra footers would not add parallelism. Text has no
     * footer to skip, so a wave would only collapse range splits and cut drivers; text keeps the
     * full survivor count. Splittable compressed text (bzip2) still waves: planning scans each
     * object end to end for block boundaries. A null reader (unresolved format) also skips the
     * wave, which is the conservative direction: everything gets planned, as before #165532.
     */
    static int filteredLimitPlanWave(SplitDiscoveryContext context, int survivorCount, FormatReader reader) {
        if (survivorCount <= 0) {
            return survivorCount;
        }
        boolean wave = reader instanceof RangeAwareFormatReader
            || reader instanceof CompressionDelegatingFormatReader wrapping && wrapping.codec() instanceof SplittableDecompressionCodec;
        if (wave == false) {
            return survivorCount;
        }
        boolean unboundedPagedLimit = context.pagedListing()
            && context.reducingScan() == false
            && RowBudget.isUsable(context, reader) == false;
        if (context.filteredLimit() == false && unboundedPagedLimit == false) {
            return survivorCount;
        }
        return Math.min(survivorCount, Math.max(1, context.taskConcurrency()));
    }

    // Bound speculative work in both dimensions: a wide listing and a file with many row groups.
    static final int MAX_TAIL_CACHE_FILES = 64;
    static final int MAX_TAIL_CACHE_RANGES = 16;

    /**
     * Past the wave, only already-derived ranges within the tail budget can prune a file or narrow it to one
     * range. Anything else stays one whole-file split; the reader can still prune with the pushed filter.
     */
    private PlanResult pastWavePlanResult(
        SurvivorBatch batch,
        int slot,
        int waveLimit,
        @Nullable StorageProvider hoistedProvider,
        @Nullable FormatReader reader
    ) {
        throwIfCancelled(batch.context());
        ResolvedFile file = resolveSurvivor(batch, slot);
        if (slot - waveLimit < MAX_TAIL_CACHE_FILES && reader instanceof RangeAwareFormatReader && batch.statsFilter().isEmpty() == false) {
            List<SplitRange> cached = cachedSplitRanges(batch, slot, hoistedProvider, MAX_TAIL_CACHE_RANGES);
            if (cached != null && cached.isEmpty() == false) {
                return classifyCachedTail(file, cached, batch.statsFilter());
            }
            if (cached != null && zeroRows(file.statistics())) {
                var kept = dropStatsMisses(planResultFromCachedRanges(file, cached).splits(), batch.statsFilter());
                if (kept.isEmpty()) {
                    return new PlanResult.Splits(kept);
                }
            }
        }
        return wholeFilePlanResult(file);
    }

    private PlanResult classifyCachedTail(ResolvedFile file, List<SplitRange> ranges, List<Expression> statsFilter) {
        FormatReader reader = resolveConfiguredReader(file.filePath(), file.config());
        boolean implicitNulls = reader != null && implicitNullsFor(reader);
        var coercionSupport = DeclaredTypeCoercions.coercionSupport(reader);
        Expression rewritten = rewriteStatsFilter(statsFilter);
        SplitRange kept = null;
        for (SplitRange range : ranges) {
            Map<String, Object> normalized = normalizeRangeStats(
                range,
                file.readSchema(),
                file.reconciledTypes(),
                file.declaredReadSpec(),
                file.inferredFileTypes(),
                file.foldedSourceMetadata(),
                implicitNulls,
                file.unknownNativeTypes(),
                coercionSupport
            );
            SplitStats stats = cachedCompactRangeStats(range, normalized);
            if (stats == null) {
                stats = org.elasticsearch.xpack.esql.datasources.SplitStats.of(normalized);
            }
            if (isStatsMiss(rewritten, stats) == false) {
                if (kept != null || ranges.size() == 1) {
                    return wholeFilePlanResult(file);
                }
                kept = range;
            }
        }
        return kept == null ? new PlanResult.Splits(List.of()) : planResultFromCachedRanges(file, List.of(kept));
    }

    private PlanResult.Splits wholeFilePlanResult(ResolvedFile file) {
        return new PlanResult.Splits(
            List.of(
                wholeFileSplit(
                    file.filePath(),
                    file.fileLength(),
                    file.format(),
                    file.config(),
                    file.partitionValues(),
                    file.columnMapping(),
                    file.readSchema()
                )
            )
        );
    }

    static final String RANGE_SPLIT_KEY = "_range_split";
    static final String FILE_LENGTH_KEY = "_file_length";
    /**
     * The object version the listing reported for the split's file, carried in the split's config as the file length
     * is. A reader on a data node addresses the same footer-cache entry as the coordinator through it. An absent key
     * means unversioned, which is correct on its own: the footer is then read from storage and not cached.
     */
    static final String FILE_VERSION_KEY = "_file_version";
    public static final String CONFIG_TARGET_SPLIT_SIZE = "target_split_size";

    /**
     * Bytes one record-boundary probe may read, defaulting to the width in
     * {@code RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW}. It is a property of the data rather than of the
     * node: how wide a window a probe needs follows from how long the dataset's records are, so a dataset whose
     * records outgrow the default raises it here and every query over that dataset resolves the offsets the
     * default lost.
     * <p>
     * It bounds the probes of a strided scan (NDJSON, plain CSV/TSV, and quoted or escaped CSV/TSV not declared
     * {@code multiline_fields: true}). Quoted or escaped CSV/TSV declared {@code multiline_fields: true} is not probed at
     * a fixed offset at all but walked, and what bounds that walk is the splitter's own convergence window
     * together with {@code external_max_record_size}; neither of those is this key.
     * <p>
     * It is independent of {@link #CONFIG_MAX_SPLIT_PROBES}, and the two multiply into the bytes a strided query
     * may read while probing, which {@link #MAX_PROBE_BUDGET_BYTES} caps. Below roughly 136kb a probe transfers
     * its whole window rather than abandoning it, because draining what is left of a window that small costs less
     * than the handshake a fresh connection pays, so lowering this key past that point raises the bytes a probe
     * moves instead of lowering them.
     */
    public static final String CONFIG_SPLIT_PROBE_WINDOW = "split_probe_window";

    /**
     * Record-boundary probes a query may issue, and so the macro-splits its files may be cut into, defaulting
     * to the count in {@code DEFAULT_MAX_SPLIT_PROBES}. A scan large enough to want more stop points than it allows has its
     * stride widened to fit them, so raising it is what gets the requested stride on a very large scan.
     */
    public static final String CONFIG_MAX_SPLIT_PROBES = "max_split_probes";

    /**
     * Configuration keys this splitter consumes from a query-time configuration map. Aggregated by
     * {@link FileSourceFactory#COORDINATOR_KEYS}. New keys read by this class via {@code config.get(...)}
     * must be added here so the {@link org.elasticsearch.xpack.esql.datasources.spi.ConfigKeyValidator}
     * recognises them — pinned by {@code FileSourceFactoryValidationTests}.
     */
    public static final Set<String> CONFIG_KEYS = Set.of(CONFIG_TARGET_SPLIT_SIZE, CONFIG_SPLIT_PROBE_WINDOW, CONFIG_MAX_SPLIT_PROBES);

    /**
     * Macro-split starts on a newline-aligned record boundary (see {@link #buildNewlineMacroSplits}).
     * Downstream readers set {@link org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext#recordAligned()}
     * and pass this flag into {@link ParallelParsingCoordinator#parallelRead}
     * so single-threaded fallback paths do not skip or trim aligned ranges.
     */
    static final String RECORD_ALIGNED_MACRO_SPLIT_KEY = "_record_aligned_macro_split";
    /**
     * Marks splits whose {@code offset()} is a COMPRESSED byte position (bzip2 block-aligned /
     * zstd-indexed frame groups). Text readers anchor {@code _rowPosition} as
     * {@code splitStartByte + decompressed-bytes-consumed}; a compressed anchor plus a
     * decompressed delta is a value on no axis — not split-invariant and collision-prone across
     * splits — so the dispatcher must not surface {@code _file.record_ref} from these splits (it
     * null-splices the {@code _rowPosition} slot instead).
     */
    static final String COMPRESSED_OFFSET_SPLIT_KEY = "_compressed_offset_split";

    /**
     * Ceiling on concurrent pinning I/O during leftover split discovery (ORC, probes, {@code file://},
     * {@code gs}). Native-async Parquet planning uses {@link ExternalSourceSettings#externalIoThreads}
     * instead. Applied separately to that leftover planning and to the record-boundary probes that
     * follow it. The two passes run one after the other, so this bounds in-flight pinning reads at any
     * instant rather than being multiplied between them.
     */
    static final int MAX_PARALLEL_SPLIT_DISCOVERY = 16;

    /**
     * Default ceiling on the record-boundary probes one query may issue, and so on the macro-splits that come
     * out of them; a dataset that needs a different one sets {@link #CONFIG_MAX_SPLIT_PROBES}. Probing is the
     * only part of split discovery that costs a read per split it produces, and a file's offsets are all
     * materialized before any of them is read, so an unbounded count costs both planning latency and
     * planning-time heap.
     * <p>
     * The budget covers the query rather than a single file because the probes of every file are pooled into
     * one batch: a per-file ceiling would be multiplied by the number of files. A file too small to be cut at
     * the stride is outside the budget entirely, since it costs no probe and yields the one whole-file split
     * that {@code esql.external.max_discovered_files} already bounds.
     * <p>
     * It bounds the reads a query issues, not the bytes they move: a probe's cost in bytes is set by the window
     * it opens, which {@link #CONFIG_SPLIT_PROBE_WINDOW} bounds instead. The two multiply, so a strided query
     * reads up to this count times that window while probing, which {@link #MAX_PROBE_BUDGET_BYTES} caps.
     */
    static final int DEFAULT_MAX_SPLIT_PROBES = 1_000;

    /**
     * Ceiling accepted for {@link #CONFIG_MAX_SPLIT_PROBES}. The count is what materializes a query's offsets,
     * each carrying a probe task, a result slot and a listener before any read is issued, so an unbounded count
     * spends coordinator heap during planning with no circuit breaker behind it. Ten thousand of them is a few
     * megabytes, which is the point: the bound is where the transient cost stops being ignorable, well above the
     * counts a very large scan asks for.
     * <p>
     * It is also what keeps a query's total offset count inside an {@code int}: the stride is widened to fit the
     * budget, so no query accumulates more offsets than this however many files it has.
     */
    static final int MAX_SPLIT_PROBES_CEILING = 10_000;

    /**
     * Ceiling on the bytes one query may read while probing, which is {@link #CONFIG_MAX_SPLIT_PROBES} times
     * {@link #CONFIG_SPLIT_PROBE_WINDOW}. The keys are independent, so neither alone says what a query costs;
     * this bounds the product they form. A dataset wanting a window wider than this divided by its probe count
     * has to lower the count to get it, which is the trade a shared budget exists to make explicit.
     * <p>
     * Sized to leave both keys usable well past their defaults, since a value that forced one down every time the
     * other went up would contradict the advice to size the window from the dataset's longest record and the
     * count from the splits the scan needs. What it is there to stop is the two extremes multiplied: at the
     * {@link #MAX_SPLIT_PROBES_CEILING} count and a window the size of a whole record, the reads would otherwise
     * run to hundreds of gigabytes.
     */
    static final long MAX_PROBE_BUDGET_BYTES = ByteSizeValue.ofGb(4).getBytes();

    /**
     * True while this thread is already inside {@link #runRecordingDiscoveryCpu}. Nested
     * {@code fanOut.execute} on {@code DIRECT} (cache-hit hop, {@code parseTailOnExecutor})
     * must not add the same interval twice.
     */
    private static final ThreadLocal<Boolean> DISCOVERY_CPU_TIMING = ThreadLocal.withInitial(() -> Boolean.FALSE);

    static final int SYNTHETIC_PAGE_SIZE = 1_000;

    /**
     * Returns true when {@code fanOut} is a {@link SlotListingCoordinator} created with
     * speculative look-ahead enabled. Multi-node broker dispatch declines such continuations so
     * speculative slot reservations stay bounded to coordinator-local execution.
     */
    public static boolean hasSpeculativeLookAhead(@Nullable Releasable fanOut) {
        return fanOut instanceof SlotListingCoordinator coord && coord.allowSpeculative();
    }

    private final long targetSplitSizeBytes;
    private final DecompressionCodecRegistry codecRegistry;
    private final StorageProviderRegistry storageRegistry;
    private final FormatReaderRegistry formatRegistry;
    private final Settings settings;
    @Nullable
    private final Executor executor;
    /**
     * How this provider lists a dataset when the schema's listing was a prefix of it: the node's live caps, and the
     * shared listing cache in front of them. A constructor that supplies none gets one over its own {@code settings}
     * with no cache, which is what a unit test wants and what every caller had before the cache reached here.
     */
    private final DatasetListingService listingService;
    /**
     * Keeps a warning about a dataset's layout to once per window per node rather than once per query. Shared through
     * {@link FileSourceFactory} in production; a constructor that supplies none gets its own.
     */
    private final NodeWarningThrottle warnings;
    private final AtomicLong splitDiscoveryCpuNanos = new AtomicLong();
    private final AtomicInteger splitDiscoveryProbes = new AtomicInteger();
    /**
     * Strided files whose probe grid was cut short because of {@code rowLimit}. Shortfall accounting must not
     * treat unprobed offsets as missing or warn that the file was read whole.
     */
    private final Set<DeferredNewlineSplits> demandTruncatedFiles = Collections.newSetFromMap(new IdentityHashMap<>());
    /**
     * What this discovery has to tell the query's author. Held per discovery, like
     * {@link #splitDiscoveryCpuNanos}: one discovery runs on a provider at a time, and the result is built after
     * the listing that produces these.
     */
    private final AtomicReference<List<String>> discoveryWarnings = new AtomicReference<>(List.of());
    @Nullable
    private final BlockFactory blockFactory;

    public FileSplitProvider() {
        this(DEFAULT_TARGET_SPLIT_SIZE, null, null, null, Settings.EMPTY, null);
    }

    public FileSplitProvider(long targetSplitSizeBytes) {
        this(targetSplitSizeBytes, null, null, null, Settings.EMPTY, null);
    }

    public FileSplitProvider(
        long targetSplitSizeBytes,
        DecompressionCodecRegistry codecRegistry,
        StorageProviderRegistry storageRegistry,
        Settings settings
    ) {
        this(targetSplitSizeBytes, codecRegistry, storageRegistry, null, settings, null);
    }

    public FileSplitProvider(
        long targetSplitSizeBytes,
        DecompressionCodecRegistry codecRegistry,
        StorageProviderRegistry storageRegistry,
        FormatReaderRegistry formatRegistry,
        Settings settings
    ) {
        this(targetSplitSizeBytes, codecRegistry, storageRegistry, formatRegistry, settings, null);
    }

    /** Pre-dispatch request, byte, and throttling gate for background dataset warming. */
    public interface WarmingGate {
        /** Token bound to a single admitted pre-dispatch reservation; must be reconciled at most once. */
        @FunctionalInterface
        interface IoReservation {
            void reconcile(long actualBytes, long actualRequests);
        }

        int maxFooterConcurrency(int defaultConcurrency);

        /**
         * Atomically reserves {@code requestedRequests} and {@code requestedBytes} before dispatching a storage
         * read/attempt. Returns {@code null} (and stops the budget) if remaining requests &lt;
         * {@code requestedRequests} or remaining bytes &lt; {@code requestedBytes}.
         */
        @Nullable
        IoReservation tryReserveIo(int requestedRequests, long requestedBytes);

        @Nullable
        default IoReservation tryReserveIo(long requestedBytes) {
            return tryReserveIo(1, requestedBytes);
        }

        /**
         * Records I/O observed on an unreserved path without releasing any concurrent attempt's in-flight
         * reservation.
         */
        void recordUnreservedIo(long actualBytes, long actualRequests);

        /** Stops the warming budget immediately when a 429/503 throttling error is observed. */
        void onThrottled();
    }

    public FileSplitProvider(
        long targetSplitSizeBytes,
        DecompressionCodecRegistry codecRegistry,
        StorageProviderRegistry storageRegistry,
        FormatReaderRegistry formatRegistry,
        Settings settings,
        @Nullable Executor executor
    ) {
        this(targetSplitSizeBytes, codecRegistry, storageRegistry, formatRegistry, settings, executor, null, null, null);
    }

    public FileSplitProvider(
        long targetSplitSizeBytes,
        DecompressionCodecRegistry codecRegistry,
        StorageProviderRegistry storageRegistry,
        FormatReaderRegistry formatRegistry,
        Settings settings,
        @Nullable Executor executor,
        @Nullable DatasetListingService listingService,
        @Nullable NodeWarningThrottle warnings,
        @Nullable BlockFactory blockFactory
    ) {
        this.targetSplitSizeBytes = targetSplitSizeBytes;
        this.codecRegistry = codecRegistry;
        this.storageRegistry = storageRegistry;
        this.formatRegistry = formatRegistry;
        this.settings = settings != null ? settings : Settings.EMPTY;
        this.executor = executor;
        this.listingService = listingService != null ? listingService : new DatasetListingService(this.settings, null, null, null, null);
        this.warnings = warnings != null ? warnings : new NodeWarningThrottle();
        this.blockFactory = blockFactory;
    }

    /**
     * A result that names the file set it was planned over.
     * <p>
     * When this provider discovered its own files, the plan is still holding the listing resolution had - a prefix
     * of the dataset. Anything downstream that reads the plan's file list rather than the splits would then read
     * part of the dataset: the zero-split fall-through does exactly that, and the scanned counts are folded over
     * it. Carrying the set back is what keeps those honest.
     */
    private static SplitDiscoveryResult resultOver(
        SplitDiscoveryContext context,
        List<ExternalSplit> splits,
        boolean exhaustivelyPruned,
        long cpuNanos,
        List<String> warnings,
        int splitDiscoveryProbes
    ) {
        return new SplitDiscoveryResult(
            splits,
            filesContributingASplit(splits),
            exhaustivelyPruned,
            cpuNanos,
            context.fileList(),
            context.schemaMap(),
            warnings,
            splitDiscoveryProbes
        );
    }

    /**
     * Distinct files that produced at least one split, which is what {@link SplitDiscoveryResult#filesScanned()}
     * promises and what the query profile shows an operator.
     * <p>
     * Counted from the splits rather than from the survivors, because the row budget stops planning once the
     * demand is covered and every file past that point survives pruning without being opened. Reporting those
     * would say the scan touched the whole dataset on exactly the queries this change exists to stop touching it -
     * the number an operator would look at to see whether the limit worked, saying it did not.
     */
    private static int filesContributingASplit(List<ExternalSplit> splits) {
        if (splits.isEmpty()) {
            return 0;
        }
        Set<StoragePath> files = Sets.newHashSetWithExpectedSize(splits.size());
        for (ExternalSplit split : splits) {
            if (split instanceof FileSplit fileSplit) {
                files.add(fileSplit.path());
            }
        }
        return files.size();
    }

    /**
     * After phase-2 planning, empty splits on a complete listing mean every survivor was a stats MISS
     * (phase-1 certified skips already returned earlier). Truncated listings retry the whole dataset
     * instead of claiming a prune — a later file might still match.
     */
    private static boolean exhaustivelyPrunedAfterPlanning(FileList fileList, List<ExternalSplit> splits) {
        return splits.isEmpty() && fileList.fileCount() > 0 && fileList.isTruncated() == false;
    }

    /**
     * The files this query must read. Resolution lists a dataset for the schema, which under some modes is a prefix
     * of it and under others the whole of it; when what it established does not cover the query's needs, this
     * discovers the rest for itself, with the query's own filters applied.
     * <p>
     * One place answers this so no caller has to ask whether the listing it was handed happens to be complete. A
     * complete one — {@code union_by_name}, {@code strict}, whose schemas span every file — is the query's file set
     * already and is returned unchanged. An inference-anchor listing is a schema stash, not a scan set, so this
     * swaps in empty rather than listing again. A prefix — {@code first_file_wins}, whose schema needed one file —
     * is not complete, so this lists the dataset with the query's own filters. Continuing from the prefix rather
     * than listing again is the obvious refinement and is not done yet: the page the schema read is listed twice,
     * one request against the full listing's many. Paged listing does not consult the shared listing cache, so a
     * later paged {@code LIMIT} still pays one LIST for page 1.
     */
    private SplitDiscoveryContext overTheQuerysFileSet(SplitDiscoveryContext handed, ListingExtents extents, boolean forceRelist)
        throws Exception {
        SplitDiscoveryContext known = queryFileSetIfAlreadyKnown(handed, forceRelist);
        return known != null ? known : reboundOverListed(handed, listForQuery(handed, extents));
    }

    /**
     * Async counterpart of {@link #overTheQuerysFileSet}. Same complete-listing / inference-anchor /
     * {@code forceRelist} rules. Listing is listener-style: the caller never joins the fan-out pool.
     */
    private void overTheQuerysFileSetAsync(
        SplitDiscoveryContext handed,
        ListingExtents extents,
        boolean forceRelist,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryContext> listener
    ) {
        SplitDiscoveryContext known = queryFileSetIfAlreadyKnown(handed, forceRelist);
        if (known != null) {
            listener.onResponse(known);
            return;
        }
        listForQueryAsync(
            handed,
            extents,
            requestedExecutor,
            listener.delegateFailureAndWrap((l, listed) -> l.onResponse(reboundOverListed(handed, listed)))
        );
    }

    /**
     * The query's file set when listing is not required: a paged/resume page, an inference-anchor stash,
     * or a schema listing that already spans every file. {@code null} means the scan must list.
     */
    @Nullable
    private static SplitDiscoveryContext queryFileSetIfAlreadyKnown(SplitDiscoveryContext handed, boolean forceRelist) {
        if (handed.pagedListing() || handed.resume() != null) {
            // The page is already the file set. Do not re-list, and do not take the complete-listing shortcut.
            return handed;
        }
        if (forceRelist == false) {
            if (handed.fileList().isInferenceAnchor()) {
                // The leftover file is a schema stash. A re-list with the same hints is another anchor (cache hit);
                // skip it and scan nothing. Certified skip of that one file would also yield zero rows.
                return handed.withScanFileSet(FileList.EMPTY);
            }
            if (DatasetDiscovery.shared(handed.fileList()).schemaListingIsComplete()) {
                // The listing is the query's file set, so there is nothing to swap and nothing derived from it to move.
                return handed;
            }
        }
        return null;
    }

    /**
     * Charges, format-checks, and warns over a listing that is now this query's file set — the work both
     * {@link #overTheQuerysFileSet} and {@link #overTheQuerysFileSetAsync} share after the files are known.
     */
    private SplitDiscoveryContext reboundOverListed(SplitDiscoveryContext handed, FileList listed) {
        rejectConflictingFormatsPastTheSchemasListing(handed, listed);
        // Everything phase 2 sizes per file is sized from this count, and the coordinator could not charge for it:
        // it ran before this listing existed and stood down because the list it had was a prefix. So this is the one
        // charge for those structures, and it is taken here because the first of them is allocated on the next line -
        // withScanFileSet builds the columnar partition values and the per-file schema map over every discovered
        // path, before any survivor or split shell exists.
        scanMemory(handed).reserve(
            Phase2Reservation.bytesForDiscovered(handed.querySchema(), handed.metadataColumnNames(), listed, listed.fileCount())
        );
        LOGGER.debug(
            () -> Strings.format(
                "the schema's listing held %d files of [%s]; discovered %d for the query",
                handed.fileList().fileCount(),
                handed.metadata() == null ? "?" : handed.metadata().location(),
                listed.fileCount()
            )
        );
        SplitDiscoveryContext rebound = handed.withScanFileSet(listed);
        discoveryWarnings.set(warnIfPartitionValuesDoNotFit(handed, listed, rebound));
        return rebound;
    }

    /**
     * Refuses a file whose own name implies a format the dataset does not read.
     * <p>
     * Resolution asks this of the listing it holds, and under a bounded listing that is a prefix of the dataset: a
     * file past it carrying a {@code .json} name under a dataset read as {@code csv} would reach the reader
     * unchallenged and be parsed as csv, which is wrong data rather than an error. The question belongs to whichever
     * listing names the files being read, so it is asked again over this one.
     * <p>
     * The format is the one resolution settled on and stamped as the source type - the same value that chose this
     * provider - so this cannot disagree with the reader that will scan. An unrecognized extension is still allowed:
     * a declared format over names the registry does not claim is a dataset, not a conflict.
     */
    private void rejectConflictingFormatsPastTheSchemasListing(SplitDiscoveryContext handed, FileList listed) {
        if (handed.metadata() == null) {
            return;
        }
        FormatNameResolver.rejectConflictingListedFormats(listed, handed.metadata().sourceType(), formatRegistry);
    }

    /**
     * Warns about a partition value the dataset's own type cannot hold.
     * <p>
     * A partition column's type is inferred at resolution from the paths that listing saw, which under a bounded
     * listing is a sample of the dataset. A value outside that sample need not fit the type it produced -
     * {@code year} sampled as a number, and a {@code year=unknown} folder beyond it - and the plan's attributes are
     * already built from that type, so the value cannot be widened by the time we are here: it has no
     * representation under the column's type and the rows of that file read null for it.
     * <p>
     * That much is the sampling's own consequence, and raising {@code partition_sample_size} is the answer to it.
     * What must not happen is it happening quietly. This goes to the node log rather than the query's response
     * because nothing at this point can reach the response, which is worth fixing separately; a null column nobody
     * can account for is the failure this exists to prevent.
     * <p>
     * It describes the dataset rather than the query, so it is written once per dataset and column set per
     * {@link NodeWarningThrottle} window, not on every query that reads the dataset.
     */
    private List<String> warnIfPartitionValuesDoNotFit(SplitDiscoveryContext handed, FileList listed, SplitDiscoveryContext rebound) {
        if (listed.fileCount() == 0) {
            return List.of();
        }
        PartitionMetadata conformed = rebound.partitionInfo();
        if (conformed == null || conformed.isEmpty()) {
            return List.of();
        }
        PartitionMetadata scanned = listed.partitionMetadata();
        String location = handed.metadata() == null ? "?" : handed.metadata().location();
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(handed.config());
        List<String> responses = new ArrayList<>(3);
        String depthExample = null;
        if (conformed.templateDepth() >= 0
            && (partitionConfig.strategy() == PartitionConfig.Strategy.TEMPLATE
                || (partitionConfig.strategy() == PartitionConfig.Strategy.AUTO && partitionConfig.pathTemplate() != null))) {
            for (int file = 0; file < listed.fileCount(); file++) {
                StoragePath path = listed.path(file);
                if (TemplatePartitionDetector.directorySegments(path.path()).size() != conformed.templateDepth()) {
                    depthExample = path.toString();
                    break;
                }
            }
        }
        if (depthExample != null) {
            String depthResponse = Strings.format(
                "files at a different folder depth than the sampled folder depth (%d) do not fit [%s] [%s], "
                    + "so those rows read null for %s: e.g. [%s]. Narrow the pattern to the sampled depth, or raise [%s] if the "
                    + "sample missed the dataset's layout.",
                conformed.templateDepth(),
                PartitionConfig.CONFIG_PARTITIONING_PATH,
                partitionConfig.pathTemplate(),
                conformed.partitionColumns().keySet(),
                depthExample,
                PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE
            );
            if (warnings.firstInWindow(location + "|template-depth|" + conformed.partitionColumns().keySet())) {
                LOGGER.warn("[{}]: {}", location, depthResponse);
            }
            responses.add(depthResponse);
        }
        boolean checkMissingHiveKeys = ExternalSourceResolver.hivePartitionSchemaSampleable(handed.config());
        // For Hive-only strategies, conforming files still bind values via valuedOver; when any row binds,
        // skip the misleading every-row-null message and fall through to per-file missing-key and type-fit checks.
        if ((scanned == null || scanned.isEmpty())
            && depthExample == null
            && (checkMissingHiveKeys && hasAnyConformedValue(conformed, listed)) == false) {
            String response = Strings.format(
                "the dataset's partition columns %s were detected over a sample of its paths and the full listing "
                    + "agrees with none of them, so every row reads null for them. Raise [%s], or the dataset has no "
                    + "partition columns to report.",
                conformed.partitionColumns().keySet(),
                PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE
            );
            responses.add(response);
            // The node log is throttled; the response is not. Which rows a query answers with is the query's own
            // business, so it is told every time even when the operator has heard it already this hour.
            if (warnings.firstInWindow(location + "|shares-no-partition-key|" + conformed.partitionColumns().keySet())) {
                // The dataset declares partition columns and the scan's listing detected none, which happens when the
                // paths past the sample do not agree with it on the key set - a detector answers all or nothing. Every
                // file then reads null for every partition column, so this is the loudest case rather than a quiet one.
                LOGGER.warn(
                    "[{}]: the dataset's partition columns {} were detected over a sample of its paths, and the full "
                        + "listing agrees with none of them, so every file reads null for them. Either those paths do not "
                        + "share one key set, in which case the dataset has no partition columns to report, or [{}] is too "
                        + "small to have reached the ones they do share.",
                    location,
                    conformed.partitionColumns().keySet(),
                    PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE
                );
            }
            if (checkMissingHiveKeys == false) {
                return responses;
            }
        }
        // When depthExample fired alongside an empty scanned metadata, fall through so matching-depth
        // non-fitting values still emit their type-fit diagnostics while mismatched-depth paths return null.
        collectPartitionValueFitWarnings(conformed, listed, partitionConfig, checkMissingHiveKeys, location, warnings, responses);
        return responses;
    }

    /**
     * Emits missing-key and type-fit warnings for {@code conformed} over {@code listed}.
     * Shared by Phase-2 discovery and Phase-1 eager Hive sample overlay so metadata-folded queries
     * warn identically to {@code WHERE TRUE}. When {@code throttle} is non-null, node logs are also
     * written once per throttle window.
     */
    static List<String> collectPartitionValueFitWarnings(
        PartitionMetadata conformed,
        FileList listed,
        PartitionConfig partitionConfig,
        boolean checkMissingHiveKeys,
        String location,
        @Nullable NodeWarningThrottle throttle
    ) {
        List<String> responses = new ArrayList<>(3);
        if (listed.fileCount() == 0 || conformed.isEmpty()) {
            return responses;
        }
        if (checkMissingHiveKeys && hasAnyConformedValue(conformed, listed) == false) {
            String response = Strings.format(
                "the dataset's partition columns %s were detected over a sample of its paths and the full listing "
                    + "agrees with none of them, so every row reads null for them. Raise [%s], or the dataset has no "
                    + "partition columns to report.",
                conformed.partitionColumns().keySet(),
                PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE
            );
            responses.add(response);
            if (throttle != null
                && throttle.firstInWindow(location + "|shares-no-partition-key|" + conformed.partitionColumns().keySet())) {
                LOGGER.warn(
                    "[{}]: the dataset's partition columns {} were detected over a sample of its paths, and the full "
                        + "listing agrees with none of them, so every file reads null for them. Either those paths do not "
                        + "share one key set, in which case the dataset has no partition columns to report, or [{}] is too "
                        + "small to have reached the ones they do share.",
                    location,
                    conformed.partitionColumns().keySet(),
                    PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE
                );
            }
        }
        collectPartitionValueFitWarnings(conformed, listed, partitionConfig, checkMissingHiveKeys, location, throttle, responses);
        return responses;
    }

    private static void collectPartitionValueFitWarnings(
        PartitionMetadata conformed,
        FileList listed,
        PartitionConfig partitionConfig,
        boolean checkMissingHiveKeys,
        String location,
        @Nullable NodeWarningThrottle throttle,
        List<String> responses
    ) {
        // One example per column is what a reader needs to find the folder; the walk stops once every column has
        // one, so a dataset whose values all fit pays one pass and a dataset whose values do not pays less.
        Map<String, Object> examples = new LinkedHashMap<>();
        Map<String, String> missingKeys = new LinkedHashMap<>();
        int colCount = conformed.partitionColumns().size();
        // Read from the paths, like the values themselves: a bounded listing carries no parsed values to compare
        // against, but it still names its files. A column is reported when the path says something and the
        // declared type could not hold it - which is exactly the case that reads null without saying so. For
        // Hive-only strategies, also report files whose path lacks a sampled partition key altogether (while
        // leaving __HIVE_DEFAULT_PARTITION__ alone, since extractPartitions keeps that key with a null value).
        for (int file = 0; file < listed.fileCount()
            && (examples.size() < colCount || (checkMissingHiveKeys && missingKeys.size() < colCount)); file++) {
            StoragePath path = listed.path(file);
            Map<String, String> extractedHive = null;
            for (String column : conformed.partitionColumns().keySet()) {
                if (conformed.getValue(file, path, column) != null) {
                    continue;
                }
                String token = PartitionMetadata.tokenFor(path, column, partitionConfig, conformed.templateDepth());
                if (token != null) {
                    examples.putIfAbsent(column, token);
                } else if (checkMissingHiveKeys && missingKeys.containsKey(column) == false) {
                    if (extractedHive == null) {
                        extractedHive = HivePartitionDetector.extractPartitions(path);
                    }
                    if (containsSurfacedKey(extractedHive, column) == false) {
                        missingKeys.put(column, path.toString());
                    }
                }
            }
        }
        // Keyed on the columns rather than the example values: a dataset with many folders that do not fit would
        // otherwise pick a different example on each query and defeat the throttle.
        // A declared column was not sampled, so a wider sample is not its answer; the detector's notice only covers
        // the paths resolution listed.
        Map<String, Object> declaredExamples = new LinkedHashMap<>(examples);
        declaredExamples.keySet().retainAll(partitionConfig.declaredTypes().keySet());
        examples.keySet().removeAll(declaredExamples.keySet());
        if (missingKeys.isEmpty() == false) {
            String response = Strings.format(
                "files past the partition sample have no %s key in their path, so their rows read null for it "
                    + "(and for any same-named file column it shadows): e.g. %s. Raise [%s] or set [%s] to none.",
                missingKeys.keySet(),
                missingKeys,
                PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE,
                PartitionConfig.CONFIG_PARTITIONING_DETECTION
            );
            if (throttle != null && throttle.firstInWindow(location + "|lacks-partition-key|" + missingKeys.keySet())) {
                LOGGER.warn("[{}]: {}", location, response);
            }
            responses.add(response);
        }
        if (declaredExamples.isEmpty() == false) {
            String response = Strings.format(
                "partition values do not fit the type [%s] declares for them, so those rows read null for them: %s.",
                PartitionConfig.CONFIG_PARTITION_TYPES,
                declaredExamples
            );
            if (throttle != null && throttle.firstInWindow(location + "|does-not-fit-declared|" + declaredExamples.keySet())) {
                LOGGER.warn("[{}]: {}", location, response);
            }
            responses.add(response);
        }
        if (examples.isEmpty()) {
            return;
        }
        String response = Strings.format(
            "partition values outside the sampled paths do not fit the type the sample produced, so those rows read "
                + "null for them: %s. Raise [%s] so the type is decided over them.",
            examples,
            PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE
        );
        if (throttle != null && throttle.firstInWindow(location + "|does-not-fit|" + examples.keySet())) {
            LOGGER.warn(
                "[{}]: partition values outside the sampled paths do not fit the type the sample produced, so those "
                    + "files read null for them: {}. Raise [{}] so the type is decided over them.",
                location,
                examples,
                PartitionConfig.CONFIG_PARTITION_SAMPLE_SIZE
            );
        }
        responses.add(response);
    }

    private static boolean hasAnyConformedValue(PartitionMetadata conformed, FileList listed) {
        for (int file = 0; file < listed.fileCount(); file++) {
            StoragePath path = listed.path(file);
            for (String column : conformed.partitionColumns().keySet()) {
                if (conformed.getValue(file, path, column) != null) {
                    return true;
                }
            }
        }
        return false;
    }

    private static boolean containsSurfacedKey(Map<String, String> extracted, String surfacedColumn) {
        if (extracted.containsKey(surfacedColumn)) {
            return true;
        }
        for (String rawKey : extracted.keySet()) {
            if (ReservedPartitionNames.surface(rawKey).equals(surfacedColumn)) {
                return true;
            }
        }
        return false;
    }

    /**
     * How far this query's own listing has to run.
     * <p>
     * A demand the budget can use is covered by some prefix of the dataset, because rows come from whichever files the
     * listing returns and no command between the limit and the relation changes how many come out. So the listing can
     * stop early, and {@link ExternalSourceSettings#FIRST_ATTEMPT_LISTING_FILES} is the guess at how early.
     * <p>
     * It is only a guess: how many rows a file holds is read from its footer, after the listing. A prefix that turns
     * out to hold too few rows is not a slow answer but a wrong one, so {@link #discoverSplits} plans over the prefix,
     * asks the budget whether it was covered, and lists the whole dataset if it was not. That retry is what makes the
     * guess safe to make.
     * <p>
     * It declines wherever the budget is known before any footer is read to be unable to stop the scan, because a
     * prefix could then never cover the demand and a bounded attempt would only be a listing thrown away before the
     * real one:
     * <ul>
     *   <li>no usable demand, or an error policy that may drop rows - {@link RowBudget#of}'s own first two guards;</li>
     *   <li>a format that plans without record counts. Only a {@link RangeAwareFormatReader} plans from a footer that
     *       says how many rows each unit holds; text formats plan whole files or probe record boundaries, and the
     *       budget gives up on the first such unit. Declining on the reader's kind is conservative in one direction
     *       only - a range-aware reader whose units turn out uncountable still gets the retry, which keeps it correct;
     *       it just costs a listing;</li>
     *   <li>a list with no file to learn the format from.</li>
     * </ul>
     */
    private ListingExtents listingExtentsForTheDemand(SplitDiscoveryContext context) {
        FileList handed = context.fileList();
        if (handed.fileCount() == 0) {
            return ListingExtents.UNBOUNDED;
        }
        FormatReader reader = resolveConfiguredReader(handed.path(0), context.config());
        if (reader instanceof RangeAwareFormatReader == false) {
            return ListingExtents.UNBOUNDED;
        }
        if (RowBudget.of(context, reader).usableForABoundedListing() == false) {
            return ListingExtents.UNBOUNDED;
        }
        return new ListingExtents(ExternalSourceSettings.FIRST_ATTEMPT_LISTING_FILES.get(settings));
    }

    /**
     * Reserves this query's own listing. The context carries the reservation when the query has one; a provider
     * reached outside a query (tests) reserves nothing.
     */
    private static PlanningMemory scanMemory(SplitDiscoveryContext context) {
        return context.listingMemory() == null ? PlanningMemory.NONE : context.listingMemory();
    }

    /**
     * Lists the dataset this query reads, narrowing by the filters bound to this relation occurrence. Those filters
     * are this occurrence's alone, so unlike the pre-analysis extraction — which serves every occurrence of a path
     * with one listing and must therefore intersect them — narrowing to them starves no sibling branch.
     */

    private FileList listForQuery(SplitDiscoveryContext context, ListingExtents extents) throws Exception {
        QueryListing listing = openQueryListing(context, extents);
        try {
            if (extents.boundsFileSet()) {
                // Keep bounded scans private rather than sharing them in listingStore: although the extent
                // joins the listing cache key and cachedListing now retries sync followers on leader failure,
                // a bounded fallback scan stays query-local so concurrent LIMIT queries pay their own bounded
                // walk instead of coalescing or retaining bounded prefixes in the shared listing cache.
                return listingService.expand(
                    listing.pattern,
                    listing.provider,
                    listing.narrowing,
                    listing.config,
                    listing.storagePath,
                    extents,
                    scanMemory(context),
                    context.isCancelled(),
                    listing.folderRange
                );
            }
            // The whole pattern either way, so it is cacheable: the query's file set is the dataset's, narrowed by
            // filters the cache key already distinguishes. Without this a warm second query over the same dataset
            // pays the listing again, where resolution's own listing would have been served from the cache.
            return listingService.isCacheable(listing.provider)
                ? listingService.cachedListing(
                    listing.pattern,
                    listing.storagePath,
                    listing.provider,
                    listing.storageIdentity,
                    listing.secretIdentity,
                    listing.narrowing,
                    listing.config,
                    scanMemory(context),
                    context.isCancelled(),
                    listing.folderRange
                )
                : listingService.expand(
                    listing.pattern,
                    listing.provider,
                    listing.narrowing,
                    listing.config,
                    listing.storagePath,
                    ListingExtents.UNBOUNDED,
                    scanMemory(context),
                    context.isCancelled(),
                    listing.folderRange
                );
        } finally {
            StorageProviderCache.closeLease(listing.provider);
        }
    }

    /**
     * Async counterpart of {@link #listForQuery}. Same provider identity, hints, folder-range, and
     * cacheability split. A bound still lists uncached ({@code expandAsync}: fan-out already declines a
     * bound). Unbounded cacheable listings go through {@link DatasetListingService#cachedListingAsync}
     * so a cancelled leader does not fail a follower. The provider lease closes when {@code listener}
     * completes, not on the calling thread.
     */
    private void listForQueryAsync(
        SplitDiscoveryContext context,
        ListingExtents extents,
        Executor requestedExecutor,
        ActionListener<FileList> listener
    ) {
        final QueryListing listing;
        try {
            listing = openQueryListing(context, extents);
        } catch (Exception e) {
            listener.onFailure(ExceptionsHelper.convertToRuntime(e));
            return;
        }
        ActionListener<FileList> completing = ActionListener.notifyOnce(
            ActionListener.runAfter(listener, () -> StorageProviderCache.closeLease(listing.provider))
        );
        boolean started = false;
        try {
            int concurrency = listingFanOutConcurrency();
            Executor fanOut = recordingDiscoveryCpu(
                withStorageRetryCancellation(discoveryFanOutExecutor(requestedExecutor), context.isCancelled())
            );
            if (extents.boundsFileSet()) {
                listingService.expandAsync(
                    listing.pattern,
                    listing.provider,
                    listing.narrowing,
                    listing.config,
                    listing.storagePath,
                    extents,
                    scanMemory(context),
                    context.isCancelled(),
                    concurrency,
                    fanOut,
                    completing,
                    listing.folderRange
                );
                started = true;
                return;
            }
            if (listingService.isCacheable(listing.provider)) {
                listingService.cachedListingAsync(
                    listing.pattern,
                    listing.storagePath,
                    listing.provider,
                    listing.storageIdentity,
                    listing.secretIdentity,
                    listing.narrowing,
                    listing.config,
                    scanMemory(context),
                    context.isCancelled(),
                    concurrency,
                    fanOut,
                    unused -> {},
                    ListingExtents.UNBOUNDED,
                    completing,
                    listing.folderRange,
                    false
                );
                started = true;
                return;
            }
            listingService.expandAsync(
                listing.pattern,
                listing.provider,
                listing.narrowing,
                listing.config,
                listing.storagePath,
                ListingExtents.UNBOUNDED,
                scanMemory(context),
                context.isCancelled(),
                concurrency,
                fanOut,
                completing,
                listing.folderRange
            );
            started = true;
        } catch (Exception e) {
            completing.onFailure(e);
        } finally {
            // Flag is set after expandAsync returns, as FileSourceFactory does: an Error during slot
            // build never marks started, so the lease still closes. runAfter already closed if the
            // listener ran. closeLease is idempotent.
            if (started == false) {
                StorageProviderCache.closeLease(listing.provider);
            }
        }
    }

    /**
     * Provider, identities, hints, and folder-range for this query's listing. The caller owns the
     * provider lease and must {@link StorageProviderCache#closeLease} it.
     */
    private QueryListing openQueryListing(SplitDiscoveryContext context, ListingExtents extents) {
        return openQueryListing(context, extents, false);
    }

    private QueryListing openQueryListing(SplitDiscoveryContext context, ListingExtents extents, boolean pagedFallback) {
        String pattern = context.metadata() == null ? null : context.metadata().location();
        Map<String, Object> config = context.config();
        StorageProvider provider = null;
        // Take the identities the registry reports when it makes the provider, rather than letting the listing key
        // default them: resolution's listing is cached under what its provider reported, and a scan that listed the
        // same pattern under a different identity would cache a second copy and never be served the first.
        String storageIdentity = "";
        String secretIdentity = "";
        if (pattern != null && storageRegistry != null) {
            Configured<StorageProvider> resolved = storageRegistry.createProviderTrackingConsumedKeys(
                StoragePath.of(pattern).scheme(),
                settings,
                config
            );
            provider = resolved.value();
            storageIdentity = resolved.identity();
            secretIdentity = resolved.secretIdentity();
        }
        if (provider == null) {
            if (pagedFallback && context.resume() == null) {
                throw new PagedListingUnsupported("no storage provider");
            }
            // Returning what we were handed would turn a prefix of the dataset into the query's file set, and the
            // query would answer from part of it without saying so. A schema's listing is not a scan's: if the scan
            // cannot discover its own files, it must not pretend the schema's listing will do.
            throw new IllegalStateException(
                "cannot discover the files for ["
                    + pattern
                    + "]: the schema's listing covers part of the dataset and no storage provider is available to "
                    + "list the rest"
            );
        }
        boolean handedOff = false;
        try {
            // The resolver listed and keyed the normalized pattern; the scan must address the same cache entries.
            StoragePath storagePath = StoragePath.of(GlobExpander.normalizeFolders(pattern, context.config()));
            PartitionMetadata partitionInfo = context.partitionInfo();
            Set<String> partitionKeys = partitionInfo == null ? Set.of() : partitionInfo.partitionColumns().keySet();
            List<PartitionFilterHintExtractor.PartitionFilterHint> hints = listingHintsForQuery(
                context.filterHints(),
                context.metadataColumnNames(),
                partitionKeys,
                PartitionSpec.fromConfig(config)
            );
            List<PartitionFilterHintExtractor.PartitionFilterHint> narrowing = hints.isEmpty() ? null : hints;
            // Resolution (bounded sample) cannot hit the discovered-files cap; skip the predicate there.
            FolderRangePredicate folderRange = extents.boundsFileSet()
                ? null
                : folderRangePredicateForQuery(context.filterHints(), PartitionSpec.fromConfig(config));
            QueryListing listing = new QueryListing(
                pattern,
                config,
                provider,
                storageIdentity,
                secretIdentity,
                storagePath,
                narrowing,
                folderRange
            );
            handedOff = true;
            return listing;
        } finally {
            if (handedOff == false) {
                StorageProviderCache.closeLease(provider);
            }
        }
    }

    private record QueryListing(
        String pattern,
        Map<String, Object> config,
        StorageProvider provider,
        String storageIdentity,
        String secretIdentity,
        StoragePath storagePath,
        List<PartitionFilterHintExtractor.PartitionFilterHint> narrowing,
        FolderRangePredicate folderRange
    ) {}

    /**
     * Listing-cache hints: hive keys and requested {@code _file.*} from the LISTING
     * extract, plus spec-projected {@code year IN} / identity remaps. Data columns
     * such as {@code @timestamp} never join the listing cache identity.
     */
    static List<PartitionFilterHintExtractor.PartitionFilterHint> listingHintsForQuery(
        List<Expression> filters,
        Set<String> requestedMetadata,
        Set<String> partitionKeys,
        PartitionSpec spec
    ) {
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = PartitionFilterHintExtractor.fromConjuncts(
            filters,
            requestedMetadata,
            partitionKeys
        );
        if (spec == null || spec.isEmpty()) {
            return PartitionSpec.EMPTY.projectListingHints(hints);
        }
        List<PartitionFilterHintExtractor.PartitionFilterHint> merged = new ArrayList<>(hints);
        merged.addAll(
            PartitionFilterHintExtractor.fromConjuncts(filters, Set.of(), spec.boundColumns(), PartitionFilterHintExtractor.TEMPORAL)
        );
        return dropNonListingKeys(spec.projectListingHints(merged), partitionKeys, requestedMetadata);
    }

    /**
     * TEMPORAL extract as a folder-range predicate, before {@link #dropNonListingKeys}. Null when the spec is
     * empty or no temporal group has a usable bound. Does not put {@code @timestamp} / {@code NOW()} in the
     * hint list.
     */
    static FolderRangePredicate folderRangePredicateForQuery(List<Expression> filters, PartitionSpec spec) {
        if (spec == null || spec.isEmpty() || filters == null || filters.isEmpty()) {
            return null;
        }
        return spec.folderRangePredicate(
            PartitionFilterHintExtractor.fromConjuncts(filters, Set.of(), spec.boundColumns(), PartitionFilterHintExtractor.TEMPORAL)
        );
    }

    static List<PartitionFilterHintExtractor.PartitionFilterHint> dropNonListingKeys(
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        Set<String> partitionKeys,
        Set<String> requestedMetadata
    ) {
        List<PartitionFilterHintExtractor.PartitionFilterHint> kept = new ArrayList<>(hints.size());
        for (PartitionFilterHintExtractor.PartitionFilterHint hint : hints) {
            String column = hint.columnName();
            if (partitionKeys.contains(column)
                || (FileMetadataColumns.isFileMetadataColumn(column) && requestedMetadata.contains(column))) {
                kept.add(hint);
            }
        }
        return kept;
    }

    @Override
    public SplitDiscoveryResult discoverSplits(SplitDiscoveryContext handedContext) {
        if (handedContext.fileList() == null || handedContext.fileList().isResolved() == false) {
            return SplitDiscoveryResult.EMPTY;
        }
        if (shouldUsePagedListing(handedContext)) {
            return discoverPagedSplits(handedContext);
        }
        SplitDiscoveryContext effective = handedContext.pagedListing() ? handedContext.withPagedListing(false) : handedContext;
        try {
            return discoverSplitsOnce(effective, false);
        } catch (RuntimeException e) {
            if (shouldRelistStaleObject(effective, e) == false) {
                throw e;
            }
            logAndInvalidateStaleListing(effective, "split discovery");
            return discoverSplitsOnce(effective, true);
        }
    }

    /**
     * One LIST page of split discovery. Falls back to the eager path when the listing shape is ineligible
     * or the provider has no {@code listObjectsPage}. A refill ({@code resume != null}) never relists
     * and never takes the complete-listing short-circuit.
     */
    private SplitDiscoveryResult discoverPagedSplits(SplitDiscoveryContext handedContext) {
        if (handedContext.resume() == null && shouldFallbackToCachedEager(handedContext)) {
            return discoverSplitsOnce(handedContext.withPagedListing(false), false);
        }
        try {
            return listAndPlanOnePage(handedContext);
        } catch (Exception e) {
            switch (pagedFallbackFor(handedContext, e)) {
                case EAGER -> {
                    LOGGER.debug("paged listing declined: {}, using eager listing", e.getMessage());
                    return discoverSplitsOnce(handedContext.withPagedListing(false), false);
                }
                case EAGER_LISTED_CAP -> {
                    LOGGER.debug("paged listing declined: {}, using bounded eager listing", e.getMessage());
                    return discoverSplitsOnce(
                        handedContext.withPagedListing(false),
                        false,
                        cappedAtListedObjects(listingExtentsForTheDemand(handedContext))
                    );
                }
                case RELIST_EAGER -> {
                    logAndInvalidateStaleListing(handedContext, "paged split discovery");
                    return discoverSplitsOnce(handedContext.withPagedListing(false), true);
                }
                case NONE -> throw e instanceof RuntimeException re ? re : ExceptionsHelper.convertToRuntime(e);
            }
            throw new AssertionError("unreachable");
        }
    }

    private enum PagedFallback {
        NONE,
        EAGER,
        EAGER_LISTED_CAP,
        RELIST_EAGER
    }

    private boolean shouldUsePagedListing(SplitDiscoveryContext handedContext) {
        return (handedContext.pagedListing() || handedContext.resume() != null)
            && shouldReuseCompleteListing(handedContext) == false
            && (handedContext.resume() != null || listingShapeAllowsPaging(handedContext));
    }

    private PagedFallback pagedFallbackFor(SplitDiscoveryContext context, Exception e) {
        if (e instanceof PagedListingUnsupported) {
            return PagedFallback.EAGER;
        }
        if (context.resume() == null && shouldRelistStaleObject(context, e)) {
            return PagedFallback.RELIST_EAGER;
        }
        if (context.resume() == null && e instanceof DiscoveredFilesLimitException) {
            ListingExtents extents = listingExtentsForTheDemand(context);
            if (extents.boundsFileSet() && extents.maxFiles() <= listingService.maxDiscoveredFiles()) {
                return PagedFallback.EAGER;
            }
        }
        if (context.resume() == null && e instanceof ListedObjectsLimitException) {
            ListingExtents extents = listingExtentsForTheDemand(context);
            if (extents.boundsFileSet() && extents.maxFiles() <= listingService.maxDiscoveredFiles()) {
                return PagedFallback.EAGER_LISTED_CAP;
            }
        }
        return PagedFallback.NONE;
    }

    private ListingExtents cappedAtListedObjects(ListingExtents extents) {
        int maxListed = listingService.maxListedObjects();
        if (extents.boundsFileSet() && maxListed > 0 && extents.maxFiles() > maxListed) {
            return new ListingExtents(maxListed);
        }
        return extents;
    }

    private void logAndInvalidateStaleListing(SplitDiscoveryContext context, String mode) {
        LOGGER.debug(
            () -> Strings.format(
                "an external object was missing or rewritten during %s of [%s]; listing again",
                mode,
                context.metadata() == null ? "?" : context.metadata().location()
            )
        );
        invalidateListingsFor(context);
    }

    /**
     * Listing-shape gates for paged discovery. Distribution (LOCAL / LIMIT-only) is decided outside this
     * class. Safe globs, globstar-with-literal-prefix, pure {@code _file.*} hints, and range-aware
     * formats (safe LIMITs and coordinator reducing scans) page (unless Phase-1 is complete or cached);
     * rewrites, pruning/range/walks, and fan-out stay eager.
     */
    boolean listingShapeAllowsPaging(SplitDiscoveryContext context) {
        Map<String, Object> config = context.config();
        if (FileOrderConfig.forListing(config).equals(FileOrderConfig.DEFAULT) == false) {
            LOGGER.debug("paged listing declined: file order is not list/asc");
            return false;
        }
        // Overlay of extra columns on CSV/TSV upgrades provenance to DECLARED. That is not
        // dynamic:false. Page only first_file_wins; union_by_name stays eager even after overlay.
        if (ExternalSourceResolver.effectiveSchemaResolution(config) != FormatReader.SchemaResolution.FIRST_FILE_WINS) {
            LOGGER.debug("paged listing declined: not first_file_wins");
            return false;
        }
        String pattern = context.metadata() == null ? null : context.metadata().location();
        if (pattern == null) {
            LOGGER.debug("paged listing declined: no location");
            return false;
        }
        if (GlobExpander.isCommaSeparatedList(pattern)) {
            LOGGER.debug("paged listing declined: comma-separated list");
            return false;
        }
        StoragePath storagePath = StoragePath.of(pattern);
        if (storagePath.isPattern() == false) {
            LOGGER.debug("paged listing declined: not a glob");
            return false;
        }
        String glob = storagePath.globPart();
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = listingHintsForQuery(
            context.filterHints(),
            context.metadataColumnNames(),
            context.partitionInfo() == null ? Set.of() : context.partitionInfo().partitionColumns().keySet(),
            PartitionSpec.fromConfig(config)
        );
        FolderRangePredicate folderRange = folderRangePredicateForQuery(context.filterHints(), PartitionSpec.fromConfig(config));
        List<PartitionFilterHintExtractor.PartitionFilterHint> pruningHints = GlobExpander.partitionPruningHints(hints);
        boolean postWalk = false;
        String listPattern = pattern;
        if (folderRange != null) {
            if (GlobExpander.wouldWalk(storagePath.patternPrefix(), glob, hints, partitionConfig, folderRange) == false) {
                LOGGER.debug("paged listing declined: folder range");
                return false;
            }
            postWalk = true;
        } else if (pruningHints.isEmpty() == false
            || GlobExpander.effectivePattern(pattern, hints, partitionConfig).equals(pattern) == false) {
                String rewritten = singlePrefixRewrittenPattern(pattern, hints, partitionConfig, folderRange);
                if (rewritten != null && allPruningHintsRewritten(pattern, pruningHints, partitionConfig)) {
                    listPattern = rewritten;
                } else if (GlobExpander.wouldWalk(storagePath.patternPrefix(), glob, hints, partitionConfig, folderRange)) {
                    postWalk = true;
                } else {
                    LOGGER.debug("paged listing declined: partition pruning or effective-pattern rewrite");
                    return false;
                }
            }
        if (postWalk == false) {
            StoragePath listPath = listPattern.equals(pattern) ? storagePath : StoragePath.of(listPattern);
            String listGlob = listPath.globPart();
            if (GlobExpander.wouldWalkOrFanOut(listPath.patternPrefix(), listGlob, hints, partitionConfig, folderRange)) {
                LOGGER.debug("paged listing declined: would walk or fan out");
                return false;
            }
            if (hints.isEmpty() == false && GlobExpander.needsRecursiveListing(listGlob)) {
                LOGGER.debug("paged listing declined: hinted recursive glob");
                return false;
            }
        }
        if (hints.isEmpty() == false && hasCompleteListing(context, "hinted")) {
            return false;
        }
        if (isRangeAwareShape(context)) {
            if (hasCompleteListing(context, "range-aware")) {
                return false;
            }
        }
        return true;
    }

    /**
     * Whether {@code context} should discover surviving directories via {@link GlobExpander#discoverSurvivors} and
     * page them through {@link SlotListingCoordinator} rather than using single-prefix or fan-out paging.
     */
    private boolean isPostWalkEligible(SplitDiscoveryContext context) {
        String pattern = context.metadata() == null ? null : context.metadata().location();
        if (pattern == null || GlobExpander.isCommaSeparatedList(pattern)) {
            return false;
        }
        StoragePath storagePath = StoragePath.of(pattern);
        if (storagePath.isPattern() == false) {
            return false;
        }
        Map<String, Object> config = context.config();
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = listingHintsForQuery(
            context.filterHints(),
            context.metadataColumnNames(),
            context.partitionInfo() == null ? Set.of() : context.partitionInfo().partitionColumns().keySet(),
            PartitionSpec.fromConfig(config)
        );
        FolderRangePredicate folderRange = folderRangePredicateForQuery(context.filterHints(), PartitionSpec.fromConfig(config));
        List<PartitionFilterHintExtractor.PartitionFilterHint> pruningHints = GlobExpander.partitionPruningHints(hints);
        if (folderRange != null) {
            return GlobExpander.wouldWalk(storagePath.patternPrefix(), storagePath.globPart(), hints, partitionConfig, folderRange);
        }
        if (pruningHints.isEmpty() && GlobExpander.effectivePattern(pattern, hints, partitionConfig).equals(pattern)) {
            return false;
        }
        String rewritten = singlePrefixRewrittenPattern(pattern, hints, partitionConfig, null);
        if (rewritten != null && allPruningHintsRewritten(pattern, pruningHints, partitionConfig)) {
            return false;
        }
        return GlobExpander.wouldWalk(storagePath.patternPrefix(), storagePath.globPart(), hints, partitionConfig, null);
    }

    @Nullable
    private static String singlePrefixRewrittenPattern(
        String pattern,
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
        PartitionConfig partitionConfig,
        @Nullable FolderRangePredicate folderRange
    ) {
        String effective = GlobExpander.effectivePattern(pattern, hints, partitionConfig);
        if (effective.equals(pattern)) {
            return null;
        }
        StoragePath effectivePath = StoragePath.of(effective);
        if (effectivePath.isPattern() == false) {
            return null;
        }
        String effectiveGlob = effectivePath.globPart();
        if (GlobExpander.needsRecursiveListing(effectiveGlob)
            || GlobExpander.wouldWalkOrFanOut(effectivePath.patternPrefix(), effectiveGlob, hints, partitionConfig, folderRange)) {
            return null;
        }
        return effective;
    }

    private static boolean allPruningHintsRewritten(
        String pattern,
        List<PartitionFilterHintExtractor.PartitionFilterHint> pruningHints,
        PartitionConfig partitionConfig
    ) {
        Map<String, Object> rewrittenValues = new HashMap<>();
        for (PartitionFilterHintExtractor.PartitionFilterHint hint : pruningHints) {
            if (hint.operator().canRewriteGlob() == false || hint.isSingleValue() == false) {
                return false;
            }
            if (GlobExpander.effectivePattern(pattern, List.of(hint), partitionConfig).equals(pattern)) {
                return false;
            }
            Object prev = rewrittenValues.putIfAbsent(hint.columnName(), hint.values().get(0));
            if (prev != null && prev.equals(hint.values().get(0)) == false) {
                return false;
            }
        }
        return true;
    }

    private boolean hasCompleteListing(SplitDiscoveryContext context, String reason) {
        FileList files = context.fileList();
        if (files != null && files.isResolved() && DatasetDiscovery.shared(files).schemaListingIsComplete()) {
            LOGGER.debug("paged listing declined: {} listing already complete", reason);
            return true;
        }
        return false;
    }

    private boolean isRangeAwareShape(SplitDiscoveryContext context) {
        Map<String, Object> config = context.config();
        String pattern = context.metadata() == null ? null : context.metadata().location();
        if (pattern == null) {
            return false;
        }
        String formatName = FormatNameResolver.resolve(config, pattern);
        String extension = FormatNameResolver.extractCleanExtension(pattern);
        String sourceType = context.metadata().sourceType();
        return isRangeAwareFormat(formatName)
            || isRangeAwareFormat(extension)
            || isRangeAwareFormat(sourceType)
            || rangeAwareReader(context) instanceof RangeAwareFormatReader;
    }

    private boolean hasListingHints(SplitDiscoveryContext context) {
        return listingHintsForQuery(
            context.filterHints(),
            context.metadataColumnNames(),
            context.partitionInfo() == null ? Set.of() : context.partitionInfo().partitionColumns().keySet(),
            PartitionSpec.fromConfig(context.config())
        ).isEmpty() == false;
    }

    private boolean shouldFallbackToCachedEager(SplitDiscoveryContext context) {
        if ((isRangeAwareShape(context) || hasListingHints(context)) && hasCachedUnboundedListing(context)) {
            LOGGER.debug("paged listing declined: unbounded listing cached");
            return true;
        }
        return false;
    }

    boolean hasCachedUnboundedListing(SplitDiscoveryContext context) {
        ExternalSourceCacheService cache = listingService.cacheService();
        if (storageRegistry == null || cache == null || cache.isEnabled() == false) {
            return false;
        }
        QueryListing l = openQueryListing(context, ListingExtents.UNBOUNDED);
        try {
            return listingService.hasCachedUnboundedListing(
                l.pattern,
                l.storagePath,
                l.provider,
                l.storageIdentity,
                l.secretIdentity,
                l.narrowing,
                l.config,
                l.folderRange
            );
        } finally {
            StorageProviderCache.closeLease(l.provider);
        }
    }

    /**
     * Provider has no {@code listObjectsPage} (GCS/Azure, tests). Async discovery must not join
     * {@link #discoverSplitsOnce} on {@code esql_external_io}; it falls through to
     * {@link #discoverSplitsAsyncOnce} instead.
     */
    private static final class PagedListingUnsupported extends RuntimeException {
        PagedListingUnsupported(String reason) {
            super(reason);
        }
    }

    private static boolean isRangeAwareFormat(String name) {
        return "parquet".equals(name) || "orc".equals(name);
    }

    /**
     * The format reader this glob would use, resolved from the first listed file or the pattern
     * itself. Empty {@code fileList} is the first-file-wins case: the schema listing is a prefix
     * (or already swapped to empty), so paging must still see parquet/ORC and stay eager.
     */
    @Nullable
    private FormatReader rangeAwareReader(SplitDiscoveryContext context) {
        StoragePath path = null;
        if (context.fileList() != null && context.fileList().fileCount() > 0) {
            path = context.fileList().path(0);
        } else if (context.metadata() != null && context.metadata().location() != null) {
            path = StoragePath.of(context.metadata().location());
        }
        if (path == null) {
            return null;
        }
        return resolveConfiguredReader(path, context.config());
    }

    private SplitDiscoveryResult listAndPlanOnePage(SplitDiscoveryContext handedContext) throws Exception {
        if (handedContext.resume() == null) {
            SplitDiscoveryResult warm = tryCachedFirstPage(handedContext);
            if (warm != null) {
                return warm;
            }
            if (isPostWalkEligible(handedContext)) {
                return startPostWalkPagingSync(handedContext);
            }
        } else if (handedContext.resume().fanOut() instanceof CachedListingPager pager) {
            int prior = isReducingPagedScan(handedContext) ? 0 : CUMULATIVE_DISCOVERED_CAP;
            return planListedPage(handedContext, pager.nextListedPage(handedContext, prior), pager);
        } else if (handedContext.resume().fanOut() instanceof SlotListingCoordinator coordinator) {
            PlainActionFuture<ListedPage> future = new PlainActionFuture<>();
            coordinator.nextPage(
                handedContext.resume().slotIndex(),
                handedContext.resume().token(),
                handedContext,
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                null,
                null,
                future
            );
            boolean keepOpen = false;
            try {
                ListedPage listed = future.actionGet();
                SplitDiscoveryResult result = planListedPage(handedContext, listed);
                keepOpen = result != null && result.resume() != null;
                return result;
            } finally {
                if (keepOpen == false) {
                    Releasables.close(coordinator);
                }
            }
        }
        return planListedPage(handedContext, listListingPage(handedContext));
    }

    private void listAndPlanOnePageAsync(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        ActionListener.run(listener, l -> {
            if (handedContext.resume() == null) {
                tryCachedFirstPageAsync(handedContext, requestedExecutor, ActionListener.wrap(warm -> {
                    if (warm != null) {
                        l.onResponse(warm);
                        return;
                    }
                    ActionListener.run(
                        l,
                        out -> planListedPageAsync(handedContext, listListingPage(handedContext), requestedExecutor, out)
                    );
                }, l::onFailure));
                return;
            }
            planListedPageAsync(handedContext, listListingPage(handedContext), requestedExecutor, l);
        });
    }

    private record WarmPageOne(CachedListingPager pager, ListedPage firstPage, String pattern) {}

    @Nullable
    private WarmPageOne openWarmPageOne(SplitDiscoveryContext handedContext) {
        ExternalSourceCacheService cache = listingService.cacheService();
        String pattern = handedContext.metadata() == null ? null : handedContext.metadata().location();
        if (cache == null || cache.isEnabled() == false || storageRegistry == null || pattern == null) {
            return null;
        }
        int maxFiles = listingService.maxDiscoveredFiles();
        FileList cached;
        ExternalSourceCacheService.PrefixListingEntry prefix = null;
        QueryListing listing = null;
        try {
            listing = openQueryListing(handedContext, ListingExtents.UNBOUNDED);
            if (listingService.isCacheable(listing.provider()) == false) {
                return null;
            }
            ListingCacheKey key = unboundedListingCacheKey(listing);
            cached = cache.getListingIfPresent(key);
            if (cached == null && canReuseHandedCompleteListing(handedContext, cache, key, maxFiles)) {
                cached = handedContext.fileList();
            }
            if (cached == null && listing.provider().supportsDurableContinuation()) {
                prefix = cache.getPrefixListingIfPresent(key);
            }
        } catch (IllegalStateException e) {
            return null;
        } finally {
            StorageProviderCache.closeLease(listing == null ? null : listing.provider());
        }
        final FileList snapshot;
        final ListingResume tailResume;
        if (cached != null) {
            if (cached.isResolved() == false || cached.isTruncated() || cached.fileCount() > maxFiles) {
                return null;
            }
            snapshot = cached;
            tailResume = null;
        } else if (prefix != null && prefix.entries().size() <= maxFiles) {
            snapshot = GlobExpander.truncatedFileListOf(prefix.entries(), pattern);
            tailResume = new ListingResume(
                prefix.nextToken(),
                prefix.listedSoFar(),
                prefix.keptSoFar(),
                ListingResume.NO_SLOT,
                null,
                prefix.chainId()
            );
        } else {
            return null;
        }
        long snapshotBytes = prefix != null && cached == null ? prefix.estimatedBytes() : snapshot.planningBytes();
        throwIfCancelled(handedContext);
        Releasable snapshotLease;
        try {
            snapshotLease = scanMemory(handedContext).reservePage(snapshotBytes);
        } catch (CircuitBreakingException e) {
            return null;
        }
        CachedListingPager pager = new CachedListingPager(snapshot, tailResume, pattern, snapshotLease);
        boolean handedOff = false;
        try {
            String sourceType = handedContext.metadata() == null ? null : handedContext.metadata().sourceType();
            if (sourceType != null
                && FormatNameResolver.hasConflictingListedFormat(snapshot, sourceType, formatRegistry, handedContext.isCancelled())) {
                return null;
            }
            ListedPage firstPage = null;
            try {
                firstPage = pager.nextListedPage(handedContext, isReducingPagedScan(handedContext) ? 0 : CUMULATIVE_DISCOVERED_CAP);
            } catch (CircuitBreakingException ignored) {}
            if (firstPage == null) {
                LOGGER.debug("warm cached page 1 hit circuit breaker for [{}]; falling back to live paging", pattern);
                discoveryWarnings.set(List.of());
                return null;
            }
            WarmPageOne warm = new WarmPageOne(pager, firstPage, pattern);
            handedOff = true;
            return warm;
        } finally {
            if (handedOff == false) {
                pager.close();
            }
        }
    }

    /**
     * Reuses the query's complete Phase-1 {@link FileList} on a canonical cache miss when its
     * query-local provenance matches both {@code scanKey} and the current invalidation generation.
     * Accepted divergences from shared-cache residency: entry-ceiling, idle-flight, and TTL checks
     * are skipped because this is the same query's own Phase-1 snapshot and remains guarded by the
     * query memory breaker ({@code reservePage(snapshotBytes)}).
     */
    boolean canReuseHandedCompleteListing(
        SplitDiscoveryContext handedContext,
        ExternalSourceCacheService cache,
        ListingCacheKey scanKey,
        int maxFiles
    ) {
        if (handedContext.resume() != null || isReducingPagedScan(handedContext)) {
            return false;
        }
        FileList handed = handedContext.fileList();
        if (handed == null
            || handed.isResolved() == false
            || handed.isEmpty()
            || DatasetDiscovery.shared(handed).schemaListingIsComplete() == false
            || handed.fileCount() > maxFiles) {
            return false;
        }
        FileList.CanonicalListingProvenance provenance = handed.canonicalListingProvenance();
        if (provenance == null
            || scanKey.equals(provenance.canonicalKey()) == false
            || cache.captureListingGeneration(scanKey) != provenance.generation()) {
            return false;
        }
        return FileOrderConfig.forListing(handedContext.config()).equals(FileOrderConfig.DEFAULT)
            && ExternalSourceResolver.effectiveSchemaResolution(handedContext.config()) == FormatReader.SchemaResolution.FIRST_FILE_WINS
            && isRangeAwareShape(handedContext) == false;
    }

    @Nullable
    private SplitDiscoveryResult tryCachedFirstPage(SplitDiscoveryContext handedContext) {
        WarmPageOne warm = openWarmPageOne(handedContext);
        if (warm == null) {
            return null;
        }
        SplitDiscoveryResult result = planListedPage(handedContext, warm.firstPage(), warm.pager());
        if (result == null) {
            LOGGER.debug("warm cached page 1 hit circuit breaker for [{}]; falling back to live paging", warm.pattern());
            discoveryWarnings.set(List.of());
        }
        return result;
    }

    private void tryCachedFirstPageAsync(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        WarmPageOne warm;
        try {
            warm = openWarmPageOne(handedContext);
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }
        if (warm == null) {
            listener.onResponse(null);
            return;
        }
        planListedPageAsync(handedContext, warm.firstPage(), warm.pager(), requestedExecutor, ActionListener.wrap(result -> {
            if (result == null) {
                LOGGER.debug("warm cached page 1 hit circuit breaker for [{}]; falling back to live paging", warm.pattern());
                discoveryWarnings.set(List.of());
            }
            listener.onResponse(result);
        }, listener::onFailure));
    }

    /**
     * Warm slicer; under serialized warm admissions, trips {@code <= 10 + ceil(P/16) + 1} across {@code P} admitted pages.
     * Refills carry no live continuation token ({@code token == null}), so rewrites within the listing TTL fail on read
     * with {@code OBJECT_CHANGED} and {@code PlanExecutor} invalidates the cache for retry, matching eager cached scans.
     */
    private final class CachedListingPager implements Releasable {
        @Nullable
        private volatile FileList snapshot;
        private final int totalEntries;
        @Nullable
        private final ListingResume tailResume;
        private final String pattern;
        private Releasable snapshotLease;
        private final AtomicLong sizeAndStreak;

        CachedListingPager(FileList snapshot, @Nullable ListingResume tailResume, String pattern, Releasable lease) {
            this.snapshot = snapshot;
            this.totalEntries = snapshot.fileCount();
            this.tailResume = tailResume;
            this.pattern = pattern;
            this.snapshotLease = lease;
            this.sizeAndStreak = new AtomicLong(((long) Math.max(1, Math.min(totalEntries, SYNTHETIC_PAGE_SIZE))) << 32);
        }

        void shrink(int n) {
            sizeAndStreak.updateAndGet(v -> ((long) Math.min((int) (v >>> 32), Math.max(1, n))) << 32);
        }

        void regrow() {
            sizeAndStreak.updateAndGet(v -> {
                int ps = (int) (v >>> 32), s = (int) v + 1;
                return ps >= SYNTHETIC_PAGE_SIZE ? v
                    : s >= 16 ? ((long) Math.min(SYNTHETIC_PAGE_SIZE, ps * 2)) << 32
                    : (((long) ps) << 32) | s;
            });
        }

        ListedPage nextListedPage(SplitDiscoveryContext context, int residentUnclaimed) {
            throwIfCancelled(context);
            if (this.snapshot == null) {
                throwIfCancelled(context);
                throw new IllegalStateException("cached listing pager closed");
            }
            int offset = context.resume() == null ? 0 : context.resume().slotIndex();
            if (offset < 0 || (offset > 0 && offset >= totalEntries)) {
                throw new IllegalStateException("cached listing offset [" + offset + "] out of bounds for [" + totalEntries + "]");
            }
            int sliceCount = Math.min(totalEntries - offset, Math.max(1, (int) (sizeAndStreak.get() >>> 32)));
            Releasable reservation = null;
            while (true) {
                try {
                    reservation = sliceCount > 0
                        ? scanMemory(context).reservePage((long) sliceCount * FileList.LISTING_BYTES_PER_ENTRY)
                        : null;
                    break;
                } catch (CircuitBreakingException e) {
                    if (sliceCount <= 1) {
                        throw e;
                    }
                    shrink(sliceCount = Math.max(1, sliceCount / 2));
                }
            }
            try {
                int end = offset + sliceCount;
                int max = listingService.maxDiscoveredFiles();
                long capVal = residentUnclaimed >= 0 ? (long) residentUnclaimed + sliceCount : end;
                if (capVal > max) {
                    throw new DiscoveredFilesLimitException((int) Math.min(Integer.MAX_VALUE, capVal), max, residentUnclaimed >= 0);
                }
                List<StorageEntry> entries;
                boolean hasMore;
                List<String> warnings;
                ListingResume nextResume;
                synchronized (this) {
                    FileList list = this.snapshot;
                    if (list == null) {
                        throwIfCancelled(context);
                        throw new IllegalStateException("cached listing pager closed");
                    }
                    entries = entriesSlice(list, offset, end);
                    hasMore = tailResume != null || end < totalEntries;
                    warnings = tailResume == null && offset == 0 ? list.listingWarnings() : List.of();
                    nextResume = end < totalEntries
                        ? new ListingResume(null, totalEntries, end, end, this, tailResume == null ? -1L : tailResume.prefixChainId())
                        : tailResume;
                }
                PartitionConfig pc = PartitionConfig.fromConfig(context.config());
                FileList pageFiles = GlobExpander.pageFileListOf(entries, pattern, context.partitionInfo(), pc, hasMore);
                return new ListedPage(pageFiles, nextResume, warnings, reservation);
            } catch (Throwable t) {
                Releasables.close(reservation);
                throw t;
            }
        }

        @Override
        public void close() {
            final Releasable lease;
            synchronized (this) {
                snapshot = null;
                lease = snapshotLease;
                snapshotLease = null;
            }
            Releasables.close(lease);
        }
    }

    /**
     * One LIST+filter page, no {@link #planSurvivor}. Prefetch uses this so a cancelled or
     * already-satisfied LIMIT can drop the page without planning.
     */
    static final class ListedPage {
        @Nullable
        private FileList files;
        @Nullable
        private final ListingResume nextResume;
        private final List<String> warnings;
        @Nullable
        private final Releasable listingReservation;
        @Nullable
        private final ListingCacheKey prefixKey;
        private final long startGen;
        @Nullable
        private final ExternalSliceQueue.EofPromotion eof;
        @Nullable
        private GlobExpander.WalkPageEvidence walkEvidence;

        ListedPage(
            FileList files,
            @Nullable ListingResume nextResume,
            List<String> warnings,
            @Nullable Releasable listingReservation,
            @Nullable ListingCacheKey prefixKey,
            long startGen,
            @Nullable ExternalSliceQueue.EofPromotion eof
        ) {
            this.files = files;
            this.nextResume = nextResume;
            this.warnings = warnings == null ? List.of() : List.copyOf(warnings);
            this.listingReservation = listingReservation;
            this.prefixKey = prefixKey;
            this.startGen = startGen;
            this.eof = eof;
        }

        ListedPage(FileList files, @Nullable ListingResume nextResume, List<String> warnings, @Nullable Releasable listingReservation) {
            this(files, nextResume, warnings, listingReservation, null, -1L, null);
        }

        ListedPage withWalkEvidence(@Nullable GlobExpander.WalkPageEvidence walkEvidence) {
            this.walkEvidence = walkEvidence;
            return this;
        }

        @Nullable
        GlobExpander.WalkPageEvidence takeWalkEvidence() {
            GlobExpander.WalkPageEvidence taken = this.walkEvidence;
            this.walkEvidence = null;
            return taken;
        }

        FileList files() {
            return files;
        }

        @Nullable
        ListingResume nextResume() {
            return nextResume;
        }

        List<String> warnings() {
            return warnings;
        }

        @Nullable
        Releasable listingReservation() {
            return listingReservation;
        }

        @Nullable
        ListingCacheKey prefixKey() {
            return prefixKey;
        }

        long startGen() {
            return startGen;
        }

        @Nullable
        ExternalSliceQueue.EofPromotion eof() {
            return eof;
        }

        void releaseFiles() {
            files = null;
        }

        ExternalSliceQueue.PrefetchedPage toPrefetch(ListingResume listedFrom) {
            return new ExternalSliceQueue.PrefetchedPage(files, nextResume, warnings, listedFrom, listingReservation, prefixKey, eof);
        }
    }

    /**
     * Negative {@code residentUnclaimed}: count {@code keptSoFar} toward {@code max_discovered_files}
     * (paged LIMIT). Non-negative: streamed reducers, resident unclaimed files. Applies only to
     * the file-count cap; listing memory is page-scoped for every paged scan.
     */
    static final int CUMULATIVE_DISCOVERED_CAP = -1;

    ListedPage listListingPage(SplitDiscoveryContext handedContext) throws Exception {
        return listListingPage(handedContext, CUMULATIVE_DISCOVERED_CAP);
    }

    ListedPage listListingPage(SplitDiscoveryContext handedContext, int residentUnclaimed) throws Exception {
        return listListingPage(handedContext, residentUnclaimed, () -> false);
    }

    /**
     * {@code residentUnclaimed} is files still sitting in the slice queue (page N remainder plus
     * an in-flight refill page once appended). Streamed reducers pass that count toward
     * {@code max_discovered_files}. Paged LIMIT passes {@link #CUMULATIVE_DISCOVERED_CAP} and
     * keeps the cumulative {@code keptSoFar} from the resume for the file-count cap; listing
     * memory is always page-scoped via {@link PageScopedListingMemory}.
     */
    ListedPage listListingPage(SplitDiscoveryContext handedContext, int residentUnclaimed, BooleanSupplier abortBeforeList)
        throws Exception {
        QueryListing listing = openQueryListing(handedContext, ListingExtents.UNBOUNDED, true);
        String pattern = listing.pattern();
        Map<String, Object> config = listing.config();
        StorageProvider provider = listing.provider();
        ListingResume resume = handedContext.resume();
        String token = resume == null ? null : resume.token();
        long listedSoFar = resume == null ? 0L : resume.listedSoFar();
        long keptSoFar = resume == null ? 0L : resume.keptSoFar();
        PageScopedListingMemory pageListing = null;
        boolean handedOff = false;
        try {
            PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
            String listPattern = GlobExpander.effectivePattern(pattern, listing.narrowing(), partitionConfig);
            boolean rewritten = listPattern.equals(pattern) == false;
            StoragePath storagePath = StoragePath.of(listPattern);
            StoragePath prefix = storagePath.patternPrefix();
            String glob = storagePath.globPart();
            String namePrefix = storagePath.literalNamePrefix();
            boolean recursive = GlobExpander.needsRecursiveListing(glob);
            ExternalSourceCacheService cache = listingService.cacheService();
            ListingCacheKey prefixKey = cache != null
                && cache.isEnabled()
                && listingService.isCacheable(provider)
                && provider.supportsDurableContinuation() ? unboundedListingCacheKey(listing) : null;
            long startGen = resume == null && prefixKey != null ? cache.captureListingGeneration(prefixKey) : -1L;
            long chainId = resume != null ? resume.prefixChainId() : -1L;
            BooleanSupplier listCancelled = () -> handedContext.isCancelled().getAsBoolean() || abortBeforeList.getAsBoolean();
            StorageProvider.ListingPage page;
            try {
                if (abortBeforeList.getAsBoolean()) {
                    throw new TaskCancelledException("cancelled");
                }
                page = provider.listObjectsPage(prefix, namePrefix, recursive, token);
            } catch (InvalidListingContinuationException e) {
                if (resume != null) {
                    maybeInvalidateRejectedToken(cache, prefixKey, token, chainId, listCancelled);
                }
                throw e;
            } catch (IOException e) {
                if (resume == null && rewritten && (e instanceof NoSuchFileException || e instanceof FileNotFoundException)) {
                    throw new PagedListingUnsupported("empty rewrite fallback");
                }
                throw e;
            }
            if (abortBeforeList.getAsBoolean()) {
                throw new TaskCancelledException("cancelled");
            }
            if (page == null) {
                if (resume != null) {
                    maybeInvalidateRejectedToken(cache, prefixKey, token, chainId, listCancelled);
                    throw new IllegalStateException("paged refill of [" + pattern + "] got a null listObjectsPage");
                }
                throw new PagedListingUnsupported("listObjectsPage returned null");
            }
            ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
            boolean streamedResidentCap = residentUnclaimed >= 0;
            int discoveredCapPrior = streamedResidentCap ? residentUnclaimed : Math.toIntExact(keptSoFar);
            pageListing = new PageScopedListingMemory(scanMemory(handedContext));
            GlobExpander.FilteredListing filtered = GlobExpander.filterListingPage(
                page,
                prefix,
                glob,
                listing.narrowing(),
                partitionConfig,
                nameFilter,
                pageListing,
                listCancelled,
                listingService.maxListedObjects(),
                listingService.maxDiscoveredFiles(),
                listedSoFar,
                keptSoFar,
                discoveredCapPrior
            );
            if (resume == null && rewritten && filtered.kept().isEmpty()) {
                throw new PagedListingUnsupported("empty rewrite fallback");
            }
            FileList pageFiles = GlobExpander.pageFileListOf(
                filtered.kept(),
                pattern,
                handedContext.partitionInfo(),
                partitionConfig,
                filtered.nextToken() != null
            );
            LOGGER.debug(
                () -> Strings.format(
                    "paged listing of [%s]: %d kept this page, listed=%d kept=%d resume=%s",
                    pattern,
                    filtered.kept().size(),
                    filtered.listed(),
                    filtered.keptCount(),
                    filtered.nextToken() != null
                )
            );
            List<String> warnings = new ArrayList<>(filtered.warnings());
            warnings.addAll(pageFiles.listingWarnings());
            ListingResume nextResume = filtered.nextToken() == null
                ? null
                : new ListingResume(filtered.nextToken(), filtered.listed(), filtered.keptCount(), ListingResume.NO_SLOT, null, chainId);
            boolean eligibleRoute = (resume == null && startGen >= 0) || (resume != null && token != null && chainId > 0);
            boolean eofNarrowingAllowed = listing.narrowing() == null
                || (recursive == false
                    && ((rewritten == false && GlobExpander.partitionPruningHints(listing.narrowing()).isEmpty())
                        || (rewritten && filtered.keptCount() > 0)));
            ExternalSliceQueue.EofPromotion eof = filtered.nextToken() == null
                && prefixKey != null
                && eligibleRoute
                && eofNarrowingAllowed
                && listing.folderRange() == null
                && FileOrderConfig.forListing(config).equals(FileOrderConfig.DEFAULT)
                    ? new ExternalSliceQueue.EofPromotion(prefixKey, filtered.listed(), startGen, token, chainId)
                    : null;
            ListedPage listed = new ListedPage(pageFiles, nextResume, warnings, pageListing.take(), prefixKey, startGen, eof);
            handedOff = true;
            return listed;
        } finally {
            if (handedOff == false && pageListing != null) {
                Releasables.close(pageListing.take());
            }
            StorageProviderCache.closeLease(provider);
        }
    }

    private static ListingCacheKey unboundedListingCacheKey(QueryListing listing) {
        return DatasetListingService.listingCacheKey(
            listing.pattern(),
            listing.storagePath(),
            listing.storageIdentity(),
            listing.secretIdentity(),
            listing.narrowing(),
            listing.config(),
            ListingExtents.UNBOUNDED,
            listing.folderRange()
        );
    }

    private static void maybeInvalidateRejectedToken(
        @Nullable ExternalSourceCacheService cache,
        @Nullable ListingCacheKey prefixKey,
        @Nullable String token,
        long chainId,
        BooleanSupplier isCancelled
    ) {
        if (cache != null && prefixKey != null && token != null && chainId > 0 && isCancelled.getAsBoolean() == false) {
            cache.invalidateIfPrefixTokenMatches(prefixKey, token, chainId);
        }
    }

    /**
     * Every paged scan (streamed reducers and paged LIMIT): listing-floor bytes are page-scoped
     * because the queue does not keep the page {@link FileList}. {@link #reserve} would pin
     * {@code LISTING_BYTES_PER_ENTRY} for every entry retained during filtering until {@code Run.close()}.
     */
    private static final class PageScopedListingMemory implements PlanningMemory {
        private final PlanningMemory inner;
        private long prepaidRemaining;
        private Releasable held;

        PageScopedListingMemory(PlanningMemory inner) {
            this(inner, 0L, null);
        }

        PageScopedListingMemory(PlanningMemory inner, long prepaidBytes, @Nullable Releasable adoptedReservation) {
            this.inner = inner;
            if (adoptedReservation != null) {
                this.prepaidRemaining = Math.max(0L, prepaidBytes);
                this.held = adoptedReservation;
            } else {
                this.prepaidRemaining = 0L;
                this.held = () -> {};
            }
        }

        @Override
        public void reserve(long bytes) {
            if (bytes <= prepaidRemaining) {
                prepaidRemaining -= bytes;
                return;
            }
            long extraBytes = bytes - prepaidRemaining;
            prepaidRemaining = 0L;
            Releasable extra = inner.reservePage(extraBytes);
            Releasable prev = held;
            held = () -> {
                extra.close();
                prev.close();
            };
        }

        Releasable take() {
            Releasable snapshot = held;
            AtomicBoolean released = new AtomicBoolean();
            return () -> {
                if (released.compareAndSet(false, true)) {
                    snapshot.close();
                }
            };
        }
    }

    /**
     * Parallel slot fan-out coordinator for paged reducing scans (Slice B of #2909).
     * Dispatches up to {@code concurrency} {@link GlobExpander.Slot.Folder} prefix listings in
     * parallel ahead of {@code nextEmitSlot}, buffers out-of-order completions, and emits
     * {@link ListedPage}s strictly in slot-index order. Implements {@link Releasable} so queue
     * close, drop, or failure aborts unstarted slots and releases buffered page reservations.
     * <p>
     * {@code concurrency} is {@code C = 16} when blob-store permits are disabled ({@code <= 0}),
     * otherwise {@code min(MAX_PARALLEL_SPLIT_DISCOVERY = 16, blobStoreConcurrency) <= 16}. For
     * FIFO queues when {@code lowWater <= splitsPerPage}, this bounds coordinator + queue memory to
     * {@code <= C + 3} pages (up to 2 planned plus {@code C + 1} unplanned) and
     * {@code slots * 700 + 2 * (pageListedEntries * 700 + Phase2Reservation(pageKeptFiles)) + (C + 1) * (pageListedEntries * 700)}
     * bytes, where {@code pageListedEntries} includes retained partition/folder rejects reserved by
     * {@code filterListingEntries} and {@code pageKeptFiles} is kept files passed to
     * {@code Phase2Reservation}; when {@code lowWater > splitsPerPage}, or when ranked/best-first
     * polling retains partially-drained pages across refills, additional planned pages can overlap
     * until pending splits exceed {@code lowWater} or retained pages drain.
     */
    static final class SlotListingCoordinator implements Releasable {
        private static final int FILE_SLOT_BATCH_SIZE = 1000;

        private static final class SlotState {
            boolean inFlight;
            boolean inFlightSpeculative;
            @Nullable
            String readyToken;
            @Nullable
            ListedPage readyPage;
            @Nullable
            StorageProvider.ListingPage prePrimedPage;
            @Nullable
            Releasable prePrimedReservation;
            @Nullable
            String nextToken;
            boolean exhausted;
            boolean skippedByBound;
            @Nullable
            Exception failure;
            boolean breakerPaused;
        }

        enum ShedResult {
            NONE,
            SHED_NOW,
            AWAITING_DRAIN
        }

        private record Waiter(
            int slotIndex,
            @Nullable String expectedToken,
            ActionListener<ListedPage> listener,
            int fileBatchStart,
            int fileBatchEnd,
            @Nullable PlanningMemory fileBatchMemory,
            @Nullable BooleanSupplier fileBatchCancelled
        ) {}

        private record DispatchTask(int slotIndex, @Nullable String token, boolean speculative) {}

        private final FileSplitProvider owner;
        private final String pattern;
        private final StoragePath rootPrefix;
        private final String glob;
        private final boolean recursive;
        private final Map<String, Object> config;
        @Nullable
        private final PartitionMetadata partitionInfo;
        @Nullable
        private final List<PartitionFilterHintExtractor.PartitionFilterHint> hints;
        private final PartitionConfig partitionConfig;
        private final ExclusionConfig.NameFilter nameFilter;
        private final GlobExpander.Slot[] slots;
        private final SlotState[] slotStates;
        private final Releasable slotTableReservation;
        private final AtomicInteger sharedListedCount;
        @Nullable
        private final AtomicInteger sharedKeptCount;
        private final int concurrency;
        private final boolean allowSpeculative;
        @Nullable
        private final FolderRangePredicate folderRange;
        private final Set<String> walkPrunedColumns;
        private final Map<String, DataType> walkColumnFullTypes;
        private final Map<String, DataType> filterColumnFullTypes;
        private final GlobExpander.WalkPageEvidence accumulatedWalkEvidence = GlobExpander.WalkPageEvidence.empty();
        private final int firstFolderSlot;
        @Nullable
        private final PartitionSortKey partitionSortKey;
        @Nullable
        private final TemplatePartitionDetector.WalkLayout templateLayout;
        private volatile @Nullable Supplier<DynamicThreshold> thresholdSupplier;
        private volatile boolean holdSpeculativeForPageOne;
        private final Object lock = new Object();
        private int nextEmitSlot;
        private int nextDispatchSlot;
        private int inFlightCount;
        private int speculativeInFlightCount;
        private int pendingSpeculativeRefunds;
        private boolean sheddingForDemand;
        @Nullable
        private Runnable demandDrainWaiter;
        @Nullable
        private Waiter activeWaiter;
        private volatile boolean pageOneEmitted;
        private volatile boolean closed;
        @Nullable
        private volatile Exception fatalFailure;
        private final List<Releasable> cancelHooks = new CopyOnWriteArrayList<>();

        private PlanningMemory liveMemory = PlanningMemory.NONE;
        private BooleanSupplier liveCancelled = () -> false;
        private Executor liveExecutor = Runnable::run;
        @Nullable
        private Supplier<ThreadContext.StoredContext> liveRestorable;
        @Nullable
        private ExternalPlanningIo livePlanningIo;

        SlotListingCoordinator(
            FileSplitProvider owner,
            String pattern,
            StoragePath rootPrefix,
            String glob,
            Map<String, Object> config,
            @Nullable PartitionMetadata partitionInfo,
            @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
            PartitionConfig partitionConfig,
            ExclusionConfig.NameFilter nameFilter,
            List<GlobExpander.Slot> slots,
            Releasable slotTableReservation,
            AtomicInteger sharedListedCount,
            int concurrency,
            boolean allowSpeculative
        ) {
            this(
                owner,
                pattern,
                rootPrefix,
                glob,
                GlobExpander.needsRecursiveListing(glob),
                config,
                partitionInfo,
                hints,
                partitionConfig,
                nameFilter,
                slots,
                slotTableReservation,
                sharedListedCount,
                concurrency,
                allowSpeculative,
                null,
                Set.of(),
                Map.of(),
                false,
                null,
                null,
                false
            );
        }

        SlotListingCoordinator(
            FileSplitProvider owner,
            String pattern,
            StoragePath rootPrefix,
            String glob,
            Map<String, Object> config,
            @Nullable PartitionMetadata partitionInfo,
            @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
            PartitionConfig partitionConfig,
            ExclusionConfig.NameFilter nameFilter,
            List<GlobExpander.Slot> slots,
            Releasable slotTableReservation,
            AtomicInteger sharedListedCount,
            int concurrency,
            boolean allowSpeculative,
            @Nullable PartitionSortKey partitionSortKey
        ) {
            this(
                owner,
                pattern,
                rootPrefix,
                glob,
                GlobExpander.needsRecursiveListing(glob),
                config,
                partitionInfo,
                hints,
                partitionConfig,
                nameFilter,
                slots,
                slotTableReservation,
                sharedListedCount,
                concurrency,
                allowSpeculative,
                null,
                Set.of(),
                Map.of(),
                false,
                partitionSortKey,
                null,
                partitionSortKey != null && partitionSortKey.holdEligible()
            );
        }

        SlotListingCoordinator(
            FileSplitProvider owner,
            String pattern,
            StoragePath rootPrefix,
            String glob,
            Map<String, Object> config,
            @Nullable PartitionMetadata partitionInfo,
            @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
            PartitionConfig partitionConfig,
            ExclusionConfig.NameFilter nameFilter,
            List<GlobExpander.Slot> slots,
            Releasable slotTableReservation,
            AtomicInteger sharedListedCount,
            int concurrency,
            boolean allowSpeculative,
            @Nullable PartitionSortKey partitionSortKey,
            boolean holdSpeculativeForPageOne
        ) {
            this(
                owner,
                pattern,
                rootPrefix,
                glob,
                GlobExpander.needsRecursiveListing(glob),
                config,
                partitionInfo,
                hints,
                partitionConfig,
                nameFilter,
                slots,
                slotTableReservation,
                sharedListedCount,
                concurrency,
                allowSpeculative,
                null,
                Set.of(),
                Map.of(),
                false,
                partitionSortKey,
                null,
                holdSpeculativeForPageOne
            );
        }

        SlotListingCoordinator(
            FileSplitProvider owner,
            String pattern,
            StoragePath rootPrefix,
            String glob,
            Map<String, Object> config,
            @Nullable PartitionMetadata partitionInfo,
            @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
            PartitionConfig partitionConfig,
            ExclusionConfig.NameFilter nameFilter,
            List<GlobExpander.Slot> slots,
            Releasable slotTableReservation,
            AtomicInteger sharedListedCount,
            int concurrency,
            boolean allowSpeculative,
            @Nullable PartitionSortKey partitionSortKey,
            @Nullable TemplatePartitionDetector.WalkLayout templateLayout,
            boolean holdSpeculativeForPageOne
        ) {
            this(
                owner,
                pattern,
                rootPrefix,
                glob,
                GlobExpander.needsRecursiveListing(glob),
                config,
                partitionInfo,
                hints,
                partitionConfig,
                nameFilter,
                slots,
                slotTableReservation,
                sharedListedCount,
                concurrency,
                allowSpeculative,
                null,
                Set.of(),
                Map.of(),
                false,
                partitionSortKey,
                templateLayout,
                holdSpeculativeForPageOne
            );
        }

        SlotListingCoordinator(
            FileSplitProvider owner,
            String pattern,
            StoragePath rootPrefix,
            String glob,
            boolean recursive,
            Map<String, Object> config,
            @Nullable PartitionMetadata partitionInfo,
            @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
            PartitionConfig partitionConfig,
            ExclusionConfig.NameFilter nameFilter,
            List<GlobExpander.Slot> slots,
            Releasable slotTableReservation,
            AtomicInteger sharedListedCount,
            int concurrency,
            boolean allowSpeculative,
            @Nullable FolderRangePredicate folderRange,
            Set<String> walkPrunedColumns,
            Map<String, DataType> walkColumnFullTypes,
            boolean trackCumulativeKept
        ) {
            this(
                owner,
                pattern,
                rootPrefix,
                glob,
                recursive,
                config,
                partitionInfo,
                hints,
                partitionConfig,
                nameFilter,
                slots,
                slotTableReservation,
                sharedListedCount,
                concurrency,
                allowSpeculative,
                folderRange,
                walkPrunedColumns,
                walkColumnFullTypes,
                trackCumulativeKept,
                null,
                null,
                false
            );
        }

        SlotListingCoordinator(
            FileSplitProvider owner,
            String pattern,
            StoragePath rootPrefix,
            String glob,
            boolean recursive,
            Map<String, Object> config,
            @Nullable PartitionMetadata partitionInfo,
            @Nullable List<PartitionFilterHintExtractor.PartitionFilterHint> hints,
            PartitionConfig partitionConfig,
            ExclusionConfig.NameFilter nameFilter,
            List<GlobExpander.Slot> slots,
            Releasable slotTableReservation,
            AtomicInteger sharedListedCount,
            int concurrency,
            boolean allowSpeculative,
            @Nullable FolderRangePredicate folderRange,
            Set<String> walkPrunedColumns,
            Map<String, DataType> walkColumnFullTypes,
            boolean trackCumulativeKept,
            @Nullable PartitionSortKey partitionSortKey,
            @Nullable TemplatePartitionDetector.WalkLayout templateLayout,
            boolean holdSpeculativeForPageOne
        ) {
            this.owner = owner;
            this.pattern = pattern;
            this.rootPrefix = rootPrefix;
            this.glob = glob;
            this.recursive = recursive;
            this.config = config;
            this.partitionInfo = partitionInfo;
            this.hints = hints;
            this.partitionConfig = partitionConfig;
            this.nameFilter = nameFilter;
            this.slots = slots.toArray(GlobExpander.Slot[]::new);
            this.slotStates = new SlotState[this.slots.length];
            this.slotTableReservation = slotTableReservation;
            int foundFirstFolder = -1;
            for (int i = 0; i < slotStates.length; i++) {
                this.slotStates[i] = new SlotState();
                if (foundFirstFolder < 0 && this.slots[i] instanceof GlobExpander.Slot.Folder) {
                    foundFirstFolder = i;
                }
            }
            this.firstFolderSlot = foundFirstFolder;
            this.partitionSortKey = partitionSortKey;
            this.templateLayout = templateLayout;
            this.holdSpeculativeForPageOne = partitionSortKey != null && holdSpeculativeForPageOne;
            this.sharedListedCount = sharedListedCount;
            this.sharedKeptCount = trackCumulativeKept ? new AtomicInteger() : null;
            this.concurrency = Math.max(1, concurrency);
            this.allowSpeculative = allowSpeculative;
            this.folderRange = folderRange;
            this.walkPrunedColumns = walkPrunedColumns;
            this.walkColumnFullTypes = walkColumnFullTypes;
            this.filterColumnFullTypes = supplementWalkFilterTypes(walkColumnFullTypes, partitionInfo);
        }

        private static Map<String, DataType> supplementWalkFilterTypes(
            Map<String, DataType> walkColumnFullTypes,
            @Nullable PartitionMetadata partitionInfo
        ) {
            if (walkColumnFullTypes.isEmpty() || partitionInfo == null || partitionInfo.partitionColumns().isEmpty()) {
                return walkColumnFullTypes;
            }
            Map<String, DataType> merged = new LinkedHashMap<>(walkColumnFullTypes);
            for (Map.Entry<String, DataType> entry : partitionInfo.partitionColumns().entrySet()) {
                merged.putIfAbsent(entry.getKey(), entry.getValue());
            }
            return merged;
        }

        void primeSlotPage(int slotIndex, @Nullable StorageProvider.ListingPage page, @Nullable Releasable reservation) {
            if (page == null || slotIndex < 0 || slotIndex >= slotStates.length) {
                Releasables.close(reservation);
                return;
            }
            Releasable displaced;
            synchronized (lock) {
                if (closed) {
                    displaced = reservation;
                } else {
                    displaced = slotStates[slotIndex].prePrimedReservation;
                    slotStates[slotIndex].prePrimedPage = page;
                    slotStates[slotIndex].prePrimedReservation = reservation;
                }
            }
            Releasables.close(displaced);
        }

        @Nullable
        private Exception commitWalkEvidenceOnDeliveryLocked(ListedPage page) {
            if (walkPrunedColumns.isEmpty()) {
                return null;
            }
            GlobExpander.WalkPageEvidence evidence = page.takeWalkEvidence();
            boolean isOrderedEof = page.nextResume() == null;
            if (GlobExpander.mergeAndValidateWalkEvidence(evidence, accumulatedWalkEvidence, walkColumnFullTypes, isOrderedEof)) {
                return null;
            }
            if (pageOneEmitted == false) {
                return new PagedListingUnsupported("walk type validation failed on page 1");
            }
            return new IllegalStateException("partition pruning invariant failed during paged listing of [" + pattern + "]");
        }

        void setThresholdSupplier(@Nullable Supplier<DynamicThreshold> supplier) {
            this.thresholdSupplier = supplier;
        }

        boolean hasFolderThreshold() {
            return partitionSortKey != null && thresholdSupplier != null;
        }

        boolean isHoldingSpeculativeForPageOne() {
            return hasFolderThreshold() && holdSpeculativeForPageOne;
        }

        /**
         * Immediately releases the page-1 speculative hold (e.g. when Gate B finds page-1 planned
         * splits cannot prove {@code >= limit} rows) and dispatches any newly eligible look-ahead
         * folder LISTs right away without waiting for page 1 to drain.
         */
        void releasePageOneHold() {
            List<Releasable> toClose = new ArrayList<>();
            List<ListedPage> droppedPages = new ArrayList<>();
            List<DispatchTask> dispatches = new ArrayList<>();
            synchronized (lock) {
                if (holdSpeculativeForPageOne == false) {
                    return;
                }
                holdSpeculativeForPageOne = false;
                if (closed == false && fatalFailure == null) {
                    collectDispatchesLocked(dispatches, toClose, droppedPages);
                }
            }
            closeCollected(toClose, droppedPages);
            submitDispatches(dispatches);
        }

        private boolean isFolderDominatedLocked(int idx, @Nullable DynamicThreshold threshold) {
            if (partitionSortKey == null
                || threshold == null
                || threshold.hasBound() == false
                || idx < 0
                || idx >= slots.length
                || (slots[idx] instanceof GlobExpander.Slot.Folder) == false) {
                return false;
            }
            return HivePartitionFolderOrder.isDominated(
                (GlobExpander.Slot.Folder) slots[idx],
                partitionSortKey,
                threshold,
                partitionConfig.declaredTypes(),
                templateLayout
            );
        }

        @Nullable
        private DynamicThreshold currentThreshold() {
            Supplier<DynamicThreshold> supplier = this.thresholdSupplier;
            if (partitionSortKey == null || supplier == null) {
                return null;
            }
            return supplier.get();
        }

        private void markSlotExhaustedAndCollectLocked(int idx, List<Releasable> toClose, List<ListedPage> droppedPages) {
            SlotState s = slotStates[idx];
            s.exhausted = true;
            s.skippedByBound = true;
            if (s.readyPage != null) {
                droppedPages.add(s.readyPage);
                s.readyPage = null;
                s.readyToken = null;
            }
            if (s.prePrimedPage != null) {
                s.prePrimedPage = null;
                if (s.prePrimedReservation != null) {
                    toClose.add(s.prePrimedReservation);
                    s.prePrimedReservation = null;
                }
            }
        }

        private void skipDominatedSlotsLocked(List<Releasable> toClose, List<ListedPage> droppedPages) {
            DynamicThreshold threshold = currentThreshold();
            if (threshold == null || threshold.hasBound() == false) {
                return;
            }
            int i = nextEmitSlot;
            while (i < slots.length) {
                if (slotStates[i].exhausted) {
                    i++;
                    continue;
                }
                if (isFolderDominatedLocked(i, threshold)) {
                    markSlotExhaustedAndCollectLocked(i, toClose, droppedPages);
                    i++;
                } else {
                    break;
                }
            }
            nextEmitSlot = Math.max(nextEmitSlot, i);
        }

        private ListedPage emptyEofPage() {
            FileList pageFiles = GlobExpander.pageFileListOf(List.of(), pattern, partitionInfo, partitionConfig, false);
            return new ListedPage(pageFiles, null, List.of(), null);
        }

        private static void closeCollected(List<Releasable> toClose, List<ListedPage> droppedPages) {
            if (toClose.isEmpty() && droppedPages.isEmpty()) {
                return;
            }
            List<Releasable> allReservations = new ArrayList<>(toClose.size() + droppedPages.size());
            allReservations.addAll(toClose);
            for (ListedPage dropped : droppedPages) {
                allReservations.add(dropped.listingReservation());
            }
            try {
                closeAll(allReservations);
            } finally {
                for (ListedPage dropped : droppedPages) {
                    dropped.releaseFiles();
                }
            }
        }

        void nextPage(
            int slotIndex,
            @Nullable String expectedToken,
            SplitDiscoveryContext ctx,
            Executor io,
            @Nullable Supplier<ThreadContext.StoredContext> restorable,
            @Nullable ExternalPlanningIo planningIo,
            ActionListener<ListedPage> listener
        ) {
            ListedPage immediate = null;
            ListedPage droppedImmediate = null;
            Exception failImmediate = null;
            List<DispatchTask> dispatches = new ArrayList<>();
            List<Releasable> toClose = new ArrayList<>();
            List<ListedPage> droppedPages = new ArrayList<>();
            int fileEnd = -1;
            List<StorageEntry> fileBatchEntries = null;
            PlanningMemory memory = FileSplitProvider.scanMemory(ctx);
            BooleanSupplier cancelled = ctx.isCancelled();
            synchronized (lock) {
                this.liveMemory = memory;
                this.liveCancelled = cancelled;
                this.liveExecutor = owner.discoveryFanOutExecutor(io);
                this.liveRestorable = restorable;
                this.livePlanningIo = planningIo;
                if (closed || cancelled.getAsBoolean()) {
                    failImmediate = new TaskCancelledException("listing cancelled");
                } else if (fatalFailure != null) {
                    failImmediate = fatalFailure;
                } else if (slotIndex < 0 || slotIndex >= slots.length) {
                    failImmediate = new IllegalStateException("slotIndex out of range [" + slotIndex + "] for [" + pattern + "]");
                } else if (slots[slotIndex] == null) {
                    failImmediate = new IllegalStateException("slot [" + slotIndex + "] already consumed for [" + pattern + "]");
                } else {
                    if (holdSpeculativeForPageOne
                        && firstFolderSlot >= 0
                        && (slotIndex > firstFolderSlot || (slotIndex == firstFolderSlot && expectedToken != null))) {
                        holdSpeculativeForPageOne = false;
                    }
                    skipDominatedSlotsLocked(toClose, droppedPages);
                    if (slotStates[slotIndex].skippedByBound) {
                        if (nextEmitSlot >= slots.length) {
                            immediate = emptyEofPage();
                        } else {
                            slotIndex = nextEmitSlot;
                            expectedToken = null;
                        }
                    }
                }
                if (failImmediate == null && immediate == null) {
                    if (slots[slotIndex] instanceof GlobExpander.Slot.File) {
                        int end = slotIndex;
                        while (end < slots.length
                            && end - slotIndex < FILE_SLOT_BATCH_SIZE
                            && slots[end] instanceof GlobExpander.Slot.File) {
                            end++;
                        }
                        // Probe the first folder's listObjectsPage before emitting page 1's root file batch so
                        // PagedListingUnsupported still falls back cleanly on page 1 (delays root-file TTFR by one LIST).
                        if (pageOneEmitted == false && firstFolderSlot >= 0) {
                            SlotState probe = slotStates[firstFolderSlot];
                            if (probe.failure != null) {
                                failImmediate = probe.failure;
                            } else if (probe.readyPage == null && probe.exhausted == false) {
                                if (activeWaiter != null) {
                                    failImmediate = new IllegalStateException("concurrent nextPage waiter on slot [" + slotIndex + "]");
                                } else {
                                    activeWaiter = new Waiter(firstFolderSlot, null, listener, slotIndex, end, memory, cancelled);
                                    nextEmitSlot = Math.max(nextEmitSlot, end);
                                    nextDispatchSlot = Math.max(nextDispatchSlot, end);
                                    if (probe.inFlight == false && inFlightCount < concurrency) {
                                        probe.inFlight = true;
                                        inFlightCount++;
                                        dispatches.add(new DispatchTask(firstFolderSlot, null, false));
                                        nextDispatchSlot = Math.max(nextDispatchSlot, firstFolderSlot + 1);
                                    }
                                    collectDispatchesLocked(dispatches, toClose, droppedPages);
                                }
                            } else {
                                fileEnd = end;
                                fileBatchEntries = extractFileSlotEntriesLocked(slotIndex, end);
                                pageOneEmitted = true;
                                nextEmitSlot = Math.max(nextEmitSlot, end);
                                nextDispatchSlot = Math.max(nextDispatchSlot, end);
                                collectDispatchesLocked(dispatches, toClose, droppedPages);
                            }
                        } else {
                            fileEnd = end;
                            fileBatchEntries = extractFileSlotEntriesLocked(slotIndex, end);
                            pageOneEmitted = true;
                            nextEmitSlot = Math.max(nextEmitSlot, end);
                            nextDispatchSlot = Math.max(nextDispatchSlot, end);
                            collectDispatchesLocked(dispatches, toClose, droppedPages);
                        }
                    } else {
                        SlotState state = slotStates[slotIndex];
                        if (state.failure != null) {
                            failImmediate = state.failure;
                        } else if (state.readyPage != null) {
                            if (Objects.equals(state.readyToken, expectedToken) == false) {
                                failImmediate = new IllegalStateException(
                                    "unexpected token for buffered slot [" + slotIndex + "] in [" + pattern + "]"
                                );
                            } else {
                                ListedPage candidate = state.readyPage;
                                state.readyPage = null;
                                state.readyToken = null;
                                Exception walkErr = commitWalkEvidenceOnDeliveryLocked(candidate);
                                if (walkErr != null) {
                                    failImmediate = walkErr;
                                    droppedImmediate = candidate;
                                    if (walkErr instanceof PagedListingUnsupported == false && fatalFailure == null) {
                                        fatalFailure = walkErr;
                                    }
                                } else {
                                    immediate = candidate;
                                    pageOneEmitted = true;
                                    if (state.nextToken == null) {
                                        state.exhausted = true;
                                        nextEmitSlot = Math.max(nextEmitSlot, slotIndex + 1);
                                    }
                                    collectDispatchesLocked(dispatches, toClose, droppedPages);
                                }
                            }
                        } else if (state.exhausted) {
                            failImmediate = new IllegalStateException("slot [" + slotIndex + "] already exhausted for [" + pattern + "]");
                        } else {
                            if (activeWaiter != null) {
                                failImmediate = new IllegalStateException("concurrent nextPage waiter on slot [" + slotIndex + "]");
                            } else {
                                state.breakerPaused = false;
                                activeWaiter = new Waiter(slotIndex, expectedToken, listener, -1, -1, null, null);
                                if (state.inFlight == false) {
                                    state.inFlight = true;
                                    inFlightCount++;
                                    dispatches.add(new DispatchTask(slotIndex, expectedToken, false));
                                    nextDispatchSlot = Math.max(nextDispatchSlot, slotIndex + 1);
                                }
                                collectDispatchesLocked(dispatches, toClose, droppedPages);
                            }
                        }
                    }
                }
            }
            closeCollected(toClose, droppedPages);
            if (failImmediate != null) {
                if (droppedImmediate != null) {
                    try {
                        Releasables.close(droppedImmediate.listingReservation());
                    } finally {
                        droppedImmediate.releaseFiles();
                    }
                }
                listener.onFailure(failImmediate);
                return;
            }
            boolean submitLookAhead = false;
            try {
                if (fileEnd >= 0) {
                    try {
                        immediate = buildFileSlotBatch(fileBatchEntries, fileEnd, memory, cancelled);
                    } catch (Exception e) {
                        recordFatalFailure(e);
                        unreserveDispatches(dispatches);
                        dispatches = List.of();
                        listener.onFailure(e);
                        return;
                    }
                }
                if (immediate != null) {
                    listener.onResponse(immediate);
                }
                submitLookAhead = true;
            } finally {
                if (submitLookAhead) {
                    submitDispatches(dispatches);
                } else {
                    unreserveDispatches(dispatches);
                }
            }
        }

        private List<StorageEntry> extractFileSlotEntriesLocked(int start, int end) {
            List<StorageEntry> entries = new ArrayList<>(end - start);
            for (int i = start; i < end; i++) {
                entries.add(((GlobExpander.Slot.File) slots[i]).entry());
                slots[i] = null;
            }
            return entries;
        }

        private ListedPage buildFileSlotBatch(List<StorageEntry> entries, int end, PlanningMemory memory, BooleanSupplier cancelled) {
            PageScopedListingMemory pageListing = new PageScopedListingMemory(memory);
            boolean handedOff = false;
            try {
                GlobExpander.FilteredListing filtered = GlobExpander.filterListingEntries(
                    entries,
                    null,
                    rootPrefix,
                    glob,
                    hints,
                    partitionConfig,
                    nameFilter,
                    pageListing,
                    cancelled,
                    Integer.MAX_VALUE,
                    owner.listingService.maxDiscoveredFiles(),
                    0L,
                    0L,
                    0,
                    null
                );
                boolean hasMore = end < slots.length;
                FileList pageFiles = GlobExpander.pageFileListOf(filtered.kept(), pattern, partitionInfo, partitionConfig, hasMore);
                List<String> warnings = new ArrayList<>(filtered.warnings());
                warnings.addAll(pageFiles.listingWarnings());
                ListingResume nextResume = hasMore
                    ? new ListingResume(null, sharedListedCount.get(), filtered.keptCount(), end, this)
                    : null;
                ListedPage page = new ListedPage(pageFiles, nextResume, warnings, pageListing.take());
                handedOff = true;
                return page;
            } finally {
                if (handedOff == false) {
                    Releasables.close(pageListing.take());
                }
            }
        }

        private void collectDispatchesLocked(List<DispatchTask> dispatches, List<Releasable> toClose, List<ListedPage> droppedPages) {
            if (closed || fatalFailure != null || sheddingForDemand || allowSpeculative == false || holdSpeculativeForPageOne) {
                return;
            }
            DynamicThreshold threshold = currentThreshold();
            if (nextEmitSlot < slots.length && slots[nextEmitSlot] instanceof GlobExpander.Slot.Folder) {
                SlotState active = slotStates[nextEmitSlot];
                if (active.inFlight == false
                    && active.readyPage == null
                    && active.exhausted == false
                    && active.failure == null
                    && active.breakerPaused == false) {
                    if (isFolderDominatedLocked(nextEmitSlot, threshold)) {
                        markSlotExhaustedAndCollectLocked(nextEmitSlot, toClose, droppedPages);
                        while (nextEmitSlot < slots.length && slotStates[nextEmitSlot].exhausted) {
                            nextEmitSlot++;
                        }
                    } else if (inFlightCount < concurrency) {
                        active.inFlight = true;
                        active.inFlightSpeculative = true;
                        inFlightCount++;
                        speculativeInFlightCount++;
                        dispatches.add(new DispatchTask(nextEmitSlot, active.nextToken, true));
                        nextDispatchSlot = Math.max(nextDispatchSlot, nextEmitSlot + 1);
                    }
                }
            }
            int limit = Math.min(slots.length, nextEmitSlot + concurrency);
            while (inFlightCount < concurrency && nextDispatchSlot < limit) {
                int idx = nextDispatchSlot++;
                if (slots[idx] instanceof GlobExpander.Slot.Folder == false) {
                    continue;
                }
                if (isFolderDominatedLocked(idx, threshold)) {
                    markSlotExhaustedAndCollectLocked(idx, toClose, droppedPages);
                    if (idx == nextEmitSlot) {
                        while (nextEmitSlot < slots.length && slotStates[nextEmitSlot].exhausted) {
                            nextEmitSlot++;
                        }
                    }
                    continue;
                }
                SlotState s = slotStates[idx];
                if (s.inFlight == false && s.readyPage == null && s.exhausted == false && s.failure == null && s.breakerPaused == false) {
                    s.inFlight = true;
                    s.inFlightSpeculative = true;
                    inFlightCount++;
                    speculativeInFlightCount++;
                    dispatches.add(new DispatchTask(idx, null, true));
                }
            }
        }

        private void unreserveDispatchesLocked(List<DispatchTask> dispatches) {
            for (DispatchTask task : dispatches) {
                SlotState s = slotStates[task.slotIndex()];
                s.inFlight = false;
                if (s.inFlightSpeculative) {
                    s.inFlightSpeculative = false;
                    speculativeInFlightCount--;
                }
                inFlightCount--;
            }
        }

        @Nullable
        private Runnable takeDrainWaiterIfReadyLocked() {
            if (demandDrainWaiter == null) {
                return null;
            }
            if (closed || fatalFailure != null || (speculativeInFlightCount == 0 && pendingSpeculativeRefunds == 0)) {
                Runnable waiter = demandDrainWaiter;
                demandDrainWaiter = null;
                sheddingForDemand = false;
                return waiter;
            }
            return null;
        }

        boolean isAwaitingDemandDrain() {
            synchronized (lock) {
                return demandDrainWaiter != null;
            }
        }

        private void unreserveDispatches(List<DispatchTask> dispatches) {
            if (dispatches.isEmpty()) {
                return;
            }
            Runnable drainToRun;
            synchronized (lock) {
                unreserveDispatchesLocked(dispatches);
                drainToRun = takeDrainWaiterIfReadyLocked();
            }
            if (drainToRun != null) {
                drainToRun.run();
            }
        }

        boolean isClosedOrFailed() {
            synchronized (lock) {
                return closed || fatalFailure != null;
            }
        }

        Exception failureOrCancelled() {
            synchronized (lock) {
                return fatalFailure != null ? fatalFailure : new TaskCancelledException("listing cancelled");
            }
        }

        boolean hasBufferedSpeculativePages() {
            return bufferedSpeculativePageCount() > 0;
        }

        int bufferedSpeculativePageCount() {
            synchronized (lock) {
                int count = 0;
                for (int i = nextEmitSlot; i < slotStates.length; i++) {
                    if (slotStates[i].readyPage != null) {
                        count++;
                    }
                }
                return count;
            }
        }

        int inFlightFolderCount() {
            synchronized (lock) {
                return inFlightCount;
            }
        }

        boolean allowSpeculative() {
            return allowSpeculative;
        }

        record CoordinatorPageSnapshot(int inFlight, int buffered) {
            int unplannedTotal() {
                return inFlight + buffered;
            }
        }

        CoordinatorPageSnapshot pageSnapshotForTest() {
            synchronized (lock) {
                int buffered = 0;
                for (int i = nextEmitSlot; i < slotStates.length; i++) {
                    if (slotStates[i].readyPage != null) {
                        buffered++;
                    }
                }
                return new CoordinatorPageSnapshot(inFlightCount, buffered);
            }
        }

        int concurrencyForTest() {
            return concurrency;
        }

        private static void closeAll(List<Releasable> toClose) {
            Throwable first = null;
            for (Releasable releasable : toClose) {
                if (releasable == null) {
                    continue;
                }
                try {
                    releasable.close();
                } catch (Throwable t) {
                    if (first == null) {
                        first = t;
                    } else if (t instanceof Error && (first instanceof Error) == false) {
                        t.addSuppressed(first);
                        first = t;
                    } else if (first != t) {
                        first.addSuppressed(t);
                    }
                }
            }
            if (first != null) {
                if (first instanceof Error err) {
                    throw err;
                }
                if (first instanceof RuntimeException re) {
                    throw re;
                }
                throw new RuntimeException(first);
            }
        }

        ShedResult tryShedSpeculativeForDemand(@Nullable Runnable onDrained) {
            List<Releasable> toClose = new ArrayList<>();
            boolean shedAnyBuffered = false;
            synchronized (lock) {
                if (closed || fatalFailure != null || demandDrainWaiter != null || sheddingForDemand) {
                    return ShedResult.NONE;
                }
                for (int i = nextEmitSlot; i < slotStates.length; i++) {
                    SlotState s = slotStates[i];
                    if (s.readyPage != null) {
                        shedAnyBuffered = true;
                        Releasable reservation = s.readyPage.listingReservation();
                        if (reservation != null) {
                            toClose.add(reservation);
                        }
                        s.readyPage.releaseFiles();
                        s.readyPage = null;
                        s.nextToken = s.readyToken;
                        s.readyToken = null;
                        s.breakerPaused = true;
                    }
                    if (i > nextEmitSlot && s.prePrimedPage != null) {
                        shedAnyBuffered = true;
                        s.prePrimedPage = null;
                        if (s.prePrimedReservation != null) {
                            toClose.add(s.prePrimedReservation);
                            s.prePrimedReservation = null;
                        }
                    }
                }
                if (shedAnyBuffered == false && (onDrained == null || (speculativeInFlightCount == 0 && pendingSpeculativeRefunds == 0))) {
                    return ShedResult.NONE;
                }
                sheddingForDemand = true;
            }
            boolean threw = true;
            try {
                closeAll(toClose);
                threw = false;
            } finally {
                if (threw) {
                    synchronized (lock) {
                        sheddingForDemand = false;
                    }
                }
            }
            synchronized (lock) {
                if (closed || fatalFailure != null) {
                    sheddingForDemand = false;
                    return onDrained != null ? ShedResult.SHED_NOW : ShedResult.NONE;
                }
                if (speculativeInFlightCount == 0 && pendingSpeculativeRefunds == 0) {
                    sheddingForDemand = false;
                    return (shedAnyBuffered || onDrained != null) ? ShedResult.SHED_NOW : ShedResult.NONE;
                }
                if (onDrained == null) {
                    sheddingForDemand = false;
                    return shedAnyBuffered ? ShedResult.SHED_NOW : ShedResult.NONE;
                }
                demandDrainWaiter = onDrained;
                return ShedResult.AWAITING_DRAIN;
            }
        }

        boolean shedBufferedSpeculativePages() {
            return tryShedSpeculativeForDemand(null) == ShedResult.SHED_NOW;
        }

        private void submitDispatches(List<DispatchTask> dispatches) {
            if (dispatches.isEmpty()) {
                return;
            }
            final Executor executor;
            final Supplier<ThreadContext.StoredContext> restorable;
            final BooleanSupplier cancelled;
            final PlanningMemory memory;
            final ExternalPlanningIo planningIo;
            Runnable drainToRun = null;
            synchronized (lock) {
                if (closed || fatalFailure != null) {
                    unreserveDispatchesLocked(dispatches);
                    drainToRun = takeDrainWaiterIfReadyLocked();
                    executor = null;
                    restorable = null;
                    cancelled = null;
                    memory = null;
                    planningIo = null;
                } else {
                    executor = liveExecutor;
                    restorable = liveRestorable;
                    cancelled = liveCancelled;
                    memory = liveMemory;
                    planningIo = livePlanningIo;
                }
            }
            if (executor == null) {
                if (drainToRun != null) {
                    drainToRun.run();
                }
                return;
            }
            BooleanSupplier taskCancelled = () -> closed || fatalFailure != null || cancelled.getAsBoolean();
            Executor restoring = ExternalIoExecutors.restoring(executor, restorable, taskCancelled);
            for (DispatchTask task : dispatches) {
                try {
                    restoring.execute(new AbstractRunnable() {
                        private boolean slotAccounted;

                        @Override
                        protected void doRun() throws Exception {
                            try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                                ListedPage listed = fetchFolderPage(task.slotIndex(), task.token(), memory, taskCancelled);
                                slotAccounted = true;
                                onSlotSuccess(task.slotIndex(), task.token(), listed);
                            }
                        }

                        @Override
                        public void onFailure(Exception e) {
                            if (slotAccounted) {
                                recordFatalFailure(e);
                            } else {
                                onSlotFailure(task.slotIndex(), task.token(), task.speculative(), e);
                            }
                        }
                    });
                } catch (Exception e) {
                    onSlotFailure(task.slotIndex(), task.token(), task.speculative(), e);
                }
            }
        }

        private ListedPage fetchFolderPage(int slotIndex, @Nullable String token, PlanningMemory memory, BooleanSupplier cancelled)
            throws IOException {
            if (cancelled.getAsBoolean()) {
                throw new TaskCancelledException("listing cancelled");
            }
            StorageProvider.ListingPage prePrimed = null;
            Releasable prePrimedReservation = null;
            if (token == null) {
                synchronized (lock) {
                    prePrimed = slotStates[slotIndex].prePrimedPage;
                    prePrimedReservation = slotStates[slotIndex].prePrimedReservation;
                    slotStates[slotIndex].prePrimedPage = null;
                    slotStates[slotIndex].prePrimedReservation = null;
                }
            }
            StorageProvider provider = null;
            if (prePrimed == null) {
                provider = owner.openProviderForPaging(pattern, config);
                if (provider == null) {
                    if (token == null && pageOneEmitted == false) {
                        throw new PagedListingUnsupported("no storage provider");
                    }
                    throw new IllegalStateException("cannot page-list [" + pattern + "]: no storage provider");
                }
            }
            GlobExpander.Slot.Folder folder = (GlobExpander.Slot.Folder) slots[slotIndex];
            long prepaidBytes = prePrimed != null && prePrimedReservation != null
                ? (long) prePrimed.entries().size() * FileList.LISTING_BYTES_PER_ENTRY
                : 0L;
            PageScopedListingMemory pageListing = new PageScopedListingMemory(memory, prepaidBytes, prePrimedReservation);
            boolean handedOff = false;
            List<Releasable> pageHooks = new CopyOnWriteArrayList<>();
            Releasable pageCancel = () -> pageHooks.forEach(StorageRetryCancellation::closeAbortBestEffort);
            cancelHooks.add(pageCancel);
            try {
                if (cancelled.getAsBoolean()) {
                    throw new TaskCancelledException("listing cancelled");
                }
                StorageProvider.ListingPage page;
                if (prePrimed != null) {
                    page = prePrimed;
                } else {
                    StorageProvider activeProvider = provider;
                    page = StorageRetryCancellation.callWithCancelHooks(
                        pageHooks,
                        () -> activeProvider.listObjectsPage(folder.prefix(), folder.namePrefix(), recursive, token)
                    );
                }
                if (cancelled.getAsBoolean()) {
                    throw new TaskCancelledException("listing cancelled");
                }
                if (page == null) {
                    if (token == null && pageOneEmitted == false) {
                        throw new PagedListingUnsupported("listObjectsPage returned null");
                    }
                    throw new IllegalStateException("paged refill of [" + pattern + "] got a null listObjectsPage");
                }
                int keptPrior = sharedKeptCount != null ? sharedKeptCount.get() : 0;
                boolean validateWalk = walkPrunedColumns.isEmpty() == false;
                GlobExpander.WalkFilterResult walkFiltered = GlobExpander.filterListingEntriesForWalk(
                    page.entries(),
                    page.nextToken(),
                    rootPrefix,
                    glob,
                    hints,
                    partitionConfig,
                    nameFilter,
                    pageListing,
                    cancelled,
                    owner.listingService.maxListedObjects(),
                    owner.listingService.maxDiscoveredFiles(),
                    (pageOneEmitted || token != null) ? Math.max(1L, sharedListedCount.get()) : 0L,
                    keptPrior,
                    keptPrior,
                    sharedListedCount,
                    folderRange,
                    validateWalk,
                    filterColumnFullTypes
                );
                GlobExpander.FilteredListing filtered = walkFiltered.filtered();
                boolean hasMoreInSlot = filtered.nextToken() != null;
                boolean hasMoreAfter = hasMoreInSlot || slotIndex + 1 < slots.length;
                GlobExpander.WalkPageEvidence pageEvidence = null;
                if (validateWalk) {
                    pageEvidence = GlobExpander.collectWalkPageEvidence(
                        walkFiltered.validationEntries(),
                        partitionConfig,
                        walkPrunedColumns
                    );
                    if (pageEvidence == null) {
                        if (token == null && pageOneEmitted == false) {
                            throw new PagedListingUnsupported("walk pruning validation failed on page 1");
                        }
                        throw new IllegalStateException("partition pruning invariant failed during paged listing of [" + pattern + "]");
                    }
                }
                if (sharedKeptCount != null) {
                    sharedKeptCount.addAndGet(filtered.kept().size());
                }
                FileList pageFiles = GlobExpander.pageFileListOf(filtered.kept(), pattern, partitionInfo, partitionConfig, hasMoreAfter);
                List<String> warnings = new ArrayList<>(filtered.warnings());
                warnings.addAll(pageFiles.listingWarnings());
                ListingResume nextResume = hasMoreInSlot
                    ? new ListingResume(filtered.nextToken(), filtered.listed(), filtered.keptCount(), slotIndex, this)
                    : (slotIndex + 1 < slots.length
                        ? new ListingResume(null, filtered.listed(), filtered.keptCount(), slotIndex + 1, this)
                        : null);
                ListedPage listed = new ListedPage(pageFiles, nextResume, warnings, pageListing.take()).withWalkEvidence(pageEvidence);
                handedOff = true;
                return listed;
            } finally {
                cancelHooks.remove(pageCancel);
                if (handedOff == false) {
                    Releasables.close(pageListing.take());
                }
                if (provider != null) {
                    StorageProviderCache.closeLease(provider);
                }
            }
        }

        private void onSlotSuccess(int slotIndex, @Nullable String requestToken, ListedPage page) {
            Waiter waiterToComplete = null;
            Waiter waiterToFail = null;
            List<StorageEntry> fileBatchEntries = null;
            Exception tokenMismatch = null;
            ListedPage dropped = null;
            Runnable drainToRun = null;
            List<Releasable> toClose = new ArrayList<>();
            List<ListedPage> droppedPages = new ArrayList<>();
            List<DispatchTask> dispatches = new ArrayList<>();
            boolean hasSpeculativeRefund;
            synchronized (lock) {
                inFlightCount--;
                SlotState s = slotStates[slotIndex];
                s.inFlight = false;
                if (s.inFlightSpeculative) {
                    s.inFlightSpeculative = false;
                    speculativeInFlightCount--;
                }
                if (closed || fatalFailure != null || s.exhausted) {
                    dropped = page;
                } else {
                    String nextToken = page.nextResume() != null && page.nextResume().slotIndex() == slotIndex
                        ? page.nextResume().token()
                        : null;
                    if (activeWaiter != null && activeWaiter.slotIndex() == slotIndex) {
                        s.nextToken = nextToken;
                        if (activeWaiter.fileBatchEnd() >= 0) {
                            s.readyPage = page;
                            s.readyToken = requestToken;
                            fileBatchEntries = extractFileSlotEntriesLocked(activeWaiter.fileBatchStart(), activeWaiter.fileBatchEnd());
                            waiterToComplete = activeWaiter;
                            activeWaiter = null;
                            pageOneEmitted = true;
                            collectDispatchesLocked(dispatches, toClose, droppedPages);
                        } else if (Objects.equals(activeWaiter.expectedToken(), requestToken) == false) {
                            dropped = page;
                            waiterToFail = activeWaiter;
                            activeWaiter = null;
                            tokenMismatch = new IllegalStateException("unexpected token for slot [" + slotIndex + "] in [" + pattern + "]");
                            if (fatalFailure == null) {
                                fatalFailure = tokenMismatch;
                            }
                            drainBufferedReservationsLocked(toClose);
                        } else {
                            Exception walkErr = commitWalkEvidenceOnDeliveryLocked(page);
                            if (walkErr != null) {
                                dropped = page;
                                waiterToFail = activeWaiter;
                                activeWaiter = null;
                                tokenMismatch = walkErr;
                                if (walkErr instanceof PagedListingUnsupported == false && fatalFailure == null) {
                                    fatalFailure = walkErr;
                                }
                                drainBufferedReservationsLocked(toClose);
                            } else {
                                waiterToComplete = activeWaiter;
                                activeWaiter = null;
                                pageOneEmitted = true;
                                if (nextToken == null) {
                                    s.exhausted = true;
                                    nextEmitSlot = Math.max(nextEmitSlot, slotIndex + 1);
                                    while (nextEmitSlot < slots.length && slotStates[nextEmitSlot].exhausted) {
                                        nextEmitSlot++;
                                    }
                                }
                                collectDispatchesLocked(dispatches, toClose, droppedPages);
                            }
                        }
                    } else if (sheddingForDemand) {
                        dropped = page;
                        s.breakerPaused = true;
                    } else {
                        s.nextToken = nextToken;
                        s.readyPage = page;
                        s.readyToken = requestToken;
                        collectDispatchesLocked(dispatches, toClose, droppedPages);
                    }
                }
                hasSpeculativeRefund = dropped != null || toClose.isEmpty() == false || droppedPages.isEmpty() == false;
                if (hasSpeculativeRefund) {
                    pendingSpeculativeRefunds++;
                } else {
                    drainToRun = takeDrainWaiterIfReadyLocked();
                }
            }
            try {
                if (hasSpeculativeRefund) {
                    try {
                        closeCollected(toClose, droppedPages);
                    } finally {
                        try {
                            if (dropped != null) {
                                try {
                                    Releasables.close(dropped.listingReservation());
                                } finally {
                                    dropped.releaseFiles();
                                }
                            }
                        } finally {
                            synchronized (lock) {
                                pendingSpeculativeRefunds--;
                                drainToRun = takeDrainWaiterIfReadyLocked();
                            }
                        }
                    }
                }
                if (waiterToFail != null) {
                    waiterToFail.listener().onFailure(tokenMismatch);
                    return;
                }
                boolean submitLookAhead = false;
                try {
                    if (waiterToComplete != null) {
                        if (waiterToComplete.fileBatchEnd() >= 0) {
                            ListedPage fileBatch;
                            try {
                                fileBatch = buildFileSlotBatch(
                                    fileBatchEntries,
                                    waiterToComplete.fileBatchEnd(),
                                    waiterToComplete.fileBatchMemory(),
                                    waiterToComplete.fileBatchCancelled()
                                );
                            } catch (Exception e) {
                                recordFatalFailure(e);
                                unreserveDispatches(dispatches);
                                dispatches = List.of();
                                waiterToComplete.listener().onFailure(e);
                                return;
                            }
                            waiterToComplete.listener().onResponse(fileBatch);
                        } else {
                            waiterToComplete.listener().onResponse(page);
                        }
                    }
                    submitLookAhead = true;
                } finally {
                    if (submitLookAhead) {
                        submitDispatches(dispatches);
                    } else {
                        unreserveDispatches(dispatches);
                    }
                }
            } finally {
                if (drainToRun != null) {
                    drainToRun.run();
                }
            }
        }

        private void onSlotFailure(int slotIndex, @Nullable String token, boolean speculative, Exception e) {
            if (ExceptionsHelper.unwrap(e, CircuitBreakingException.class) != null) {
                DispatchTask retryTask = null;
                Waiter waiterToFail = null;
                Runnable drainToRun;
                List<DispatchTask> dispatches = List.of();
                List<Releasable> failToClose = new ArrayList<>();
                List<ListedPage> failDroppedPages = new ArrayList<>();
                synchronized (lock) {
                    inFlightCount--;
                    SlotState s = slotStates[slotIndex];
                    s.inFlight = false;
                    if (s.inFlightSpeculative) {
                        s.inFlightSpeculative = false;
                        speculativeInFlightCount--;
                    }
                    if (closed == false && fatalFailure == null) {
                        if (s.skippedByBound) {
                            dispatches = new ArrayList<>();
                            collectDispatchesLocked(dispatches, failToClose, failDroppedPages);
                        } else if (activeWaiter != null && activeWaiter.slotIndex() == slotIndex) {
                            if (speculative) {
                                s.inFlight = true;
                                inFlightCount++;
                                retryTask = new DispatchTask(slotIndex, token, false);
                            } else {
                                s.breakerPaused = true;
                                waiterToFail = activeWaiter;
                                activeWaiter = null;
                            }
                        } else {
                            s.breakerPaused = true;
                            dispatches = new ArrayList<>();
                            collectDispatchesLocked(dispatches, failToClose, failDroppedPages);
                        }
                    }
                    drainToRun = takeDrainWaiterIfReadyLocked();
                }
                try {
                    closeCollected(failToClose, failDroppedPages);
                    if (retryTask != null) {
                        submitDispatches(List.of(retryTask));
                    } else {
                        if (dispatches.isEmpty() == false) {
                            submitDispatches(dispatches);
                        }
                        if (waiterToFail != null) {
                            waiterToFail.listener().onFailure(e);
                        }
                    }
                } finally {
                    if (drainToRun != null) {
                        drainToRun.run();
                    }
                }
                return;
            }
            Waiter waiterToFail = null;
            Runnable drainToRun = null;
            List<DispatchTask> dispatches = List.of();
            List<Releasable> toClose = new ArrayList<>();
            List<ListedPage> droppedPages = new ArrayList<>();
            boolean hasSpeculativeRefund;
            boolean skippedByBound;
            synchronized (lock) {
                inFlightCount--;
                SlotState s = slotStates[slotIndex];
                s.inFlight = false;
                if (s.inFlightSpeculative) {
                    s.inFlightSpeculative = false;
                    speculativeInFlightCount--;
                }
                skippedByBound = s.skippedByBound;
                if (skippedByBound) {
                    if (closed == false && fatalFailure == null) {
                        dispatches = new ArrayList<>();
                        collectDispatchesLocked(dispatches, toClose, droppedPages);
                    }
                    hasSpeculativeRefund = toClose.isEmpty() == false || droppedPages.isEmpty() == false;
                    if (hasSpeculativeRefund) {
                        pendingSpeculativeRefunds++;
                    } else {
                        drainToRun = takeDrainWaiterIfReadyLocked();
                    }
                } else {
                    s.failure = e;
                    if (fatalFailure == null) {
                        fatalFailure = e;
                    }
                    if (activeWaiter != null) {
                        waiterToFail = activeWaiter;
                        activeWaiter = null;
                    }
                    drainBufferedReservationsLocked(toClose);
                    hasSpeculativeRefund = toClose.isEmpty() == false;
                    if (hasSpeculativeRefund) {
                        pendingSpeculativeRefunds++;
                    } else {
                        drainToRun = takeDrainWaiterIfReadyLocked();
                    }
                }
            }
            try {
                if (hasSpeculativeRefund) {
                    try {
                        closeCollected(toClose, droppedPages);
                    } finally {
                        synchronized (lock) {
                            pendingSpeculativeRefunds--;
                            drainToRun = takeDrainWaiterIfReadyLocked();
                        }
                    }
                }
                if (skippedByBound) {
                    if (dispatches.isEmpty() == false) {
                        submitDispatches(dispatches);
                    }
                } else if (waiterToFail != null) {
                    waiterToFail.listener().onFailure(e);
                }
            } finally {
                if (drainToRun != null) {
                    drainToRun.run();
                }
            }
        }

        private void recordFatalFailure(Exception e) {
            Waiter waiterToFail;
            Runnable drainToRun;
            List<Releasable> toClose = new ArrayList<>();
            synchronized (lock) {
                if (fatalFailure == null) {
                    fatalFailure = e;
                }
                waiterToFail = activeWaiter;
                activeWaiter = null;
                drainToRun = takeDrainWaiterIfReadyLocked();
                drainBufferedReservationsLocked(toClose);
            }
            try {
                Releasables.close(toClose);
                if (waiterToFail != null) {
                    waiterToFail.listener().onFailure(e);
                }
            } finally {
                if (drainToRun != null) {
                    drainToRun.run();
                }
            }
        }

        private void drainBufferedReservationsLocked(List<Releasable> toClose) {
            for (SlotState s : slotStates) {
                s.prePrimedPage = null;
                if (s.prePrimedReservation != null) {
                    toClose.add(s.prePrimedReservation);
                    s.prePrimedReservation = null;
                }
                if (s.readyPage != null) {
                    toClose.add(s.readyPage.listingReservation());
                    s.readyPage.releaseFiles();
                    s.readyPage = null;
                    s.readyToken = null;
                }
            }
        }

        @Override
        public void close() {
            Waiter waiterToFail;
            Runnable drainToRun;
            List<Releasable> toClose = new ArrayList<>();
            synchronized (lock) {
                if (closed) {
                    return;
                }
                closed = true;
                waiterToFail = activeWaiter;
                activeWaiter = null;
                drainToRun = takeDrainWaiterIfReadyLocked();
                drainBufferedReservationsLocked(toClose);
                toClose.add(slotTableReservation);
            }
            try {
                cancelHooks.forEach(StorageRetryCancellation::closeAbortBestEffort);
                cancelHooks.clear();
            } finally {
                try {
                    Releasables.close(toClose);
                } finally {
                    try {
                        if (waiterToFail != null) {
                            waiterToFail.listener().onFailure(new TaskCancelledException("listing cancelled"));
                        }
                    } finally {
                        if (drainToRun != null) {
                            drainToRun.run();
                        }
                    }
                }
            }
        }
    }

    int maxDiscoveredFiles() {
        return listingService.maxDiscoveredFiles();
    }

    /**
     * Prefetch LIST uses prior 0 so page N remainder does not trip the cap before planning.
     * Planning then checks remainder plus this page against {@code max_discovered_files}.
     */
    void enforceResidentDiscoveredCap(int residentUnclaimed, int pageFiles) {
        if (residentUnclaimed < 0) {
            return;
        }
        int cap = listingService.maxDiscoveredFiles();
        long total = (long) residentUnclaimed + pageFiles;
        if (total > cap) {
            throw new DiscoveredFilesLimitException((int) Math.min(Integer.MAX_VALUE, total), cap, true);
        }
    }

    /**
     * Plans survivors for a page that {@link #listListingPage} already listed. Partition-value
     * warnings are produced here because they need the scan file set.
     */
    SplitDiscoveryResult planListedPage(SplitDiscoveryContext ctx, ListedPage listed) {
        return planListedPage(ctx, listed, ctx.resume() != null && ctx.resume().fanOut() instanceof CachedListingPager p ? p : null);
    }

    @Nullable
    private SplitDiscoveryResult planListedPage(SplitDiscoveryContext ctx, ListedPage listed, @Nullable CachedListingPager warmPager) {
        PreparedPage prepared;
        try {
            prepared = prepareListedPage(ctx, listed, warmPager);
        } catch (Throwable t) {
            closeSuppressing(t, warmPager);
            throw t;
        }
        if (prepared == null) {
            Releasables.close(warmPager);
            return null;
        }
        final Attempt attempt;
        try {
            attempt = discoverSplitsOver(prepared.pageContext(), ListingExtents.UNBOUNDED, false);
        } catch (Throwable t) {
            closeSuppressing(t, prepared.pageReservation(), prepared.listingReservation(), warmPager);
            throw t;
        }
        return finishPreparedPage(ctx, prepared, warmPager, attempt);
    }

    void planListedPageAsync(
        SplitDiscoveryContext ctx,
        ListedPage listed,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        CachedListingPager pager = ctx.resume() != null && ctx.resume().fanOut() instanceof CachedListingPager p ? p : null;
        planListedPageAsync(ctx, listed, pager, requestedExecutor, listener);
    }

    void planListedPageAsync(
        SplitDiscoveryContext ctx,
        ExternalSliceQueue.PrefetchedPage page,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        ListedPage listed = new ListedPage(
            page.files(),
            page.resume(),
            page.warnings(),
            page.listingReservation(),
            page.prefixKey(),
            -1L,
            page.eof()
        );
        page.releaseFiles();
        planListedPageAsync(ctx, listed, requestedExecutor, listener);
    }

    private void planListedPageAsync(
        SplitDiscoveryContext ctx,
        ListedPage listed,
        @Nullable CachedListingPager warmPager,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        planListedPageAsync(ctx, listed, warmPager, requestedExecutor, listener, false);
    }

    private void planListedPageAsync(
        SplitDiscoveryContext ctx,
        ListedPage listed,
        @Nullable CachedListingPager warmPager,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener,
        boolean retriedAfterShed
    ) {
        if (retriedAfterShed
            && listed.nextResume() != null
            && listed.nextResume().fanOut() instanceof SlotListingCoordinator coord
            && coord.isClosedOrFailed()) {
            closeAndFail(listener, coord.failureOrCancelled(), listed.listingReservation(), warmPager);
            return;
        }
        boolean keepListingOnBreaker = retriedAfterShed == false
            && listed.nextResume() != null
            && listed.nextResume().fanOut() instanceof SlotListingCoordinator;
        final PreparedPage prepared;
        try {
            prepared = prepareListedPage(ctx, listed, warmPager, keepListingOnBreaker);
        } catch (CircuitBreakingException e) {
            if (keepListingOnBreaker) {
                SlotListingCoordinator coord = (SlotListingCoordinator) listed.nextResume().fanOut();
                final SlotListingCoordinator.ShedResult shed;
                try {
                    shed = coord.tryShedSpeculativeForDemand(
                        () -> planListedPageAsync(ctx, listed, warmPager, requestedExecutor, listener, true)
                    );
                } catch (Throwable shedErr) {
                    if (shedErr != e) {
                        shedErr.addSuppressed(e);
                    }
                    closeAndFail(listener, shedErr, listed.listingReservation(), warmPager);
                    return;
                }
                if (shed == SlotListingCoordinator.ShedResult.AWAITING_DRAIN) {
                    return;
                }
                if (shed == SlotListingCoordinator.ShedResult.SHED_NOW) {
                    planListedPageAsync(ctx, listed, warmPager, requestedExecutor, listener, true);
                    return;
                }
                closeAndFail(listener, e, listed.listingReservation(), warmPager);
                return;
            }
            closeAndFail(listener, e, warmPager);
            return;
        } catch (Throwable t) {
            closeAndFail(listener, t, warmPager);
            return;
        }
        if (prepared == null) {
            try {
                Releasables.close(warmPager);
            } catch (Throwable t) {
                closeAndFail(listener, t);
                return;
            }
            listener.onResponse(null);
            return;
        }
        AtomicBoolean settled = new AtomicBoolean();
        ActionListener<Attempt> planListener = new ActionListener<>() {
            @Override
            public void onResponse(Attempt attempt) {
                if (settled.compareAndSet(false, true) == false) {
                    return;
                }
                final SplitDiscoveryResult finalized;
                try {
                    finalized = finishPreparedPage(ctx, prepared, warmPager, attempt);
                } catch (Throwable t) {
                    closeAndFail(listener, t);
                    return;
                }
                listener.onResponse(finalized);
            }

            @Override
            public void onFailure(Exception e) {
                if (settled.compareAndSet(false, true)) {
                    closeAndFail(listener, e, prepared.pageReservation(), prepared.listingReservation(), warmPager);
                }
            }
        };
        try {
            planSplitsAsync(prepared.pageContext(), requestedExecutor, planListener);
        } catch (Throwable t) {
            if (settled.compareAndSet(false, true)) {
                closeAndFail(listener, t, prepared.pageReservation(), prepared.listingReservation(), warmPager);
            } else if (t instanceof Error err) {
                throw err;
            }
        }
    }

    private SplitDiscoveryResult finishPreparedPage(
        SplitDiscoveryContext ctx,
        PreparedPage prepared,
        @Nullable CachedListingPager warmPager,
        Attempt attempt
    ) {
        Releasable listing = prepared.listingReservation();
        Releasable page = prepared.pageReservation();
        Releasable warm = warmPager;
        try {
            SplitDiscoveryResult planned = finalizePlannedPage(ctx, prepared.listed(), prepared.files(), warmPager, attempt);
            if (warm != null && (planned.resume() == null || planned.resume().fanOut() != warm)) {
                Releasable toCloseWarm = warm;
                warm = null;
                Releasables.close(toCloseWarm);
            }
            Releasable toCloseListing = listing;
            listing = null;
            Releasables.close(toCloseListing);
            SplitDiscoveryResult finalized = planned.withPlanningReservation(page);
            page = null;
            warm = null;
            return finalized;
        } catch (Throwable t) {
            closeSuppressing(t, page, listing, warm);
            throw t;
        }
    }

    private static void closeSuppressing(Throwable primary, @Nullable Releasable... releasables) {
        try {
            Releasables.close(releasables);
        } catch (Throwable closeErr) {
            if (primary != closeErr) {
                primary.addSuppressed(closeErr);
            }
        }
    }

    private static <T> void closeAndFail(ActionListener<T> listener, Throwable t, @Nullable Releasable... releasables) {
        closeSuppressing(t, releasables);
        listener.onFailure(t instanceof Exception e ? e : new RuntimeException(t));
        if (t instanceof Error err) {
            throw err;
        }
    }

    private record PreparedPage(
        ListedPage listed,
        FileList files,
        Releasable listingReservation,
        Releasable pageReservation,
        SplitDiscoveryContext pageContext
    ) {}

    @Nullable
    private PreparedPage prepareListedPage(SplitDiscoveryContext ctx, ListedPage listed, @Nullable CachedListingPager warmPager) {
        return prepareListedPage(ctx, listed, warmPager, false);
    }

    @Nullable
    private PreparedPage prepareListedPage(
        SplitDiscoveryContext ctx,
        ListedPage listed,
        @Nullable CachedListingPager warmPager,
        boolean keepListingOnBreaker
    ) {
        Releasable listingReservation = listed.listingReservation();
        Releasable pageReservation = null;
        boolean handedOff = false;
        try {
            FileList pf;
            while (true) {
                throwIfCancelled(ctx);
                pf = listed.files();
                long bytes = Phase2Reservation.bytesForDiscovered(ctx.querySchema(), ctx.metadataColumnNames(), pf, pf.fileCount());
                try {
                    pageReservation = scanMemory(ctx).reservePage(bytes);
                    break;
                } catch (CircuitBreakingException e) {
                    if (warmPager != null && pf.fileCount() > 1) {
                        int shrinkTo = pf.fileCount() / 2;
                        pf = null;
                        listed.releaseFiles();
                        Releasable toClose = listingReservation;
                        listingReservation = null;
                        listed = null;
                        Releasables.close(toClose);
                        warmPager.shrink(shrinkTo);
                        try {
                            listed = warmPager.nextListedPage(ctx, isReducingPagedScan(ctx) ? 0 : CUMULATIVE_DISCOVERED_CAP);
                            listingReservation = listed.listingReservation();
                            continue;
                        } catch (CircuitBreakingException reSlice) {
                            e = reSlice;
                        }
                    }
                    if (keepListingOnBreaker) {
                        listingReservation = null;
                        throw e;
                    }
                    if (listed != null
                        && listed.nextResume() != null
                        && listed.nextResume().fanOut() instanceof SlotListingCoordinator coord
                        && coord.shedBufferedSpeculativePages()) {
                        try {
                            pageReservation = scanMemory(ctx).reservePage(bytes);
                            break;
                        } catch (CircuitBreakingException retryErr) {
                            e = retryErr;
                        }
                    }
                    if (warmPager != null && ctx.resume() == null) {
                        return null;
                    }
                    throw e;
                }
            }
            if (warmPager != null) {
                warmPager.regrow();
            }
            SplitDiscoveryContext pageContext = ctx.withScanFileSet(pf).withPagedListing(true);
            rejectConflictingFormatsPastTheSchemasListing(ctx, pf);
            List<String> partitionWarnings = warnIfPartitionValuesDoNotFit(ctx, pf, pageContext);
            if (listed.warnings().isEmpty()) {
                discoveryWarnings.set(partitionWarnings);
            } else {
                List<String> all = new ArrayList<>(listed.warnings());
                all.addAll(partitionWarnings);
                discoveryWarnings.set(all);
            }
            PreparedPage prepared = new PreparedPage(listed, pf, listingReservation, pageReservation, pageContext);
            handedOff = true;
            return prepared;
        } finally {
            if (handedOff == false) {
                Releasable pr = pageReservation;
                Releasable lr = listingReservation;
                pageReservation = null;
                listingReservation = null;
                Releasables.close(pr, lr);
            }
        }
    }

    private SplitDiscoveryResult finalizePlannedPage(
        SplitDiscoveryContext ctx,
        ListedPage listed,
        FileList pf,
        @Nullable CachedListingPager warmPager,
        Attempt attempt
    ) {
        SplitDiscoveryResult result = attempt.result();
        if (listed.nextResume() != null) {
            String listedFromToken = ctx.resume() == null ? null : ctx.resume().token();
            ListingResume publishedResume = publishPrefixProgress(
                listed.prefixKey(),
                listedFromToken,
                listed.startGen(),
                pf,
                listed.nextResume()
            );
            if (attempt.coveredTheDemand()) {
                if (publishedResume != null && publishedResume.fanOut() != null && publishedResume.fanOut() != warmPager) {
                    Releasables.close(publishedResume.fanOut());
                }
                result = result.withResume(null);
            } else {
                result = result.withResume(publishedResume);
            }
        } else {
            try {
                promoteCompletedListingOnEof(ctx, listed.eof(), pf, warmPager);
            } catch (Exception e) {
                LOGGER.debug(
                    "Failed to promote completed listing for cache key [{}]; ignoring",
                    listed.eof() == null ? null : listed.eof().key(),
                    e
                );
            }
        }
        // A single-shot warm complete-cache hit (tailResume == null and no continuation) reports eager;
        // live paged discovery (including terminal page-1 EOF), warm prefixes with a live tail, and
        // warm complete caches emitting a synthetic multi-page continuation report paged.
        boolean usedPagedListing = warmPager == null || warmPager.tailResume != null || result.resume() != null;
        return result.withUsedPagedListing(usedPagedListing);
    }

    void publishPrefetchedPage(ExternalSliceQueue.PrefetchedPage page) {
        if (page.listedFrom() != null) {
            publishPrefixProgress(page.prefixKey(), page.listedFrom().token(), -1L, page.files(), page.resume());
        }
    }

    private ListingResume publishPrefixProgress(
        @Nullable ListingCacheKey key,
        @Nullable String listedFromToken,
        long startGen,
        FileList files,
        @Nullable ListingResume next
    ) {
        ExternalSourceCacheService cache = listingService.cacheService();
        if (cache == null || key == null || next == null) {
            return next;
        }
        if (listedFromToken == null) {
            if (startGen < 0) {
                return next;
            }
            List<StorageEntry> entries = entriesSlice(files, 0, files.fileCount());
            long mintedChainId = cache.publishPrefixListingIfLonger(key, entries, next.token(), next.listedSoFar(), startGen);
            return mintedChainId > 0 ? next.withPrefixChainId(mintedChainId) : next;
        }
        long expectedChainId = next.prefixChainId();
        if (expectedChainId <= 0) {
            return next;
        }
        List<StorageEntry> entries = entriesSlice(files, 0, files.fileCount());
        cache.publishPrefetchedPage(key, listedFromToken, entries, next.token(), next.listedSoFar(), expectedChainId);
        return next;
    }

    /**
     * Promotes a terminal paged drain (either page-1 EOF or a multi-page chain reaching EOF) into
     * {@code listingStore}. Late/dropped prefetched EOFs are stopped by queue close never calling
     * {@code planPage}. {@code isCancelled} is a best-effort policy check (cancellation can race after
     * the check while compaction runs); the generation and snapshot fences govern freshness.
     */
    private void promoteCompletedListingOnEof(
        SplitDiscoveryContext ctx,
        @Nullable ExternalSliceQueue.EofPromotion eof,
        FileList pf,
        @Nullable CachedListingPager warmPager
    ) {
        if (warmPager != null || eof == null || ctx.isCancelled().getAsBoolean()) {
            return;
        }
        ExternalSourceCacheService cache = listingService.cacheService();
        String pattern = ctx.metadata() == null ? null : ctx.metadata().location();
        if (cache == null || cache.isEnabled() == false || pattern == null) {
            return;
        }
        int maxDiscovered = listingService.maxDiscoveredFiles();
        int maxListed = listingService.maxListedObjects();
        List<StorageEntry> tailEntries = pf.fileCount() == 0 ? List.of() : entriesSlice(pf, 0, pf.fileCount());
        Map<String, Object> config = ctx.config();
        Function<List<StorageEntry>, FileList> compactor = combined -> GlobExpander.compactedListingOf(combined, pattern, config);
        if (eof.listedFromToken() == null) {
            cache.publishListingIfAbsent(eof.key(), tailEntries, eof.startGen(), eof.listedSoFar(), maxDiscovered, maxListed, compactor);
        } else {
            cache.promotePrefixToCompleteListing(
                eof.key(),
                eof.listedFromToken(),
                tailEntries,
                eof.chainId(),
                eof.listedSoFar(),
                maxDiscovered,
                maxListed,
                compactor
            );
        }
    }

    private static List<StorageEntry> entriesSlice(FileList files, int from, int to) {
        List<StorageEntry> entries = new ArrayList<>(to - from);
        for (int i = from; i < to; i++) {
            entries.add(
                new StorageEntry(files.path(i), files.size(i), Instant.ofEpochMilli(files.lastModifiedMillis(i)), files.version(i))
            );
        }
        return entries;
    }

    /**
     * One discovery, optionally forcing a live listing even when the handed schema listing looked complete. The
     * complete-listing short-circuit is what a stale cached file set rides on, so a retry after a missing or rewritten
     * object has to skip it. Extents stay the query's demand: a LIMIT that a bound can answer must not jump to an
     * unbounded walk that can trip {@code max_discovered_files}.
     */
    private SplitDiscoveryResult discoverSplitsOnce(SplitDiscoveryContext handedContext, boolean forceRelist) {
        return discoverSplitsOnce(handedContext, forceRelist, listingExtentsForTheDemand(handedContext));
    }

    private SplitDiscoveryResult discoverSplitsOnce(SplitDiscoveryContext handedContext, boolean forceRelist, ListingExtents extents) {
        Attempt attempt = discoverSplitsOver(handedContext, extents, forceRelist);
        // Only a listing that actually stopped short can have missed rows. Asking for a bound and getting the whole
        // dataset back - a dataset smaller than the bound - leaves nothing to list again, and retrying there would
        // plan every file a second time for no reason.
        if (attempt.listingStoppedShort() == false || attempt.coveredTheDemand()) {
            return attempt.result();
        }
        // The prefix held fewer rows than the query asked for, so it is not this query's file set after all: reading it
        // would answer LIMIT n with fewer than n rows and say nothing. Everything the first attempt planned is
        // discarded and the dataset is listed in full. The cost of guessing wrong is one extra listing request; the
        // cost of not retrying would be a short answer.
        // Checked here because the retry is a second listing of the whole dataset, and the walk itself takes no
        // cancellation - so this is the last point before committing to it. That the walk cannot be interrupted is
        // older than the bounded attempt and unchanged by it; what is new is that there can be two of them.
        throwIfCancelled(handedContext);
        LOGGER.debug(
            () -> Strings.format(
                "a prefix of [%s] did not cover the query's demand of %d rows; listing the whole dataset",
                handedContext.metadata() == null ? "?" : handedContext.metadata().location(),
                handedContext.rowLimit()
            )
        );
        return discoverSplitsOver(handedContext, ListingExtents.UNBOUNDED, forceRelist).result();
    }

    /**
     * One pass of discovery: whether the listing it ran over stopped short of the dataset, and whether the rows it
     * planned reached what the query asked for. Together they decide whether the prefix was this query's file set
     * after all - short and covered is an answer, short and uncovered has to be thrown away.
     */
    private record Attempt(SplitDiscoveryResult result, boolean listingStoppedShort, boolean coveredTheDemand) {}

    private Attempt discoverSplitsOver(SplitDiscoveryContext handedContext, ListingExtents extents, boolean forceRelist) {
        final SplitDiscoveryContext context;
        try {
            context = overTheQuerysFileSet(handedContext, extents, forceRelist);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        } catch (Exception e) {
            // The listing cache reports a loader failure as a checked ExecutionException, and nothing above this
            // takes one.
            throw ExceptionsHelper.convertToRuntime(e);
        }
        final FileList fileList = context.fileList();

        Map<String, Object> config = context.config();
        long requestedStrideBytes = resolveTargetSplitSize(config);
        int maxSplitProbes = resolveMaxSplitProbes(config);
        long probeWindowBytes = resolveSplitProbeWindow(config);
        validateProbeBudget(probeWindowBytes, maxSplitProbes);

        StorageProvider sharedProvider = hoistSharedProvider(fileList, config);

        try {
            throwIfCancelled(context);

            SurvivorBatch batch = buildSurvivors(context, requestedStrideBytes);
            int certifiedSkips = batch.certifiedSkips();
            long probedFileBytes = batch.probedFileBytes();

            if (batch.size() == 0) {
                // Exhaustive only when every file was dropped by a certified row-count-preserving skip.
                // An unresolved or already-empty file list is not a prune (fileCount == 0). A skip that
                // is not counted above leaves certifiedSkips < fileCount and falls back to a full read.
                boolean exhaustivelyPruned = fileList.fileCount() > 0 && certifiedSkips == fileList.fileCount();
                // No rows were planned, so a demand above zero was not covered. Over a prefix that sends the caller
                // back for the whole dataset; over a complete listing the flag is never read.
                return new Attempt(
                    resultOver(context, List.of(), exhaustivelyPruned, 0L, discoveryWarnings.get(), 0),
                    fileList.isTruncated(),
                    false
                );
            }

            // Phase 2: I/O-bound split planning, parallelized across files when an executor is available. Files
            // whose record boundaries still need probing come back as deferred descriptors; everything else
            // (Parquet footers, block-aligned compressed, range splits, whole-file) finishes here.
            final StorageProvider hoistedProvider = sharedProvider;
            final BooleanSupplier isCancelled = context.isCancelled();
            final long strideBytes = strideBoundedByProbeBudget(requestedStrideBytes, probedFileBytes, maxSplitProbes);
            warnIfStrideWidened(requestedStrideBytes, strideBytes, maxSplitProbes, probedFileBytes);
            // Only single split discovery is performed on each FileSplitProvider at a time
            splitDiscoveryCpuNanos.set(0L);
            splitDiscoveryProbes.set(0);
            demandTruncatedFiles.clear();
            List<PlanResult> planResults;
            int survivorCount = batch.size();
            // A file is planned only while the rows already covered fall short of what the query asked for; see
            // RowBudget for the three ways that arithmetic fails closed.
            FormatReader reader = resolveConfiguredReader(fileList.path(0), config);
            RowBudget budget = RowBudget.of(context, reader);
            int planWave = filteredLimitPlanWave(context, survivorCount, reader);
            try {
                // Paged discovery already occupies esql_external_io. BoundedParallelGather.gather
                // on that same pool deadlocks: workers cannot run while this task joins. Stay serial.
                if (executor != null && survivorCount > 1 && context.pagedListing() == false) {
                    planResults = BoundedParallelGather.gather(slotList(survivorCount), slot -> {
                        long cpuStart = ThreadCpuTimer.currentNanos();
                        try {
                            if (slot >= planWave) {
                                return pastWavePlanResult(batch, slot, planWave, hoistedProvider, reader);
                            }
                            if (budget.satisfied()) {
                                return new PlanResult.Splits(List.of());
                            }
                            PlanResult planned = planSurvivor(batch, slot, hoistedProvider, strideBytes, isCancelled);
                            budget.account(planned);
                            return planned;
                        } finally {
                            if (cpuStart >= 0) splitDiscoveryCpuNanos.addAndGet(ThreadCpuTimer.elapsedNanos(cpuStart));
                        }
                    }, splitDiscoveryConcurrency(), executor);
                } else {
                    List<PlanResult> sequential = new ArrayList<>(survivorCount);
                    for (int slot = 0; slot < planWave; slot++) {
                        if (budget.satisfied()) {
                            sequential.add(new PlanResult.Splits(List.of()));
                            continue;
                        }
                        PlanResult planned = planSurvivor(batch, slot, hoistedProvider, strideBytes, isCancelled);
                        budget.account(planned);
                        sequential.add(planned);
                    }
                    runRecordingDiscoveryCpu(() -> {
                        for (int slot = planWave; slot < survivorCount; slot++) {
                            sequential.add(pastWavePlanResult(batch, slot, planWave, hoistedProvider, reader));
                        }
                    });
                    planResults = sequential;
                }
            } catch (Exception e) {
                throw ExternalFailures.surface(e, "Failed to discover splits");
            }

            // Phase 3: spend one demand-sized cut budget in listing order. Files past that budget stay
            // whole-file. Unlimited quoted files already walked in Phase 2.
            List<PlanResult> planned = new ArrayList<>(planResults);
            int remainingCuts = remainingDemandCuts(context, planned);
            try {
                remainingCuts = walkDeferredQuoted(planned, remainingCuts, isCancelled);
            } catch (Exception e) {
                throw ExternalFailures.surface(e, "Failed to discover splits");
            }
            Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>> probedOutcomes = probeDeferredBoundaries(
                planned,
                probeWindowBytes,
                isCancelled,
                remainingCuts,
                context.pagedListing()
            );

            // Phase 4: turn the plan results into splits, now that every boundary either was known at planning time
            // or has been probed.
            List<ExternalSplit> splits = splitsFromPlanResults(planned, probedOutcomes);

            // Each surviving file produces at least one split, so the survivor count is the number of
            // distinct files that are actually scanned after coordinator-side pruning.
            return new Attempt(
                resultOver(
                    context,
                    splits,
                    exhaustivelyPrunedAfterPlanning(fileList, splits),
                    splitDiscoveryCpuNanos.get(),
                    discoveryWarnings.get(),
                    splitDiscoveryProbes.get()
                ),
                fileList.isTruncated(),
                budget.satisfied()
            );
        } finally {
            StorageProviderCache.closeLease(sharedProvider);
        }
    }

    /**
     * Non-joining Phase-2 discovery. Phase-1 filtering stays on the calling thread (no object-store IO).
     * Per-file planning and probes fan out through {@link ThrottledIterator}; the caller must not await.
     * Production wires {@code esql_external_io} as {@code requestedExecutor}.
     * <p>
     * When the listing we were handed answered the schema rather than the scan, discovering the query's own file
     * set is object-store IO ({@link #listForQueryAsync} / {@code expandAsync}), so that and everything after it
     * move to {@code requestedExecutor} — the calling thread still does none, and the listing is never joined.
     */
    @Override
    public void discoverSplitsAsync(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        if (handedContext.fileList() == null || handedContext.fileList().isResolved() == false) {
            listener.onResponse(SplitDiscoveryResult.EMPTY);
            return;
        }
        ListingResume handedResume = handedContext.resume();
        if (handedResume != null && handedResume.hasFanOut()) {
            Supplier<ThreadContext.StoredContext> restorable = restorableThreadContext();
            ExternalPlanningIo planningIo = ExternalPlanningIo.current();
            int capPrior = isReducingPagedScan(handedContext) ? 0 : CUMULATIVE_DISCOVERED_CAP;
            listListingPageAsync(handedContext, capPrior, requestedExecutor, restorable, planningIo, ActionListener.wrap(listed -> {
                runWithListingLease(
                    requestedExecutor,
                    restorable,
                    handedContext.isCancelled(),
                    planningIo,
                    listed.listingReservation(),
                    listener,
                    claimLease -> {
                        claimLease.run();
                        planListedPageAsync(handedContext, listed, requestedExecutor, listener);
                    }
                );
            }, listener::onFailure));
            return;
        }
        if (shouldUsePagedListing(handedContext)) {
            if (handedResume == null && isPostWalkEligible(handedContext)) {
                Supplier<ThreadContext.StoredContext> restorable = restorableThreadContext();
                ExternalPlanningIo planningIo = ExternalPlanningIo.current();
                Executor fanOut = ExternalIoExecutors.restoring(
                    discoveryFanOutExecutor(requestedExecutor),
                    restorable,
                    handedContext.isCancelled()
                );
                fanOut.execute(ActionRunnable.wrap(listener, l -> {
                    try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                        if (shouldFallbackToCachedEager(handedContext)) {
                            SplitDiscoveryContext eager = handedContext.withPagedListing(false);
                            discoverSplitsAsyncOnce(eager, requestedExecutor, false, relistAwareListener(eager, requestedExecutor, l));
                            return;
                        }
                        startPostWalkPagingAsync(handedContext, requestedExecutor, restorable, planningIo, l);
                    }
                }));
                return;
            }
            if (handedResume == null && isReducingPagedScan(handedContext) && splitDiscoveryConcurrency() > 1) {
                Supplier<ThreadContext.StoredContext> restorable = restorableThreadContext();
                ExternalPlanningIo planningIo = ExternalPlanningIo.current();
                Executor fanOut = ExternalIoExecutors.restoring(
                    discoveryFanOutExecutor(requestedExecutor),
                    restorable,
                    handedContext.isCancelled()
                );
                fanOut.execute(ActionRunnable.wrap(listener, l -> {
                    try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                        tryCachedFirstPageAsync(handedContext, requestedExecutor, ActionListener.wrap(warm -> {
                            if (warm != null) {
                                l.onResponse(warm);
                                return;
                            }
                            startPagedOrFanOut(handedContext, requestedExecutor, restorable, planningIo, l);
                        }, e -> handlePagedFailureAsync(handedContext, requestedExecutor, e, l)));
                    }
                }));
                return;
            }
            requestedExecutor.execute(ActionRunnable.wrap(listener, l -> {
                if (handedResume == null && shouldFallbackToCachedEager(handedContext)) {
                    SplitDiscoveryContext eager = handedContext.withPagedListing(false);
                    discoverSplitsAsyncOnce(eager, requestedExecutor, false, relistAwareListener(eager, requestedExecutor, l));
                    return;
                }
                ActionListener<SplitDiscoveryResult> pageListener = ActionListener.wrap(
                    l::onResponse,
                    e -> handlePagedFailureAsync(handedContext, requestedExecutor, e, l)
                );
                listAndPlanOnePageAsync(handedContext, requestedExecutor, pageListener);
            }));
            return;
        }
        SplitDiscoveryContext eager = handedContext.withPagedListing(false);
        discoverSplitsAsyncOnce(eager, requestedExecutor, false, relistAwareListener(eager, requestedExecutor, listener));
    }

    /**
     * Background-warming entry point over a pre-resolved range-aware subset that routes every cold footer GET
     * through {@code warmingGate} for concurrency capping, pre-dispatch request/byte reservation, and error propagation.
     */
    void discoverSplitsForWarmAsync(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        WarmingGate warmingGate,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        if (handedContext.fileList() == null || handedContext.fileList().isResolved() == false) {
            listener.onResponse(SplitDiscoveryResult.EMPTY);
            return;
        }
        planSplitsAsync(handedContext.withPagedListing(false), requestedExecutor, warmingGate, listener.map(Attempt::result));
    }

    private ActionListener<SplitDiscoveryResult> relistAwareListener(
        SplitDiscoveryContext eager,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        return ActionListener.wrap(listener::onResponse, e -> ActionListener.run(listener, l -> {
            if (shouldRelistStaleObject(eager, e) == false) {
                l.onFailure(e);
                return;
            }
            logAndInvalidateStaleListing(eager, "split discovery");
            discoverSplitsAsyncOnce(eager, requestedExecutor, true, l);
        }));
    }

    static boolean isReducingPagedScan(SplitDiscoveryContext context) {
        // Uses the explicit reducingScan signal from ExternalDistributionStrategy so unpushed
        // LIMIT plans (e.g. MV_EXPAND | LIMIT) stay serial and keep cumulative max_discovered_files.
        return context.reducingScan() && context.rowLimit() == FormatReader.NO_LIMIT && context.filteredLimit() == false;
    }

    /**
     * Reuses Phase 1's complete listing on cold or warm reducing paged scans instead of re-listing every page in
     * Phase 2. Excludes {@code FileList.EMPTY}, inference anchors, {@code resume != null} refills, and pushed or
     * filtered {@code LIMIT} queries ({@link #isReducingPagedScan}). Callers clear {@code pagedListing} before invoking
     * {@code discoverSplitsOnce} / {@code discoverSplitsAsyncOnce} rather than reordering {@link #queryFileSetIfAlreadyKnown},
     * because {@code planListedPage} calls into {@code discoverSplitsOver} with {@code pagedListing == true}.
     * <p>
     * Wildcard-folder reducing scans page via {@link SlotListingCoordinator} only when paging prerequisites hold
     * ({@code schema_resolution = first_file_wins} or declared schema, default {@code file_order},
     * {@code coordinator_only} distribution or single-node adaptive where eligible workers are {@code <= {local}}, and
     * {@code external_paged_reducers = true}). Non-recursive globs, providers without key-ordered listing, or globs
     * whose {@link GlobExpander#buildFanOutSlots} finds no folder slots fall back to single-prefix page 1
     * ({@link #runSinglePrefixPageOne}). Under folder fan-out, for FIFO queues with
     * {@code lowWater <= splitsPerPage}, {@link SlotListingCoordinator} bounds residency to
     * {@code <= C + 3} pages plus the slot table (where {@code C} is {@link #splitDiscoveryConcurrency()}:
     * {@code min(16, blobStoreConcurrency)} when permits are enabled, or {@code 16}), and re-pages on warm repeats
     * because fan-out pages do not carry a single-prefix EOF promotion token; ranked TopN can keep older
     * page leases alive across refills, and sparse pages can leave pending splits below the watermark.
     * <p>
     * Eager shapes stay bounded by {@link ExternalSourceSettings#MAX_DISCOVERED_FILES} in two distinct ways:
     * <ul>
     * <li>Complete Phase 1 listings reused here ({@code union_by_name}/{@code strict}, custom {@code file_order},
     * Hive/template/{@code partition_types} ungrouped {@code STATS}, and {@code external_paged_reducers = false}
     * ungrouped {@code STATS} including Parquet/ORC, which starts unbounded in Phase 1);</li>
     * <li>Shapes that sample in Phase 1 (truncated listing, returning {@code false} here) and list eagerly in Phase 2
     * (multi-node adaptive, brace/comma multi-prefix globs, or {@code external_paged_reducers = false} grouped
     * {@code STATS}/{@code SORT}).</li>
     * </ul>
     */
    static boolean shouldReuseCompleteListing(SplitDiscoveryContext handed) {
        return handed.resume() == null
            && isReducingPagedScan(handed)
            && handed.fileList() != null
            && handed.fileList().isResolved()
            && handed.fileList().isEmpty() == false
            && DatasetDiscovery.shared(handed.fileList()).schemaListingIsComplete();
    }

    @Nullable
    private Supplier<ThreadContext.StoredContext> restorableThreadContext() {
        if (storageRegistry == null || storageRegistry.threadContext() == null) {
            return null;
        }
        return storageRegistry.threadContext().newRestorableContext(true);
    }

    private SlotListingCoordinator buildPostWalkCoordinator(
        SplitDiscoveryContext handedContext,
        QueryListing listing,
        GlobExpander.WalkSurvivors discovery
    ) {
        if (GlobExpander.validateWalkSchema(
            discovery.prunedColumns(),
            discovery.columnFullTypes(),
            handedContext.partitionInfo()
        ) == false) {
            Releasables.close(discovery);
            throw new PagedListingUnsupported("walk shadow types differ from established partition schema");
        }
        List<GlobExpander.Slot> slots = new ArrayList<>(discovery.survivingDirs().size());
        for (StoragePath dir : discovery.survivingDirs()) {
            slots.add(new GlobExpander.Slot.Folder(dir, ""));
        }
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(listing.config()).compile();
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(listing.config());
        boolean reducing = isReducingPagedScan(handedContext);
        int concurrency = reducing ? splitDiscoveryConcurrency() : 1;
        boolean allowSpeculative = reducing && handedContext.allowSpeculativeLookAhead();
        Releasable slotTableReservation = null;
        SlotListingCoordinator coordinator;
        try {
            slotTableReservation = scanMemory(handedContext).reservePage((long) slots.size() * FileList.LISTING_BYTES_PER_ENTRY);
            coordinator = new SlotListingCoordinator(
                this,
                listing.pattern(),
                listing.storagePath().patternPrefix(),
                listing.storagePath().globPart(),
                true,
                listing.config(),
                handedContext.partitionInfo(),
                listing.narrowing(),
                partitionConfig,
                nameFilter,
                slots,
                slotTableReservation,
                new AtomicInteger(discovery.listedObjects()),
                concurrency,
                allowSpeculative,
                listing.folderRange(),
                discovery.prunedColumns(),
                discovery.columnFullTypes(),
                reducing == false
            );
        } catch (Exception e) {
            Releasables.close(slotTableReservation, discovery);
            throw e;
        }
        coordinator.primeSlotPage(discovery.probedDirIndex(), discovery.probedPage(), discovery.probedReservation());
        coordinator.primeSlotPage(discovery.secondProbedDirIndex(), discovery.secondProbedPage(), discovery.secondProbedReservation());
        return coordinator;
    }

    private SplitDiscoveryResult startPostWalkPagingSync(SplitDiscoveryContext handedContext) throws Exception {
        QueryListing listing = openQueryListing(handedContext, ListingExtents.UNBOUNDED, true);
        boolean reducing = isReducingPagedScan(handedContext);
        GlobExpander.WalkSurvivors discovery;
        GlobExpander.WalkSurvivors.WalkFallback fallback = new GlobExpander.WalkSurvivors.WalkFallback();
        boolean providerClosed = false;
        try {
            PartitionConfig partitionConfig = PartitionConfig.fromConfig(listing.config());
            discovery = GlobExpander.discoverSurvivors(
                listing.provider(),
                listing.storagePath().patternPrefix(),
                listing.storagePath().globPart(),
                ExclusionConfig.fromConfig(listing.config()).compile(),
                listing.narrowing(),
                partitionConfig,
                listing.folderRange(),
                listingService.maxListedObjects(),
                listingService.maxDiscoveredFiles(),
                listingService.maxDirectoryListings(),
                handedContext.isCancelled(),
                scanMemory(handedContext),
                reducing,
                fallback
            );
            if (discovery != null && discovery.flattenFallback()) {
                try {
                    return discoverAfterWalkSync(handedContext, listing, null);
                } finally {
                    StorageProviderCache.closeLease(listing.provider());
                    providerClosed = true;
                }
            }
            if ((discovery == null || discovery.survivingDirs().isEmpty()) && fallback.isComputed()) {
                Releasables.close(discovery);
                try {
                    return discoverAfterWalkSync(handedContext, listing, fallback);
                } finally {
                    StorageProviderCache.closeLease(listing.provider());
                    providerClosed = true;
                }
            }
        } finally {
            if (providerClosed == false) {
                StorageProviderCache.closeLease(listing.provider());
            }
        }
        if (discovery == null || discovery.survivingDirs().isEmpty()) {
            Releasables.close(discovery);
            throw new PagedListingUnsupported("post-walk discovery declined");
        }
        SlotListingCoordinator coordinator = buildPostWalkCoordinator(handedContext, listing, discovery);
        boolean keepOpen = false;
        try {
            PlainActionFuture<ListedPage> listedFuture = new PlainActionFuture<>();
            coordinator.nextPage(0, null, handedContext, EsExecutors.DIRECT_EXECUTOR_SERVICE, null, null, listedFuture);
            ListedPage listed = listedFuture.actionGet();
            SplitDiscoveryResult result = planListedPage(handedContext, listed);
            keepOpen = result != null && result.resume() != null;
            return result;
        } finally {
            if (keepOpen == false) {
                Releasables.close(coordinator);
            }
        }
    }

    private SplitDiscoveryResult discoverAfterWalkSync(
        SplitDiscoveryContext handedContext,
        QueryListing listing,
        @Nullable GlobExpander.WalkSurvivors.WalkFallback fallback
    ) throws Exception {
        ListingExtents extents = listingExtentsForTheDemand(handedContext);
        FileList listed = fallback != null
            ? GlobExpander.finishWalkFallback(
                listing.pattern(),
                listing.provider(),
                listing.narrowing(),
                listing.config(),
                listing.storagePath(),
                listingService.maxDiscoveredFiles(),
                listingService.maxGlobExpansion(),
                listingService.maxListedObjects(),
                extents,
                scanMemory(handedContext),
                handedContext.isCancelled(),
                listing.folderRange(),
                fallback
            )
            : GlobExpander.expandFlatAndCompact(
                listing.pattern(),
                listing.provider(),
                listing.narrowing(),
                listing.config(),
                listing.storagePath(),
                listingService.maxDiscoveredFiles(),
                listingService.maxGlobExpansion(),
                listingService.maxListedObjects(),
                extents,
                scanMemory(handedContext),
                handedContext.isCancelled(),
                listing.folderRange()
            );
        SplitDiscoveryContext eagerCtx = reboundOverListed(handedContext.withPagedListing(false), listed);
        PlainActionFuture<Attempt> future = new PlainActionFuture<>();
        planSplitsAsync(eagerCtx, EsExecutors.DIRECT_EXECUTOR_SERVICE, future);
        Attempt attempt = future.actionGet();
        if (attempt.listingStoppedShort() == false || attempt.coveredTheDemand()) {
            return attempt.result();
        }
        throwIfCancelled(handedContext);
        LOGGER.debug(
            () -> Strings.format(
                "a prefix of [%s] did not cover the query's demand of %d rows; listing the whole dataset",
                handedContext.metadata() == null ? "?" : handedContext.metadata().location(),
                handedContext.rowLimit()
            )
        );
        return discoverSplitsOver(handedContext.withPagedListing(false), ListingExtents.UNBOUNDED, false).result();
    }

    private void discoverAfterWalkAsync(
        SplitDiscoveryContext handedContext,
        QueryListing listing,
        @Nullable GlobExpander.WalkSurvivors.WalkFallback fallback,
        Executor walkExecutor,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        ListingExtents extents = listingExtentsForTheDemand(handedContext);
        ActionListener<FileList> completing = ActionListener.notifyOnce(new ActionListener<>() {
            @Override
            public void onResponse(FileList listed) {
                StorageProviderCache.closeLease(listing.provider());
                try {
                    SplitDiscoveryContext eagerCtx = reboundOverListed(handedContext.withPagedListing(false), listed);
                    planSplitsAsync(eagerCtx, requestedExecutor, new ActionListener<>() {
                        @Override
                        public void onResponse(Attempt attempt) {
                            if (attempt.listingStoppedShort() == false || attempt.coveredTheDemand()) {
                                listener.onResponse(attempt.result());
                                return;
                            }
                            try {
                                throwIfCancelled(handedContext);
                            } catch (Exception e) {
                                handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
                                return;
                            }
                            LOGGER.debug(
                                () -> Strings.format(
                                    "a prefix of [%s] did not cover the query's demand of %d rows; listing the whole dataset",
                                    handedContext.metadata() == null ? "?" : handedContext.metadata().location(),
                                    handedContext.rowLimit()
                                )
                            );
                            attemptAsync(
                                handedContext.withPagedListing(false),
                                ListingExtents.UNBOUNDED,
                                false,
                                requestedExecutor,
                                new ActionListener<>() {
                                    @Override
                                    public void onResponse(Attempt unbounded) {
                                        listener.onResponse(unbounded.result());
                                    }

                                    @Override
                                    public void onFailure(Exception e) {
                                        handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
                                    }
                                }
                            );
                        }

                        @Override
                        public void onFailure(Exception e) {
                            handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
                        }
                    });
                } catch (Exception e) {
                    handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
                }
            }

            @Override
            public void onFailure(Exception e) {
                StorageProviderCache.closeLease(listing.provider());
                handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
            }
        });
        try {
            if (fallback != null) {
                GlobExpander.finishWalkFallbackAsync(
                    listing.pattern(),
                    listing.provider(),
                    listing.narrowing(),
                    listing.config(),
                    listing.storagePath(),
                    listingService.maxDiscoveredFiles(),
                    listingService.maxGlobExpansion(),
                    listingService.maxListedObjects(),
                    extents,
                    scanMemory(handedContext),
                    handedContext.isCancelled(),
                    listing.folderRange(),
                    fallback,
                    walkExecutor,
                    completing
                );
            } else {
                GlobExpander.expandFlatAndCompactAsync(
                    listing.pattern(),
                    listing.provider(),
                    listing.narrowing(),
                    listing.config(),
                    listing.storagePath(),
                    listingService.maxDiscoveredFiles(),
                    listingService.maxGlobExpansion(),
                    listingService.maxListedObjects(),
                    extents,
                    scanMemory(handedContext),
                    handedContext.isCancelled(),
                    listing.folderRange(),
                    walkExecutor,
                    completing
                );
            }
        } catch (Exception e) {
            completing.onFailure(e);
        }
    }

    private void startPostWalkPagingAsync(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        @Nullable Supplier<ThreadContext.StoredContext> restorable,
        @Nullable ExternalPlanningIo planningIo,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        QueryListing listing;
        try {
            listing = openQueryListing(handedContext, ListingExtents.UNBOUNDED, true);
        } catch (Exception e) {
            handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
            return;
        }
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(listing.config());
        boolean reducing = isReducingPagedScan(handedContext);
        int walkConcurrency = reducing ? splitDiscoveryConcurrency() : 1;
        GlobExpander.WalkSurvivors.WalkFallback fallback = new GlobExpander.WalkSurvivors.WalkFallback();
        Executor walkExecutor = ExternalIoExecutors.preserving(
            ExternalIoExecutors.restoring(discoveryFanOutExecutor(requestedExecutor), restorable, handedContext.isCancelled()),
            command -> {
                try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                    command.run();
                }
            }
        );
        try {
            GlobExpander.discoverSurvivorsAsync(
                listing.provider(),
                listing.storagePath().patternPrefix(),
                listing.storagePath().globPart(),
                ExclusionConfig.fromConfig(listing.config()).compile(),
                listing.narrowing(),
                partitionConfig,
                listing.folderRange(),
                listingService.maxListedObjects(),
                listingService.maxDiscoveredFiles(),
                listingService.maxDirectoryListings(),
                handedContext.isCancelled(),
                scanMemory(handedContext),
                reducing,
                walkConcurrency,
                walkExecutor,
                fallback,
                new ActionListener<>() {
                    @Override
                    public void onResponse(GlobExpander.WalkSurvivors discovery) {
                        if (discovery != null && discovery.flattenFallback()) {
                            discoverAfterWalkAsync(handedContext, listing, null, walkExecutor, requestedExecutor, listener);
                            return;
                        }
                        if (discovery == null || discovery.survivingDirs().isEmpty()) {
                            Releasables.close(discovery);
                            if (fallback.isComputed()) {
                                discoverAfterWalkAsync(handedContext, listing, fallback, walkExecutor, requestedExecutor, listener);
                                return;
                            }
                            StorageProviderCache.closeLease(listing.provider());
                            handlePagedFailureAsync(
                                handedContext,
                                requestedExecutor,
                                new PagedListingUnsupported("post-walk discovery declined"),
                                listener
                            );
                            return;
                        }
                        StorageProviderCache.closeLease(listing.provider());
                        if (handedContext.isCancelled().getAsBoolean()) {
                            Releasables.close(discovery);
                            listener.onFailure(new TaskCancelledException("listing cancelled"));
                            return;
                        }
                        SlotListingCoordinator coordinator;
                        try {
                            coordinator = buildPostWalkCoordinator(handedContext, listing, discovery);
                        } catch (Exception e) {
                            handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
                            return;
                        }
                        dispatchCoordinatorPageOne(coordinator, handedContext, requestedExecutor, restorable, planningIo, listener);
                    }

                    @Override
                    public void onFailure(Exception e) {
                        StorageProviderCache.closeLease(listing.provider());
                        handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
                    }
                }
            );
        } catch (Exception e) {
            StorageProviderCache.closeLease(listing.provider());
            handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
        }
    }

    private void startPagedOrFanOut(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        @Nullable Supplier<ThreadContext.StoredContext> restorable,
        @Nullable ExternalPlanningIo planningIo,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        String pattern = handedContext.metadata().location();
        Map<String, Object> config = handedContext.config();
        PartitionConfig partitionConfig = PartitionConfig.fromConfig(config);
        List<PartitionFilterHintExtractor.PartitionFilterHint> hints = listingHintsForQuery(
            handedContext.filterHints(),
            handedContext.metadataColumnNames(),
            handedContext.partitionInfo() == null ? Set.of() : handedContext.partitionInfo().partitionColumns().keySet(),
            PartitionSpec.fromConfig(config)
        );
        String listPattern = GlobExpander.effectivePattern(pattern, hints, partitionConfig);
        StoragePath storagePath = StoragePath.of(listPattern);
        String glob = storagePath.globPart();
        if (GlobExpander.needsRecursiveListing(glob) == false) {
            runSinglePrefixPageOne(handedContext, requestedExecutor, listener);
            return;
        }
        StorageProvider provider = openProviderForPaging(pattern, config);
        if (provider == null) {
            discoverSplitsAsyncOnce(handedContext.withPagedListing(false), requestedExecutor, false, listener);
            return;
        }
        AtomicInteger sharedListedCount = new AtomicInteger();
        List<GlobExpander.Slot> slots;
        try {
            if (provider.listsInKeyOrder() == false) {
                slots = null;
            } else {
                slots = GlobExpander.buildFanOutSlots(
                    provider,
                    storagePath.patternPrefix(),
                    glob,
                    listingService.maxListedObjects(),
                    sharedListedCount
                );
            }
        } catch (Exception e) {
            handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
            return;
        } finally {
            StorageProviderCache.closeLease(provider);
        }
        if (slots == null || hasFolderSlot(slots) == false) {
            runSinglePrefixPageOne(handedContext, requestedExecutor, listener);
            return;
        }
        PartitionSortKey partitionSortKey = null;
        TemplatePartitionDetector.WalkLayout templateLayout = null;
        PartitionMetadata handedPartitionInfo = handedContext.partitionInfo();
        if (handedContext.partitionSortKey() != null && partitionConfig.strategy() != PartitionConfig.Strategy.NONE) {
            boolean expectTemplate = partitionConfig.strategy() == PartitionConfig.Strategy.TEMPLATE
                || (partitionConfig.strategy() == PartitionConfig.Strategy.AUTO
                    && handedPartitionInfo != null
                    && handedPartitionInfo.templateDepth() >= 0);
            TemplatePartitionDetector.WalkLayout candidateLayout = HivePartitionFolderOrder.resolveTemplateLayout(
                partitionConfig,
                handedPartitionInfo,
                storagePath.patternPrefix(),
                glob
            );
            if (expectTemplate == false || candidateLayout != null) {
                PartitionSortKey candidateKey = handedContext.partitionSortKey();
                List<PartitionSortKey> hierarchy = candidateKey.hierarchy();
                int startLevel = 0;
                if (hierarchy.size() > 1) {
                    for (GlobExpander.Slot slot : slots) {
                        if (slot instanceof GlobExpander.Slot.Folder firstFolder) {
                            startLevel = HivePartitionFolderOrder.levelIndex(
                                firstFolder,
                                hierarchy,
                                partitionConfig.declaredTypes(),
                                candidateLayout
                            );
                            break;
                        }
                    }
                    if (startLevel > 0) {
                        List<PartitionSortKey> sub = hierarchy.subList(startLevel, hierarchy.size());
                        candidateKey = new PartitionSortKey(
                            sub.getFirst().columnName(),
                            sub.getFirst().dataType(),
                            sub.getFirst().ascending(),
                            sub.getFirst().nullsFirst(),
                            sub.subList(1, sub.size()),
                            candidateKey.holdEligible(),
                            candidateKey.holdLimit()
                        );
                    }
                }
                if (startLevel >= 0) {
                    List<GlobExpander.Slot> sorted = HivePartitionFolderOrder.trySortSlots(
                        slots,
                        candidateKey,
                        partitionConfig.declaredTypes(),
                        candidateLayout
                    );
                    if (sorted != null) {
                        slots = sorted;
                        partitionSortKey = candidateKey;
                        templateLayout = candidateLayout;
                    }
                }
            }
        }
        ExclusionConfig.NameFilter nameFilter = ExclusionConfig.fromConfig(config).compile();
        // Speculative page-1 hold is disabled in production because delaying sibling LIST waves
        // outweighs its savings today. Revisit once listing/metadata caching lands, since cached
        // listings may make the hold unnecessary or cheap.
        boolean holdSpeculativeForPageOne = false;
        Releasable slotTableReservation = scanMemory(handedContext).reservePage((long) slots.size() * FileList.LISTING_BYTES_PER_ENTRY);
        SlotListingCoordinator coordinator;
        try {
            coordinator = new SlotListingCoordinator(
                this,
                pattern,
                storagePath.patternPrefix(),
                glob,
                config,
                handedContext.partitionInfo(),
                hints.isEmpty() ? null : hints,
                partitionConfig,
                nameFilter,
                slots,
                slotTableReservation,
                sharedListedCount,
                splitDiscoveryConcurrency(),
                handedContext.allowSpeculativeLookAhead(),
                partitionSortKey,
                templateLayout,
                holdSpeculativeForPageOne
            );
        } catch (Exception e) {
            Releasables.close(slotTableReservation);
            listener.onFailure(e);
            return;
        }
        dispatchCoordinatorPageOne(coordinator, handedContext, requestedExecutor, restorable, planningIo, listener);
    }

    private void dispatchCoordinatorPageOne(
        SlotListingCoordinator coordinator,
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        @Nullable Supplier<ThreadContext.StoredContext> restorable,
        @Nullable ExternalPlanningIo planningIo,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        ActionListener<ListedPage> listedListener = new ActionListener<>() {
            private final AtomicBoolean settled = new AtomicBoolean();

            @Override
            public void onResponse(ListedPage listed) {
                boolean eof = listed.nextResume() == null;
                try {
                    planListedPageAsync(handedContext, listed, requestedExecutor, new ActionListener<>() {
                        @Override
                        public void onResponse(SplitDiscoveryResult result) {
                            if (eof == false) {
                                // Gate B: release the page-1 speculative hold immediately before returning splits
                                // whenever planned page-1 splits cannot prove >= limit surviving non-overlapping rows.
                                PartitionSortKey activeKey = coordinator.partitionSortKey;
                                if (activeKey != null
                                    && coordinator.holdSpeculativeForPageOne
                                    && hasSufficientPageOneRows(result.splits(), activeKey.holdLimit()) == false) {
                                    coordinator.releasePageOneHold();
                                }
                                if (settled.compareAndSet(false, true)) {
                                    listener.onResponse(result);
                                }
                                return;
                            }
                            try {
                                Releasables.close(coordinator);
                            } catch (Throwable closeErr) {
                                if (result != null) {
                                    closeSuppressing(
                                        closeErr,
                                        result.planningReservation(),
                                        result.resume() != null ? result.resume().fanOut() : null
                                    );
                                }
                                if (settled.compareAndSet(false, true)) {
                                    closeAndFail(listener, closeErr);
                                } else if (closeErr instanceof Error err) {
                                    throw err;
                                }
                                return;
                            }
                            if (settled.compareAndSet(false, true)) {
                                listener.onResponse(result);
                            }
                        }

                        @Override
                        public void onFailure(Exception e) {
                            onFailureCleanup(e);
                        }
                    });
                } catch (Throwable t) {
                    if (settled.get() == false) {
                        onFailureCleanup(t);
                    } else if (t instanceof Error err) {
                        throw err;
                    }
                }
            }

            @Override
            public void onFailure(Exception e) {
                onFailureCleanup(e);
            }

            private void onFailureCleanup(Throwable t) {
                Error fatalClose = null;
                try {
                    Releasables.close(coordinator);
                } catch (Error closeErr) {
                    fatalClose = closeErr;
                } catch (Throwable closeErr) {
                    if (t != closeErr) {
                        t.addSuppressed(closeErr);
                    }
                }
                Exception err = t instanceof Exception e ? e : new RuntimeException(t);
                if (fatalClose != null) {
                    if (settled.compareAndSet(false, true)) {
                        try {
                            listener.onFailure(err);
                        } catch (Throwable listenerErr) {
                            fatalClose.addSuppressed(listenerErr);
                        }
                    }
                    if (t instanceof Error primaryErr && primaryErr != fatalClose) {
                        primaryErr.addSuppressed(fatalClose);
                        throw primaryErr;
                    }
                    throw fatalClose;
                }
                if (settled.compareAndSet(false, true)) {
                    handlePagedFailureAsync(handedContext, requestedExecutor, err, listener);
                }
                if (t instanceof Error e) {
                    throw e;
                }
            }
        };
        coordinator.nextPage(0, null, handedContext, requestedExecutor, restorable, planningIo, listedListener);
    }

    /**
     * Runs {@code body} on {@code executor} while holding {@code listingReservation}. Before {@code claimLease}
     * runs, this helper owns {@code listingReservation} and releases it before failing {@code listener}; once
     * {@code body} invokes {@code claimLease.run()}, ownership transfers to the downstream planner.
     */
    static <T> void runWithListingLease(
        Executor executor,
        Supplier<ThreadContext.StoredContext> restorable,
        BooleanSupplier cancelled,
        @Nullable ExternalPlanningIo planningIo,
        @Nullable Releasable listingReservation,
        ActionListener<T> listener,
        CheckedConsumer<Runnable, Exception> body
    ) {
        AtomicReference<Releasable> leaseRef = new AtomicReference<>(listingReservation);
        try {
            Executor restoring = ExternalIoExecutors.restoring(executor, restorable, cancelled);
            restoring.execute(new AbstractRunnable() {
                @Override
                protected void doRun() throws Exception {
                    if (cancelled.getAsBoolean()) {
                        throw new TaskCancelledException("cancelled");
                    }
                    try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                        body.accept(() -> leaseRef.set(null));
                    }
                }

                @Override
                public void onFailure(Exception e) {
                    releaseAndFail(leaseRef, listener, e);
                }
            });
        } catch (Exception e) {
            releaseAndFail(leaseRef, listener, e);
        }
    }

    private static <T> void releaseAndFail(AtomicReference<Releasable> leaseRef, ActionListener<T> listener, Exception e) {
        Releasable lease = leaseRef.getAndSet(null);
        Error fatal = null;
        try {
            if (lease != null) {
                lease.close();
            }
        } catch (Throwable closeErr) {
            if (closeErr instanceof Error err) {
                fatal = err;
            }
            if (e != closeErr) {
                e.addSuppressed(closeErr);
            }
        } finally {
            listener.onFailure(e);
        }
        if (fatal != null) {
            throw fatal;
        }
    }

    private void runSinglePrefixPageOne(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        try {
            planListedPageAsync(
                handedContext,
                listListingPage(handedContext),
                requestedExecutor,
                ActionListener.wrap(listener::onResponse, e -> handlePagedFailureAsync(handedContext, requestedExecutor, e, listener))
            );
        } catch (Exception e) {
            handlePagedFailureAsync(handedContext, requestedExecutor, e, listener);
        }
    }

    private void handlePagedFailureAsync(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        Exception e,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        ActionListener.run(listener, l -> {
            switch (pagedFallbackFor(handedContext, e)) {
                case EAGER -> {
                    LOGGER.debug("paged listing declined: {}, using eager listing", e.getMessage());
                    discoverSplitsAsyncOnce(handedContext.withPagedListing(false), requestedExecutor, false, l);
                }
                case EAGER_LISTED_CAP -> {
                    LOGGER.debug("paged listing declined: {}, using bounded eager listing", e.getMessage());
                    discoverSplitsAsyncOnce(
                        handedContext.withPagedListing(false),
                        requestedExecutor,
                        false,
                        cappedAtListedObjects(listingExtentsForTheDemand(handedContext)),
                        l
                    );
                }
                case RELIST_EAGER -> {
                    logAndInvalidateStaleListing(handedContext, "paged split discovery");
                    discoverSplitsAsyncOnce(handedContext.withPagedListing(false), requestedExecutor, true, l);
                }
                case NONE -> l.onFailure(e);
            }
        });
    }

    @Nullable
    private StorageProvider openProviderForPaging(String pattern, Map<String, Object> config) {
        if (pattern == null || storageRegistry == null) {
            return null;
        }
        Configured<StorageProvider> resolved = storageRegistry.createProviderTrackingConsumedKeys(
            StoragePath.of(pattern).scheme(),
            settings,
            config
        );
        return resolved.value();
    }

    private static boolean hasFolderSlot(List<GlobExpander.Slot> slots) {
        for (GlobExpander.Slot slot : slots) {
            if (slot instanceof GlobExpander.Slot.Folder) {
                return true;
            }
        }
        return false;
    }

    void listListingPageAsync(
        SplitDiscoveryContext handedContext,
        int residentUnclaimed,
        Executor io,
        @Nullable Supplier<ThreadContext.StoredContext> restorable,
        @Nullable ExternalPlanningIo planningIo,
        ActionListener<ListedPage> listener
    ) {
        ListingResume resume = handedContext.resume();
        if (resume != null && resume.fanOut() instanceof SlotListingCoordinator coordinator) {
            coordinator.nextPage(resume.slotIndex(), resume.token(), handedContext, io, restorable, planningIo, listener);
            return;
        }
        if (resume != null && resume.fanOut() instanceof CachedListingPager pager) {
            ActionListener.run(listener, l -> l.onResponse(pager.nextListedPage(handedContext, residentUnclaimed)));
            return;
        }
        ActionListener.run(listener, l -> l.onResponse(listListingPage(handedContext, residentUnclaimed)));
    }

    private void discoverSplitsAsyncOnce(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        boolean forceRelist,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        discoverSplitsAsyncOnce(handedContext, requestedExecutor, forceRelist, listingExtentsForTheDemand(handedContext), listener);
    }

    private void discoverSplitsAsyncOnce(
        SplitDiscoveryContext handedContext,
        Executor requestedExecutor,
        boolean forceRelist,
        ListingExtents extents,
        ActionListener<SplitDiscoveryResult> listener
    ) {
        if (forceRelist == false && DatasetDiscovery.shared(handedContext.fileList()).schemaListingIsComplete()) {
            // The listing is the query's file set already: nothing to discover, so nothing leaves this thread that
            // did not leave it before. Taking the same decision as the sync path through the same helper below is
            // what keeps the two entry points on one rule; this branch only decides which thread asks.
            planSplitsAsync(handedContext, requestedExecutor, listener.map(Attempt::result));
            return;
        }
        // Otherwise the file set is a walk of the object store, and this method's contract is that the calling thread
        // waits for no such thing. The same bounded first attempt and the same retry as discoverSplits: this is the
        // path production takes, so a rule that only the sync path applied would be a rule production never runs.
        attemptAsync(handedContext, extents, forceRelist, requestedExecutor, listener.delegateFailureAndWrap((l, attempt) -> {
            if (attempt.listingStoppedShort() == false || attempt.coveredTheDemand()) {
                l.onResponse(attempt.result());
                return;
            }
            // See discoverSplits, including why cancellation is checked before committing to a second listing.
            throwIfCancelled(handedContext);
            LOGGER.debug(
                () -> Strings.format(
                    "a prefix of [%s] did not cover the query's demand of %d rows; listing the whole dataset",
                    handedContext.metadata() == null ? "?" : handedContext.metadata().location(),
                    handedContext.rowLimit()
                )
            );
            attemptAsync(handedContext, ListingExtents.UNBOUNDED, forceRelist, requestedExecutor, l.map(Attempt::result));
        }));
    }

    /**
     * One async pass: hop off the calling thread, list under {@code extents} without joining, then plan
     * over what was listed. The hop stays: {@code ComputeService.startSplitDiscovery} invokes
     * {@link #discoverSplitsAsync} on {@code SEARCH} with {@code esql_external_io} as the requested
     * executor, and slot {@code listChildren} must not run on {@code SEARCH}. The hop is only to start
     * the listing; {@link #overTheQuerysFileSetAsync} is listener-style and must not block the fan-out
     * pool.
     */
    private void attemptAsync(
        SplitDiscoveryContext handedContext,
        ListingExtents extents,
        boolean forceRelist,
        Executor requestedExecutor,
        ActionListener<Attempt> listener
    ) {
        discoveryFanOutExecutor(requestedExecutor).execute(
            ActionRunnable.wrap(
                listener,
                attempted -> overTheQuerysFileSetAsync(
                    handedContext,
                    extents,
                    forceRelist,
                    requestedExecutor,
                    attempted.delegateFailureAndWrap((planned, context) -> planSplitsAsync(context, requestedExecutor, planned))
                )
            )
        );
    }

    /**
     * Drops every cached listing of the dataset this discovery is reading, so a retry lists the store rather than
     * the stale set. No-op when this provider has no cache, which is what unit tests that list live want. Identity
     * is the same one {@link #listForQuery} cached under, so another endpoint that shares the bucket name keeps
     * its listings.
     */
    private void invalidateListingsFor(SplitDiscoveryContext context) {
        ExternalSourceCacheService cache = listingService.cacheService();
        if (cache == null || cache.isEnabled() == false) {
            return;
        }
        String pattern = context.metadata() == null ? null : context.metadata().location();
        if (pattern == null || pattern.isEmpty()) {
            return;
        }
        StoragePath location = StoragePath.of(GlobExpander.normalizeFolders(pattern, context.config()));
        String storageIdentity = "";
        if (storageRegistry != null) {
            Configured<StorageProvider> resolved = storageRegistry.createProviderTrackingConsumedKeys(
                location.scheme(),
                settings,
                context.config()
            );
            try {
                storageIdentity = resolved.identity();
            } finally {
                StorageProviderCache.closeLease(resolved.value());
            }
        }
        cache.invalidateListingsAt(location, storageIdentity);
    }

    private static boolean shouldRelistStaleObject(SplitDiscoveryContext context, Exception e) {
        if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) != null) {
            return false;
        }
        if (context.isCancelled().getAsBoolean()) {
            return false;
        }
        return ExternalException.isStaleCachedObject(e);
    }

    /**
     * Whether the planned files hold at least the rows the query asked for, by the budget's own arithmetic replayed
     * over what was planned. Replayed rather than read off the budget that stopped the scan, because on the async path
     * that budget lives inside the gather and never reaches here; the same {@link RowBudget} rules - including every
     * way it fails closed - decide both, so the two cannot disagree about what counts.
     */
    private boolean coversTheDemand(SplitDiscoveryContext context, List<PlanResult> planResults) {
        FileList fileList = context.fileList();
        RowBudget replay = RowBudget.of(
            context,
            fileList.fileCount() > 0 ? resolveConfiguredReader(fileList.path(0), context.config()) : null
        );
        for (PlanResult planned : planResults) {
            replay.account(planned);
        }
        return replay.satisfied();
    }

    /** Phase-1 filtering and the Phase-2 fan-out, over a context whose file set is the query's own. */
    private void planSplitsAsync(SplitDiscoveryContext context, Executor requestedExecutor, ActionListener<Attempt> listener) {
        planSplitsAsync(context, requestedExecutor, null, listener);
    }

    private void planSplitsAsync(
        SplitDiscoveryContext context,
        Executor requestedExecutor,
        @Nullable WarmingGate warmingGate,
        ActionListener<Attempt> listener
    ) {
        final FileList fileList = context.fileList();

        Map<String, Object> config = context.config();
        final long requestedStrideBytes;
        final int maxSplitProbes;
        final long probeWindowBytes;
        try {
            requestedStrideBytes = resolveTargetSplitSize(config);
            maxSplitProbes = resolveMaxSplitProbes(config);
            probeWindowBytes = resolveSplitProbeWindow(config);
            validateProbeBudget(probeWindowBytes, maxSplitProbes);
        } catch (Exception e) {
            listener.onFailure(e);
            return;
        }

        StorageProvider sharedProvider = null;
        boolean asyncStarted = false;
        ActionListener<Attempt> onceListener = ActionListener.notifyOnce(listener);
        try {
            sharedProvider = hoistSharedProvider(fileList, config);
            throwIfCancelled(context);
            SurvivorBatch batch = buildSurvivors(context, requestedStrideBytes);
            if (batch.size() == 0) {
                boolean exhaustivelyPruned = fileList.fileCount() > 0 && batch.certifiedSkips() == fileList.fileCount();
                // No rows were planned, so a demand above zero was not covered; see the sync path's same exit.
                onceListener.onResponse(
                    new Attempt(
                        resultOver(context, List.of(), exhaustivelyPruned, 0L, discoveryWarnings.get(), 0),
                        fileList.isTruncated(),
                        false
                    )
                );
                return;
            }

            final StorageProvider hoistedProvider = sharedProvider;
            final BooleanSupplier isCancelled = context.isCancelled();
            final long strideBytes = strideBoundedByProbeBudget(requestedStrideBytes, batch.probedFileBytes(), maxSplitProbes);
            warnIfStrideWidened(requestedStrideBytes, strideBytes, maxSplitProbes, batch.probedFileBytes());
            splitDiscoveryCpuNanos.set(0L);
            splitDiscoveryProbes.set(0);
            demandTruncatedFiles.clear();
            Executor fanOut = recordingDiscoveryCpu(withStorageRetryCancellation(discoveryFanOutExecutor(requestedExecutor), isCancelled));
            ActionListener<Attempt> completion = ActionListener.notifyOnce(
                ActionListener.runAfter(onceListener, () -> StorageProviderCache.closeLease(hoistedProvider))
            );
            gatherSkippingCachedFooters(
                batch,
                hoistedProvider,
                strideBytes,
                isCancelled,
                fanOut,
                warmingGate,
                ActionListener.<List<PlanResult>>wrap(planResults -> {
                    List<PlanResult> planned = new ArrayList<>(planResults);
                    int remainingCuts;
                    try {
                        remainingCuts = remainingDemandCuts(context, planned);
                        remainingCuts = walkDeferredQuoted(planned, remainingCuts, isCancelled);
                    } catch (Throwable t) {
                        completion.onFailure(
                            t instanceof Exception e
                                ? ExternalFailures.surface(e, "Failed to discover splits")
                                : new ElasticsearchException("Failed to discover splits", t)
                        );
                        if (t instanceof Error err) {
                            throw err;
                        }
                        return;
                    }
                    probeDeferredBoundariesAsync(
                        planned,
                        probeWindowBytes,
                        isCancelled,
                        fanOut,
                        remainingCuts,
                        ActionListener.wrap(probedOutcomes -> {
                            try {
                                if (isCancelled.getAsBoolean()) {
                                    completion.onFailure(new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE));
                                    return;
                                }
                                List<ExternalSplit> splits = splitsFromPlanResults(planned, probedOutcomes);
                                completion.onResponse(
                                    new Attempt(
                                        resultOver(
                                            context,
                                            splits,
                                            exhaustivelyPrunedAfterPlanning(fileList, splits),
                                            splitDiscoveryCpuNanos.get(),
                                            discoveryWarnings.get(),
                                            splitDiscoveryProbes.get()
                                        ),
                                        fileList.isTruncated(),
                                        coversTheDemand(context, planned)
                                    )
                                );
                            } catch (Throwable t) {
                                completion.onFailure(
                                    t instanceof Exception e
                                        ? ExternalFailures.surface(e, "Failed to discover splits")
                                        : new ElasticsearchException("Failed to discover splits", t)
                                );
                                if (t instanceof Error err) {
                                    throw err;
                                }
                            }
                        }, e -> completion.onFailure(ExternalFailures.surface(e, "Failed to discover splits")))
                    );
                }, e -> completion.onFailure(ExternalFailures.surface(e, "Failed to discover splits")))
            );
            asyncStarted = true;
        } catch (Throwable t) {
            onceListener.onFailure(t instanceof Exception e ? e : new ElasticsearchException("Failed to discover splits", t));
            if (t instanceof Error err) {
                throw err;
            }
        } finally {
            if (asyncStarted == false) {
                StorageProviderCache.closeLease(sharedProvider);
            }
        }
    }

    private StorageProvider hoistSharedProvider(FileList fileList, Map<String, Object> config) {
        if (config != null && config.isEmpty() == false && storageRegistry != null && fileList.fileCount() > 0) {
            return storageRegistry.createProvider(fileList.path(0).scheme(), settings, config);
        }
        return null;
    }

    /**
     * Phase-1 survivors: file-list indices and one frozen partition map each. Shared query state
     * stays on the batch. {@link FileTask} shells are built later, only for a slot that is planning.
     */
    private record SurvivorBatch(
        int[] fileIndices,
        List<Map<String, Object>> partitionValues,
        int certifiedSkips,
        long probedFileBytes,
        SplitDiscoveryContext context,
        Map<String, DataType> reconciledTypes,
        // Columns the query has as unsupported, and each file schema with them so, shared by the files that have it.
        Set<String> unsupportedColumns,
        Map<ExternalSchema, ExternalSchema> readSchemas,
        Map<ColumnMapping, ColumnMapping> mappingCache,
        boolean anchorPinnedFirstFileWins,
        ExternalSchema fileBackedQuerySchema,
        // Data-column conjuncts only. Partition / _file.* / metadata stay out: footer stats treat an
        // absent column as all-null, which would drop files that match on a path-derived value.
        List<Expression> statsFilter
    ) {
        int size() {
            return fileIndices.length;
        }
    }

    /**
     * Per-file stamp used to emit a cache-hit split without allocating a {@link FileTask}.
     */
    private record ResolvedFile(
        StoragePath filePath,
        long fileLength,
        @Nullable String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<DatasetField> readSchema,
        @Nullable Map<String, DataType> reconciledTypes,
        int maxRecordBytes,
        DeclaredReadSpec declaredReadSpec,
        @Nullable Map<String, DataType> inferredFileTypes,
        @Nullable SourceStatistics statistics,
        @Nullable Map<String, Object> foldedSourceMetadata,
        boolean unknownNativeTypes,
        TransportVersion minTransportVersion
    ) {
        private FileTask toTask() {
            return new FileTask(
                filePath,
                fileLength,
                format,
                config,
                partitionValues,
                columnMapping,
                readSchema,
                reconciledTypes,
                maxRecordBytes,
                declaredReadSpec,
                inferredFileTypes,
                statistics,
                foldedSourceMetadata,
                unknownNativeTypes,
                minTransportVersion
            );
        }
    }

    /**
     * Phase 1: sequential in-memory filter. No object-store IO. The filter loop reuses one scratch map
     * (hive values copied by reference, {@code _file.*} written in place) so a bound filter can see the
     * listing keys it names. Path, name, and directory are written only when such a filter reads them.
     * The map stored on the survivor is never that scratch and never keeps those three keys: files in one
     * directory share one unmodifiable tuple of directory-constant keys, and per-file keys sit on a
     * {@link LayeredPartitionMap}. No {@link FileTask}.
     */
    private SurvivorBatch buildSurvivors(SplitDiscoveryContext context, long requestedStrideBytes) {
        List<Expression> hivePruningHints = context.fileList().fileCount() == 0 ? List.of() : eligibleHivePruningHints(context);
        FileList fileList = context.fileList();
        PartitionMetadata partitionInfo = context.partitionInfo();
        Map<String, Object> config = context.config();
        List<Expression> filterHints = context.filterHints();
        ExternalSchema fileBackedQuerySchema = stripPartitionColumns(context.querySchema(), partitionInfo);
        Map<StoragePath, SchemaReconciliation.FileSchemaInfo> schemaInfo = context.schemaMap();
        Map<ColumnMapping, ColumnMapping> mappingCache = new ConcurrentHashMap<>();
        ExternalSchema unifiedSchema = context.unifiedSchema();
        boolean anchorPinnedFirstFileWins = ExternalSourceResolver.isAnchorPinnedFirstFileWins(
            fileList.originalPattern(),
            config,
            context.declaredReadSpec()
        );
        Set<String> metadataColumnNames = context.metadataColumnNames();
        Set<String> retainedPartitionKeys = context.retainedPartitionKeys();
        PartitionSpec spec = PartitionSpec.fromConfig(config);
        PartitionValueLayout layout = PartitionValueLayout.of(retainedPartitionKeys, partitionInfo);

        int fileCount = fileList.fileCount();
        int certifiedSkips = 0;
        long probedFileBytes = 0;
        int[] fileIndices = new int[fileCount];
        ArrayList<Map<String, Object>> partitionValues = new ArrayList<>(fileCount);
        // Survivor maps never store path, name, or directory. A bound filter still reads them from the
        // scratch. Directory BytesRefs are interned for that scan only, one per parent, and die with this
        // method. Full path URIs are never interned.
        boolean knownProjectionWithoutFilter = retainedPartitionKeys != null && filterHints.isEmpty() && hivePruningHints.isEmpty();
        Map<String, Integer> hiveColumnIndex = hiveColumnIndex(partitionInfo);
        Map<String, Map<String, Object>> directoryTuples = new HashMap<>();
        LinkedHashMap<String, Object> scratch = new LinkedHashMap<>();
        int survivors = 0;
        // Unified schema is query-wide. One unmodifiable map is shared by every file; the
        // concurrent split path only reads it.
        Map<String, DataType> reconciledTypes = unifiedSchema == null ? null : Map.copyOf(attributesToTypeMap(unifiedSchema.attributes()));
        // Hive / _file.* listing values live in the temporary map the filter reads. Copy and strip
        // unbound _file.* (or overlay engine per-file constants) only when a hint names one of those keys.
        boolean overlayPerFileConstants = referencedNames(
            filterHints,
            namesInBoth(metadataColumnNames, ExternalMetadataColumns.PER_FILE_CONSTANT_NAMES)
        ).isEmpty() == false;
        Set<String> unboundFileMetadataNames = Set.of();
        if (filterHints.isEmpty() == false) {
            unboundFileMetadataNames = new LinkedHashSet<>();
            for (String name : FileMetadataColumns.NAMES) {
                if (metadataColumnNames.contains(name) == false) {
                    unboundFileMetadataNames.add(name);
                }
            }
        }
        boolean copyFilterValues = overlayPerFileConstants || referencedNames(filterHints, unboundFileMetadataNames).isEmpty() == false;
        // Only the location names a bound filter actually reads. A hive-only filter, or a name-only
        // filter, does not allocate the other location strings.
        Set<String> locationToWrite = referencedNames(filterHints, namesInBoth(metadataColumnNames, FileMetadataColumns.LOCATION_NAMES));
        Map<String, BytesRef> filterDirectoryIntern = locationToWrite.contains(FileMetadataColumns.DIRECTORY) ? new HashMap<>() : null;
        IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata = new IdentityHashMap<>();
        for (int i = 0; i < fileCount; i++) {
            StoragePath filePath = fileList.path(i);
            Map<String, Object> frozen;
            if (knownProjectionWithoutFilter) {
                // No hint reads the listing map, so only the retained keys are built. An empty set is Map.of().
                frozen = layout.isEmpty()
                    ? Map.of()
                    : composeSurvivorPartitionMap(filePath, fileList, i, partitionInfo, layout, hiveColumnIndex, directoryTuples);
            } else {
                scratch.clear();
                if (partitionInfo != null && partitionInfo.isEmpty() == false) {
                    // Copy references only. Do not mutate the listing arrays.
                    partitionInfo.putValues(i, filePath, scratch);
                }
                // Matches shipped literal partition-pruning semantics: files excluded by a pruning
                // condition are not read, so read or parse errors inside them are not reported.
                if (hivePruningHints.isEmpty() == false && matchesPartitionFilters(scratch, hivePruningHints, regexAutomata) == false) {
                    certifiedSkips++;
                    continue;
                }
                long modifiedMillis = fileList.lastModifiedMillis(i);
                Instant modified = modifiedMillis == 0L ? null : Instant.ofEpochMilli(modifiedMillis);
                FileMetadataColumns.putValues(scratch, filePath, fileList.size(i), modified, filterDirectoryIntern, locationToWrite);
                spec.aliasIdentityValues(scratch, filePath, partitionInfo == null ? Map.of() : partitionInfo.partitionColumns());
                // Filter against the scratch. The survivor map is the shared tuple or the overlay view, never this map.
                Map<String, Object> listingValues = Collections.unmodifiableMap(scratch);
                SchemaReconciliation.FileSchemaInfo fileSchemaInfo = schemaInfo.get(filePath);

                // Read errors and warnings apply only to files the query actually reads (same rule as literal
                // partition filters): pruned files are skipped here before any split or format reader runs.
                if (filterHints.isEmpty() == false) {
                    Map<String, Object> filterValues = copyFilterValues
                        ? discoveryFilterValues(listingValues, metadataColumnNames, overlayPerFileConstants, unboundFileMetadataNames)
                        : listingValues;
                    if (filterValues.isEmpty() == false && matchesPartitionFilters(filterValues, filterHints, regexAutomata) == false) {
                        certifiedSkips++;
                        continue;
                    }
                    if (spec.overlapsExpressions(scratch, filterHints) == false) {
                        certifiedSkips++;
                        continue;
                    }
                    if (fileSchemaInfo != null) {
                        Set<String> fileColumnNames = new LinkedHashSet<>(fileSchemaInfo.fileSchema().names());
                        fileColumnNames.addAll(filterValues.keySet());
                        fileColumnNames.addAll(metadataColumnNames);
                        // _file.record_ref is composed per row, so it is present on every file whatever the
                        // file schema lists. The standard names are per-file constants and reach
                        // fileColumnNames through filterValues above, when bound as metadata.
                        fileColumnNames.add(FileMetadataColumns.RECORD_REF);
                        if (skipIfFilterOnMissingColumns(filterHints, fileColumnNames)) {
                            certifiedSkips++;
                            continue;
                        }
                    }
                }
                frozen = layout.isEmpty()
                    ? Map.of()
                    : composeSurvivorPartitionMap(filePath, fileList, i, partitionInfo, layout, hiveColumnIndex, directoryTuples);
            }

            long fileLength = fileList.size(i);
            if (fileLength > requestedStrideBytes && isNewlineMacroSplitCandidateExtension(extensionFormat(filePath))) {
                probedFileBytes += fileLength;
            }

            fileIndices[survivors++] = i;
            partitionValues.add(frozen);
        }
        if (survivors != fileCount) {
            fileIndices = Arrays.copyOf(fileIndices, survivors);
        }
        partitionValues.trimToSize();
        return new SurvivorBatch(
            fileIndices,
            partitionValues,
            certifiedSkips,
            probedFileBytes,
            context,
            reconciledTypes,
            unifiedSchema == null ? Set.of() : unifiedSchema.unsupportedNames(),
            new ConcurrentHashMap<>(),
            mappingCache,
            anchorPinnedFirstFileWins,
            fileBackedQuerySchema,
            dataColumnStatsFilter(context)
        );
    }

    /** Not a partition value. Marks a directory key this file does not include. */
    private static final Object ABSENT = new Object();

    /**
     * Directory-constant keys are interned per parent directory. Hive values are directory-bound; a file whose
     * tuple disagrees keeps a private map, and later files that match the first tuple still share it. A later
     * file compares against that tuple before allocating another map. Per-file keys sit on a sized overlay.
     * An empty overlay returns the shared tuple itself so siblings stay {@code ==}.
     */
    private static Map<String, Object> composeSurvivorPartitionMap(
        StoragePath filePath,
        FileList fileList,
        int index,
        @Nullable PartitionMetadata partitionInfo,
        PartitionValueLayout layout,
        Map<String, Integer> hiveColumnIndex,
        Map<String, Map<String, Object>> directoryTuples
    ) {
        boolean keepNulls = layout.keepNulls();
        int resolved = -1;
        if (partitionInfo != null && partitionInfo.isEmpty() == false) {
            resolved = partitionInfo.resolveFileIndex(index, filePath);
        }
        StoragePath parent = filePath.parentDirectory();
        String parentKey = parent == null ? null : parent.toString();
        Map<String, Object> existing = directoryTuples.get(parentKey);
        Map<String, Object> shared = existing != null
            && sameDirectoryTuple(existing, resolved, partitionInfo, layout, hiveColumnIndex, keepNulls)
                ? existing
                : publishDirectoryTuple(filePath, resolved, partitionInfo, layout, hiveColumnIndex, keepNulls, directoryTuples);
        Map<String, Object> overlay = perFileOverlay(fileList, index, layout, keepNulls);
        if (shared.isEmpty() && overlay.isEmpty()) {
            return Map.of();
        }
        if (shared.isEmpty()) {
            return overlay;
        }
        if (overlay.isEmpty()) {
            return shared;
        }
        return new LayeredPartitionMap(shared, overlay);
    }

    private static boolean sameDirectoryTuple(
        Map<String, Object> existing,
        int resolved,
        @Nullable PartitionMetadata partitionInfo,
        PartitionValueLayout layout,
        Map<String, Integer> hiveColumnIndex,
        boolean keepNulls
    ) {
        int included = 0;
        for (String key : layout.directoryKeys()) {
            Object value = directoryKeyValue(key, resolved, partitionInfo, hiveColumnIndex, keepNulls);
            if (value == ABSENT) {
                if (existing.containsKey(key)) {
                    return false;
                }
                continue;
            }
            included++;
            if (existing.containsKey(key) == false || Objects.equals(existing.get(key), value) == false) {
                return false;
            }
        }
        return included == existing.size();
    }

    private static Map<String, Object> publishDirectoryTuple(
        StoragePath filePath,
        int resolved,
        @Nullable PartitionMetadata partitionInfo,
        PartitionValueLayout layout,
        Map<String, Integer> hiveColumnIndex,
        boolean keepNulls,
        Map<String, Map<String, Object>> directoryTuples
    ) {
        List<String> keys = layout.directoryKeys();
        if (keys.isEmpty()) {
            return Map.of();
        }
        LinkedHashMap<String, Object> directory = Maps.newLinkedHashMapWithExpectedSize(keys.size());
        for (String key : keys) {
            Object value = directoryKeyValue(key, resolved, partitionInfo, hiveColumnIndex, keepNulls);
            if (value != ABSENT) {
                directory.put(key, value);
            }
        }
        if (directory.isEmpty()) {
            return Map.of();
        }
        return internDirectoryTuple(filePath, directory, directoryTuples);
    }

    /** The hive value {@code key} would take on this file, or {@link #ABSENT} when the key is not stored. */
    private static Object directoryKeyValue(
        String key,
        int resolved,
        @Nullable PartitionMetadata partitionInfo,
        Map<String, Integer> hiveColumnIndex,
        boolean keepNulls
    ) {
        if (resolved < 0) {
            return ABSENT;
        }
        Integer column = hiveColumnIndex.get(key);
        if (column == null) {
            return ABSENT;
        }
        Object value = partitionInfo.getValueAt(resolved, column);
        if (value == null && keepNulls == false) {
            return ABSENT;
        }
        return value;
    }

    private static Map<String, Object> perFileOverlay(FileList fileList, int index, PartitionValueLayout layout, boolean keepNulls) {
        List<String> keys = layout.perFileKeys();
        if (keys.isEmpty()) {
            return Map.of();
        }
        LinkedHashMap<String, Object> overlay = Maps.newLinkedHashMapWithExpectedSize(keys.size());
        for (String key : keys) {
            switch (key) {
                case FileMetadataColumns.SIZE -> overlay.put(key, fileList.size(index));
                case FileMetadataColumns.MODIFIED -> {
                    long modifiedMillis = fileList.lastModifiedMillis(index);
                    if (modifiedMillis != 0L) {
                        overlay.put(key, modifiedMillis);
                    } else if (keepNulls) {
                        overlay.put(key, null);
                    }
                }
                default -> throw new IllegalStateException("unexpected per-file partition key [" + key + "]");
            }
        }
        if (overlay.isEmpty()) {
            return Map.of();
        }
        return Collections.unmodifiableMap(overlay);
    }

    private static Map<String, Integer> hiveColumnIndex(@Nullable PartitionMetadata partitionInfo) {
        if (partitionInfo == null || partitionInfo.isEmpty()) {
            return Map.of();
        }
        Map<String, Integer> index = new HashMap<>();
        int column = 0;
        for (String key : partitionInfo.partitionColumns().keySet()) {
            index.put(key, column++);
        }
        return index;
    }

    /**
     * One unmodifiable tuple per parent directory. The first file publishes it. A later file with the same
     * values reuses it; a disagreement keeps a private map for that file only.
     */
    private static Map<String, Object> internDirectoryTuple(
        StoragePath filePath,
        LinkedHashMap<String, Object> directory,
        Map<String, Map<String, Object>> directoryTuples
    ) {
        StoragePath parent = filePath.parentDirectory();
        String parentKey = parent == null ? null : parent.toString();
        Map<String, Object> existing = directoryTuples.get(parentKey);
        if (existing != null && existing.equals(directory)) {
            return existing;
        }
        Map<String, Object> frozen = Collections.unmodifiableMap(directory);
        if (existing == null && directoryTuples.containsKey(parentKey) == false) {
            directoryTuples.put(parentKey, frozen);
        }
        return frozen;
    }

    @Nullable
    private static String extensionFormat(StoragePath filePath) {
        String objectName = filePath.objectName();
        if (objectName == null) {
            return null;
        }
        int lastDot = objectName.lastIndexOf('.');
        if (lastDot >= 0 && lastDot < objectName.length() - 1) {
            return objectName.substring(lastDot);
        }
        return null;
    }

    /** Survivor slots {@code 0 .. count-1}. Boxing happens when a slot is read, not as a {@link FileTask} list. */
    private static List<Integer> slotList(int count) {
        return new AbstractList<>() {
            @Override
            public int size() {
                return count;
            }

            @Override
            public Integer get(int index) {
                return index;
            }
        };
    }

    private FileTask openFileTask(SurvivorBatch batch, int slot) {
        FileTask task = resolveSurvivor(batch, slot).toTask();
        trackFileTaskCreated();
        return task;
    }

    /**
     * Builds a {@link FileTask} for one survivor slot, plans it, and drops the shell when planning returns.
     * Cancellation is checked before the shell exists and again before any read.
     */
    private PlanResult planSurvivor(
        SurvivorBatch batch,
        int slot,
        @Nullable StorageProvider hoistedProvider,
        long strideBytes,
        BooleanSupplier isCancelled
    ) throws IOException {
        if (isCancelled.getAsBoolean()) {
            throw new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE);
        }
        FileTask task = openFileTask(batch, slot);
        try {
            if (isCancelled.getAsBoolean()) {
                throw new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE);
            }
            return dropStatsMisses(
                processFileForSplits(task, hoistedProvider, strideBytes, isCancelled, batch.context().rowLimit()),
                batch.statsFilter()
            );
        } finally {
            releaseFileTask();
        }
    }

    private ResolvedFile resolveSurvivor(SurvivorBatch batch, int slot) {
        SplitDiscoveryContext context = batch.context();
        FileList fileList = context.fileList();
        int fileIndex = batch.fileIndices()[slot];
        StoragePath filePath = fileList.path(fileIndex);
        long fileLength = fileList.size(fileIndex);
        SchemaReconciliation.FileSchemaInfo fileSchemaInfo = context.schemaMap().get(filePath);
        ColumnMapping columnMapping = null;
        List<DatasetField> readSchema = null;
        Map<String, DataType> inferredFileTypes = null;
        SourceStatistics fileStatistics = null;
        ExternalSchema unifiedSchema = context.unifiedSchema();
        if (fileSchemaInfo != null) {
            inferredFileTypes = fileSchemaInfo.inferredTypes();
            fileStatistics = fileSchemaInfo.statistics();
            ColumnMapping mapping = fileSchemaInfo.mapping();
            if (mapping != null && unifiedSchema != null && batch.fileBackedQuerySchema().isEmpty() == false) {
                mapping = mapping.pruneToPerFileQuery(unifiedSchema, fileSchemaInfo.fileSchema(), batch.fileBackedQuerySchema());
            }
            if (mapping != null && mapping.isIdentity() == false) {
                columnMapping = batch.mappingCache().computeIfAbsent(mapping, k -> k);
            }
            ExternalSchema fileSchema = fileSchemaInfo.fileSchema();
            if (batch.unsupportedColumns().isEmpty() == false) {
                // An older node fails on a type it cannot cast to unsupported, so the split does not mention one.
                fileSchema = batch.readSchemas().computeIfAbsent(fileSchema, s -> s.withUnsupported(batch.unsupportedColumns()));
            }
            readSchema = fileSchema.attributes();
        }
        boolean unknownNativeTypes = ExternalSourceResolver.nativeTypesUnknown(fileSchemaInfo, batch.anchorPinnedFirstFileWins());
        return new ResolvedFile(
            filePath,
            fileLength,
            extensionFormat(filePath),
            withFileVersion(context.config(), fileList.version(fileIndex)),
            batch.partitionValues().get(slot),
            columnMapping,
            readSchema,
            batch.reconciledTypes(),
            context.maxRecordBytes(),
            context.declaredReadSpec(),
            inferredFileTypes,
            fileStatistics,
            context.metadata() == null ? null : context.metadata().sourceMetadata(),
            unknownNativeTypes,
            context.minTransportVersion()
        );
    }

    /**
     * Logs a stride the probe budget widened. It goes to the node log rather than the query's response: results
     * are unaffected, and the split size in use is the operator's concern rather than the query author's.
     */
    private static void warnIfStrideWidened(long requestedStrideBytes, long strideBytes, int maxSplitProbes, long probedFileBytes) {
        if (strideBytes <= requestedStrideBytes) {
            return;
        }
        LOGGER.warn(
            "[{}] of [{}] raised to [{}] to stay within [{}] of [{}] over [{}] of files",
            CONFIG_TARGET_SPLIT_SIZE,
            ByteSizeValue.ofBytes(requestedStrideBytes),
            ByteSizeValue.ofBytes(strideBytes),
            CONFIG_MAX_SPLIT_PROBES,
            maxSplitProbes,
            ByteSizeValue.ofBytes(probedFileBytes)
        );
    }

    private Executor discoveryFanOutExecutor(Executor requestedExecutor) {
        if (requestedExecutor != null) {
            return requestedExecutor;
        }
        if (executor != null) {
            return executor;
        }
        return EsExecutors.DIRECT_EXECUTOR_SERVICE;
    }

    /**
     * Installs {@link StorageRetryCancellation} on every task {@code executor} runs so blocking
     * {@code discoverSplitRanges} leftover paths (ORC, text probes, {@code file://}) abort retry
     * backoff the same way sync {@link #processFileForSplits} wraps {@link #computeFileSplits}.
     */
    private static Executor withStorageRetryCancellation(Executor executor, BooleanSupplier isCancelled) {
        ExternalPlanningIo planningIo = ExternalPlanningIo.current();
        return ExternalIoExecutors.preserving(ExternalIoExecutors.restoring(executor, null, isCancelled), command -> {
            try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
                command.run();
            }
        });
    }

    /**
     * Records {@link ThreadCpuTimer} for every task that lands on the Phase-2 fan-out executor,
     * including footer parse after an async GET and text planning that never probes.
     * Nested executes on the same thread share one interval so {@code DIRECT} does not double-count.
     */
    private Executor recordingDiscoveryCpu(Executor inner) {
        return ExternalIoExecutors.preserving(inner, this::runRecordingDiscoveryCpu);
    }

    private void runRecordingDiscoveryCpu(Runnable work) {
        if (DISCOVERY_CPU_TIMING.get()) {
            work.run();
            return;
        }
        DISCOVERY_CPU_TIMING.set(Boolean.TRUE);
        long cpuStart = ThreadCpuTimer.currentNanos();
        try {
            work.run();
        } finally {
            DISCOVERY_CPU_TIMING.set(Boolean.FALSE);
            if (cpuStart >= 0) {
                splitDiscoveryCpuNanos.addAndGet(ThreadCpuTimer.elapsedNanos(cpuStart));
            }
        }
    }

    private static <T, R> void gatherAsync(
        List<T> items,
        BiConsumer<T, ActionListener<R>> fn,
        int maxConcurrency,
        Executor executor,
        ActionListener<List<R>> listener
    ) {
        int size = items.size();
        if (size == 0) {
            listener.onResponse(List.of());
            return;
        }
        AtomicReferenceArray<R> results = new AtomicReferenceArray<>(size);
        AtomicReference<Exception> failure = new AtomicReference<>();
        ThrottledIterator.run(indexIterator(size), (releasable, i) -> {
            if (failure.get() != null) {
                releasable.close();
                return;
            }
            ActionListener<R> itemListener = ActionListener.notifyOnce(
                ActionListener.runAfter(ActionListener.wrap(r -> results.set(i, r), e -> failure.compareAndSet(null, e)), releasable::close)
            );
            try {
                fn.accept(items.get(i), itemListener);
            } catch (Throwable t) {
                itemListener.onFailure(t instanceof Exception e ? e : new ElasticsearchException("Failed to discover splits", t));
                if (t instanceof Error err) {
                    throw err;
                }
            }
        }, Math.max(1, maxConcurrency), () -> {
            Exception e = failure.get();
            if (e != null) {
                listener.onFailure(e);
                return;
            }
            List<R> out = new ArrayList<>(size);
            for (int i = 0; i < size; i++) {
                out.add(results.get(i));
            }
            listener.onResponse(out);
        }, executor, e -> failure.compareAndSet(null, e));
    }

    private static Iterator<Integer> indexIterator(int count) {
        return new Iterator<>() {
            private int next = 0;

            @Override
            public boolean hasNext() {
                return next < count;
            }

            @Override
            public Integer next() {
                if (next >= count) {
                    throw new java.util.NoSuchElementException();
                }
                return next++;
            }
        };
    }

    /**
     * Phase-2 fan-out: parsed-footer cache hits skip {@link ThrottledIterator} so they do not occupy
     * GET permits. Misses (and formats with no cache) keep the existing throttled {@code readBytesAsync}
     * path. The cache partition is CPU-only (hash lookups, no I/O) and runs inline on the caller —
     * the same thread that previously ran {@link #gatherAsync} directly. Hits emit splits from path,
     * length, and config. Misses are survivor-slot indices; a {@link FileTask} exists only while its
     * throttle slot is in flight.
     */
    private void gatherSkippingCachedFooters(
        SurvivorBatch batch,
        @Nullable StorageProvider hoistedProvider,
        long strideBytes,
        BooleanSupplier isCancelled,
        Executor fanOut,
        @Nullable WarmingGate warmingGate,
        ActionListener<List<PlanResult>> listener
    ) {
        ActionListener<List<PlanResult>> onceListener = ActionListener.notifyOnce(listener);
        try {
            int n = batch.size();
            PlanResult[] slots = new PlanResult[n];
            int[] missSlots = new int[n];
            int[] missCount = new int[1];
            FileList fileList = batch.context().fileList();
            FormatReader reader = fileList.fileCount() > 0 ? resolveConfiguredReader(fileList.path(0), batch.context().config()) : null;
            int planWave = filteredLimitPlanWave(batch.context(), n, reader);
            int waveLimit = Math.min(n, planWave);
            runRecordingDiscoveryCpu(() -> {
                for (int i = 0; i < waveLimit; i++) {
                    if (isCancelled.getAsBoolean()) {
                        throw new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE);
                    }
                    List<SplitRange> cached = cachedSplitRanges(batch, i, hoistedProvider, Integer.MAX_VALUE);
                    if (cached != null) {
                        slots[i] = dropStatsMisses(planResultFromCachedRanges(resolveSurvivor(batch, i), cached), batch.statsFilter());
                    } else {
                        missSlots[missCount[0]++] = i;
                    }
                }
            });
            // Cached ranges cost nothing to plan, so they count towards the demand before any file is opened.
            RowBudget budget = RowBudget.of(batch.context(), reader);
            for (int i = 0; i < waveLimit; i++) {
                if (slots[i] != null) {
                    budget.account(slots[i]);
                }
            }
            try (var waveAndTail = new RefCountingListener(onceListener.map(ignored -> List.of(slots)))) {
                var tail = waveLimit == n ? null : ActionRunnable.run(waveAndTail.acquire(), () -> runRecordingDiscoveryCpu(() -> {
                    for (int i = waveLimit; i < n; i++) {
                        slots[i] = pastWavePlanResult(batch, i, waveLimit, hoistedProvider, reader);
                    }
                }));
                if (missCount[0] > 0) {
                    // Let a wave task dispatch its read before queuing the tail, even on a single I/O worker.
                    // Wave completion also starts the tail if no task was dispatched (e.g. the budget was met).
                    Runnable startTail = tail == null ? () -> {} : new RunOnce(() -> fanOut.execute(tail));
                    int[] missed = Arrays.copyOf(missSlots, missCount[0]);
                    ActionListener<List<PlanResult>> wave = waveAndTail.acquire().map(missResults -> {
                        for (int j = 0; j < missResults.size(); j++) {
                            slots[missed[j]] = missResults.get(j);
                        }
                        return null;
                    });
                    ActionListener.run(
                        ActionListener.runAfter(wave, startTail),
                        l -> gatherFooterMisses(
                            batch,
                            hoistedProvider,
                            strideBytes,
                            isCancelled,
                            fanOut,
                            budget,
                            missed,
                            startTail,
                            warmingGate,
                            l
                        )
                    );
                } else if (tail != null) {
                    tail.run();
                }
            }
        } catch (Throwable t) {
            onceListener.onFailure(t instanceof Exception e ? e : new ElasticsearchException("Failed to discover splits", t));
            if (t instanceof Error err) {
                throw err;
            }
        }
    }

    private void gatherFooterMisses(
        SurvivorBatch batch,
        @Nullable StorageProvider hoistedProvider,
        long strideBytes,
        BooleanSupplier isCancelled,
        Executor fanOut,
        RowBudget budget,
        int[] missed,
        Runnable afterDispatch,
        @Nullable WarmingGate warmingGate,
        ActionListener<List<PlanResult>> listener
    ) {
        int gatherConcurrency = planningDiscoveryConcurrency(batch, missed, hoistedProvider);
        if (warmingGate != null) {
            gatherConcurrency = warmingGate.maxFooterConcurrency(gatherConcurrency);
        }
        planningGatherConcurrency = gatherConcurrency;
        gatherAsync(slotList(missed.length), (Integer ordinal, ActionListener<PlanResult> itemListener) -> {
            if (isCancelled.getAsBoolean()) {
                itemListener.onFailure(new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE));
                return;
            }
            // The rows already planned cover what the query asked for, so this file is not opened and produces
            // no splits. Work already in flight finishes, which is why the overshoot is one gather window rather
            // than the rest of the dataset.
            if (budget.satisfied()) {
                itemListener.onResponse(new PlanResult.Splits(List.of()));
                return;
            }
            FileTask task = openFileTask(batch, missed[ordinal]);
            // Release the shell before the throttle permit is returned, and only once if execute
            // both runs the item and then surfaces an exception.
            AtomicBoolean notified = new AtomicBoolean();
            ActionListener<PlanResult> released = new ActionListener<>() {
                private void finish(Runnable notify) {
                    if (notified.compareAndSet(false, true) == false) {
                        return;
                    }
                    releaseFileTask();
                    notify.run();
                }

                @Override
                public void onResponse(PlanResult result) {
                    PlanResult pruned = dropStatsMisses(result, batch.statsFilter());
                    budget.account(pruned);
                    finish(() -> itemListener.onResponse(pruned));
                }

                @Override
                public void onFailure(Exception e) {
                    finish(() -> itemListener.onFailure(e));
                }
            };
            try {
                if (isCancelled.getAsBoolean()) {
                    released.onFailure(new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE));
                    return;
                }
                fanOut.execute(() -> {
                    try {
                        processFileForSplitsAsync(
                            task,
                            hoistedProvider,
                            strideBytes,
                            isCancelled,
                            fanOut,
                            batch.context().rowLimit(),
                            warmingGate,
                            released
                        );
                    } finally {
                        afterDispatch.run();
                    }
                });
            } catch (Throwable t) {
                released.onFailure(t instanceof Exception e ? e : new ElasticsearchException("Failed to discover splits", t));
                if (t instanceof Error err) {
                    throw err;
                }
            }
        }, gatherConcurrency, fanOut, listener);
    }

    /**
     * Listing-seeded {@link StorageObject#length()} plus {@link RangeAwareFormatReader#cachedSplitRanges}.
     * CPU-only: {@code cachedSplitRanges} must not read. Any failure is a miss so the throttled path can surface it.
     */
    @Nullable
    private List<SplitRange> peekCachedSplitRanges(
        StoragePath path,
        long length,
        @Nullable String version,
        Map<String, Object> config,
        @Nullable StorageProvider hoistedProvider,
        int maxRanges
    ) {
        try {
            FormatReader reader = resolveConfiguredReader(path, config);
            if (reader instanceof RangeAwareFormatReader rangeReader) {
                StorageProvider provider = resolveProvider(path, config, hoistedProvider);
                StorageObject object = newObject(provider, path, length, 0L, version);
                return maxRanges == Integer.MAX_VALUE
                    ? rangeReader.cachedSplitRanges(object)
                    : rangeReader.peekSplitRanges(object, maxRanges);
            }
            return null;
        } catch (Exception e) {
            LOGGER.debug(
                () -> Strings.format("Footer cache peek failed for [%s]; falling back to throttled discovery", path.objectName()),
                e
            );
            return null;
        }
    }

    /** {@link #peekCachedSplitRanges} for a survivor slot: no object-store I/O, null on a miss. */
    @Nullable
    private List<SplitRange> cachedSplitRanges(SurvivorBatch batch, int slot, @Nullable StorageProvider hoistedProvider, int maxRanges) {
        FileList fileList = batch.context().fileList();
        int fileIndex = batch.fileIndices()[slot];
        return peekCachedSplitRanges(
            fileList.path(fileIndex),
            fileList.size(fileIndex),
            fileList.version(fileIndex),
            batch.context().config(),
            hoistedProvider,
            maxRanges
        );
    }

    private PlanResult.Splits planResultFromCachedRanges(ResolvedFile file, List<SplitRange> ranges) {
        if (ranges.isEmpty()) {
            // A parsed footer with no row groups. A harvest that says 0 rows has to stay on the split;
            // the whole-file fallback carries no count, so a partition aggregate would scan the file.
            if (zeroRows(file.statistics())) {
                FormatReader reader = resolveConfiguredReader(file.filePath(), file.config());
                return new PlanResult.Splits(
                    List.of(
                        harvestSplit(
                            file.filePath(),
                            file.fileLength(),
                            file.format(),
                            file.config(),
                            file.partitionValues(),
                            file.columnMapping(),
                            file.readSchema(),
                            file.reconciledTypes(),
                            file.declaredReadSpec(),
                            file.inferredFileTypes(),
                            file.statistics(),
                            file.foldedSourceMetadata(),
                            reader != null && implicitNullsFor(reader),
                            file.unknownNativeTypes(),
                            DeclaredTypeCoercions.coercionSupport(reader)
                        )
                    )
                );
            }
            return wholeFilePlanResult(file);
        }
        FormatReader reader = resolveConfiguredReader(file.filePath(), file.config());
        List<ExternalSplit> splits = new ArrayList<>(ranges.size());
        addRangeAwareSplits(
            file.filePath(),
            file.fileLength(),
            file.format(),
            file.config(),
            file.partitionValues(),
            file.columnMapping(),
            file.readSchema(),
            file.reconciledTypes(),
            file.declaredReadSpec(),
            file.inferredFileTypes(),
            ranges,
            splits,
            file.foldedSourceMetadata(),
            reader != null && implicitNullsFor(reader),
            file.unknownNativeTypes(),
            DeclaredTypeCoercions.coercionSupport(reader)
        );
        return new PlanResult.Splits(splits);
    }

    /**
     * Assembles the query's splits from the planned files and the probed boundaries, and reports what the
     * boundary search failed to cut.
     * <p>
     * Splits come out in file order: walking the plan results keeps a probed file's macro-splits in the position
     * its file occupied in the file list.
     */
    private List<ExternalSplit> splitsFromPlanResults(
        List<PlanResult> planResults,
        Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>> probedOutcomes
    ) {
        List<ExternalSplit> splits = new ArrayList<>();
        SplitShortfall shortfall = new SplitShortfall();
        for (PlanResult planResult : planResults) {
            switch (planResult) {
                case PlanResult.Splits planned -> splits.addAll(planned.splits());
                case PlanResult.NeedsProbing needsProbing -> {
                    DeferredNewlineSplits deferred = needsProbing.deferred();
                    List<RecordBoundaryProbe.Outcome> outcomes = probedOutcomes.get(deferred);
                    if (outcomes == null) {
                        // A file is only deferred when it has offsets to probe, so the probe phase answers for
                        // every deferred file. Fail loud rather than on a null if that ever stops holding.
                        throw new IllegalStateException("no probed boundaries for deferred file " + deferred.task().filePath());
                    }
                    List<Long> starts = RecordBoundaryProbe.reduce(outcomes);
                    if (demandTruncatedFiles.contains(deferred) == false) {
                        shortfall.recordProbed(deferred, outcomes, starts);
                    }
                    splits.addAll(buildNewlineMacroSplits(deferred, starts));
                }
                case PlanResult.NeedsWalk needsWalk -> throw new IllegalStateException(
                    "quoted walk still pending for " + needsWalk.deferred().task().filePath()
                );
                case PlanResult.Walked walked -> {
                    shortfall.recordWalk(walked);
                    splits.addAll(buildNewlineMacroSplits(walked.deferred(), walked.starts()));
                }
            }
        }
        shortfall.warnIfAny();
        return splits;
    }

    /**
     * How much less of a query got cut than was asked for, because the boundary search found nothing where it
     * was to cut.
     * <p>
     * It counts a shortfall rather than diagnosing one, since the several ways an offset comes back empty are
     * not distinguishable from here and mostly not distinguishable at all: a record longer than the search
     * reads, a terminator on the last byte of a window that stopped short of end-of-file, a walk reaching
     * end-of-file with no record start left to prove. What they have in common is the only thing the caller can
     * act on, which is that the file was cut into fewer pieces than the stride asked for.
     * <p>
     * The interesting case is partial. A scan of records a little wider than a probe window loses most of its
     * offsets but keeps some, so it comes back with a fraction of the splits it asked for, and nothing about the
     * splits themselves says so: whoever wonders why the query is slow has only the count, and no reason to think
     * that count is not the one they requested. Reporting only the files that lost every offset would say nothing
     * about that case, and the total loss falls out of the same tally anyway.
     * <p>
     * The tally is per query rather than per file because the cause is a property of the dataset: a scan whose
     * records are too wide is too wide on every file it has, and one warning per file would bury the point.
     * <p>
     * A file that lost a little is not tallied at all. A warning that fires when one offset of a thousand came
     * back empty is a warning people learn to skip, and then it is gone when the same sentence means the file was
     * read whole. So a file is only counted once what it lost is worth acting on; see
     * {@link #SIGNIFICANT_SHORTFALL_FRACTION}.
     */
    private static final class SplitShortfall {

        /**
         * The share of a file that has to go uncut before the file is worth reporting: a tenth of its probe
         * offsets finding nothing, or a tenth of its bytes left on the span a stopped walk gave up in. A file
         * read whole is always reported whatever the fraction says, since it got no parallelism at all and that
         * is the case the warning most needs to survive for.
         */
        private static final double SIGNIFICANT_SHORTFALL_FRACTION = 0.1;

        private long offsetsProbed;
        private long offsetsWithoutBoundary;
        private int filesAffected;
        private int filesReadWhole;
        private DeferredNewlineSplits firstAffected;

        /** Tallies a strided file, whose every offset that found nothing is one split the query did not get. */
        void recordProbed(DeferredNewlineSplits deferred, List<RecordBoundaryProbe.Outcome> outcomes, List<Long> starts) {
            long missing = outcomes.stream().filter(outcome -> outcome.kind() == RecordBoundaryProbe.Outcome.Kind.NONE).count();
            if (missing == 0) {
                // Nothing was lost. A file that comes out of this whole was cut the way its length and the stride
                // meant it to be, which is not a shortfall and must not be reported as one.
                return;
            }
            boolean readWhole = starts.size() <= 1;
            if (readWhole == false && missing < outcomes.size() * SIGNIFICANT_SHORTFALL_FRACTION) {
                return;
            }
            // Counted only for a file the warning is about, so the ratio reported describes those files. Counting
            // every probed file would put the offsets of files that came out whole in the denominator, and a
            // query that lost only walked files would report none missing of many.
            offsetsProbed += outcomes.size();
            offsetsWithoutBoundary += missing;
            note(deferred, readWhole);
        }

        /**
         * Tallies a sequentially walked file. The walk stops at the record it cannot get past rather than
         * skipping it, so one such record costs every boundary after it and there is no offset count to
         * report; what it cost is the rest of the file, which is what decides whether it is worth reporting.
         */
        void recordWalk(PlanResult.Walked walked) {
            if (walked.stoppedBeforeEndOfFile() == false) {
                return;
            }
            List<Long> starts = walked.starts();
            boolean readWhole = starts.size() <= 1;
            long fileLength = walked.deferred().task().fileLength();
            long uncut = fileLength - starts.getLast();
            if (readWhole == false && uncut < fileLength * SIGNIFICANT_SHORTFALL_FRACTION) {
                return;
            }
            note(walked.deferred(), readWhole);
        }

        private void note(DeferredNewlineSplits deferred, boolean readWhole) {
            filesAffected++;
            if (readWhole) {
                filesReadWhole++;
            }
            if (firstAffected == null) {
                firstAffected = deferred;
            }
        }

        /**
         * Logs the shortfall rather than adding it to the query's response: results are unaffected, and the only
         * consequence, fewer splits to run in parallel, is the operator's to act on.
         */
        void warnIfAny() {
            if (firstAffected == null) {
                return;
            }
            // Every file of a query is cut at the same stride, so the one named here is the stride of all of
            // them. It is the stride they were cut at rather than the one the query asked for, which differ when
            // the probe count widened it.
            LOGGER.warn(
                "[{}] file(s) were cut into fewer splits than a [{}] split size gives, [{}] of them into a single split{}; "
                    + "e.g. [{}] ({}); the query may run slower",
                filesAffected,
                ByteSizeValue.ofBytes(firstAffected.strideBytes()),
                filesReadWhole,
                probedOffsetDetail(),
                firstAffected.task().filePath(),
                ByteSizeValue.ofBytes(firstAffected.task().fileLength())
            );
        }

        /**
         * How many of the affected files' probe offsets came back empty, which only a strided file has. A query
         * whose affected files were all walked sequentially has no offsets to report, and "0 of 0" would read as
         * the opposite of what it means.
         */
        private String probedOffsetDetail() {
            if (offsetsProbed == 0) {
                return "";
            }
            return Strings.format(" (%d of %d probe offsets found no record boundary)", offsetsWithoutBoundary, offsetsProbed);
        }
    }

    /**
     * Probes the record boundaries of deferred files, keyed by the descriptor they belong to.
     * <p>
     * Under demand, only a leading prefix of offsets is probed, in listing order, from the leftover
     * cut budget after quoted walks. Files past that budget become whole-file splits with no probes.
     * If the wave finds no boundary for a file, the rest of that file's grid is probed so a run of
     * NONE cannot collapse it.
     * <p>
     * With an executor, selected offsets share {@link #splitDiscoveryConcurrency()}. Without one, they run
     * serially. Both produce the same per-offset outcomes; the caller reduces them to split starts.
     *
     * @param probeWindowBytes the bytes each of these probes may read, from {@link #CONFIG_SPLIT_PROBE_WINDOW}
     */
    private Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>> probeDeferredBoundaries(
        List<PlanResult> planResults,
        long probeWindowBytes,
        BooleanSupplier isCancelled,
        int remainingCuts,
        boolean serial
    ) {
        Map<DeferredNewlineSplits, List<Long>> remainingPositions = new IdentityHashMap<>();
        List<ProbeTask> wave = selectLeadingProbeTasks(planResults, remainingCuts, remainingPositions);
        if (wave.isEmpty()) {
            return Map.of();
        }
        if (isCancelled.getAsBoolean()) {
            throw new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE);
        }
        try {
            List<RecordBoundaryProbe.Outcome> waveOutcomes = runProbeTasks(wave, probeWindowBytes, isCancelled, serial);
            List<ProbeTask> fallback = fallbackProbeTasks(wave, waveOutcomes, remainingPositions);
            List<RecordBoundaryProbe.Outcome> fallbackOutcomes = fallback.isEmpty()
                ? List.of()
                : runProbeTasks(fallback, probeWindowBytes, isCancelled, serial);
            if (isCancelled.getAsBoolean()) {
                throw new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE);
            }
            recordPooledProbeCount(wave.size() + fallback.size());
            Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>> outcomesByFile = groupProbeOutcomes(
                wave,
                waveOutcomes,
                fallback,
                fallbackOutcomes
            );
            return outcomesByFile;
        } catch (Exception e) {
            throw ExternalFailures.surface(e, "Failed to discover splits");
        }
    }

    private void probeDeferredBoundariesAsync(
        List<PlanResult> planResults,
        long probeWindowBytes,
        BooleanSupplier isCancelled,
        Executor fanOut,
        int remainingCuts,
        ActionListener<Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>>> listener
    ) {
        Map<DeferredNewlineSplits, List<Long>> remainingPositions = new IdentityHashMap<>();
        List<ProbeTask> wave = selectLeadingProbeTasks(planResults, remainingCuts, remainingPositions);
        if (wave.isEmpty()) {
            listener.onResponse(Map.of());
            return;
        }
        if (isCancelled.getAsBoolean()) {
            listener.onFailure(new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE));
            return;
        }
        runProbeTasksAsync(wave, probeWindowBytes, isCancelled, fanOut, ActionListener.wrap(waveOutcomes -> {
            List<ProbeTask> fallback = fallbackProbeTasks(wave, waveOutcomes, remainingPositions);
            if (fallback.isEmpty()) {
                finishProbeAsync(wave, waveOutcomes, List.of(), List.of(), isCancelled, listener);
                return;
            }
            runProbeTasksAsync(
                fallback,
                probeWindowBytes,
                isCancelled,
                fanOut,
                ActionListener.wrap(
                    fallbackOutcomes -> finishProbeAsync(wave, waveOutcomes, fallback, fallbackOutcomes, isCancelled, listener),
                    listener::onFailure
                )
            );
        }, listener::onFailure));
    }

    private void finishProbeAsync(
        List<ProbeTask> wave,
        List<RecordBoundaryProbe.Outcome> waveOutcomes,
        List<ProbeTask> fallback,
        List<RecordBoundaryProbe.Outcome> fallbackOutcomes,
        BooleanSupplier isCancelled,
        ActionListener<Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>>> listener
    ) {
        if (isCancelled.getAsBoolean()) {
            listener.onFailure(new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE));
            return;
        }
        recordPooledProbeCount(wave.size() + fallback.size());
        listener.onResponse(groupProbeOutcomes(wave, waveOutcomes, fallback, fallbackOutcomes));
    }

    /**
     * Stride cuts a demand-limited scan may still issue, counting each planned file as a starting
     * point. {@link FormatReader#NO_LIMIT} is unbounded. Zero means every file stays whole-file.
     */
    private int remainingDemandCuts(SplitDiscoveryContext context, List<PlanResult> planned) {
        long stride = firstStride(planned);
        return ExternalLimitSplits.demandCuts(
            context.rowLimit(),
            context.taskConcurrency(),
            planned.size(),
            stride > 0 ? stride : DEFAULT_TARGET_SPLIT_SIZE,
            rowBytes(context)
        );
    }

    private static long firstStride(List<PlanResult> planned) {
        for (PlanResult planResult : planned) {
            if (planResult instanceof PlanResult.NeedsProbing needsProbing) {
                return needsProbing.deferred().strideBytes();
            }
            if (planResult instanceof PlanResult.NeedsWalk needsWalk) {
                return needsWalk.deferred().strideBytes();
            }
        }
        return 0L;
    }

    /**
     * Bytes per row used to size {@code ceil(rowLimit * rowBytes / stride)}. Declared mappings keep
     * {@link ExternalLimitSplits#DEFAULT_ROW_BYTES}; inferred schemas use the sample width when present.
     */
    static long rowBytes(SplitDiscoveryContext context) {
        if (context.declaredReadSpec() != null && context.declaredReadSpec().isEmpty() == false) {
            return ExternalLimitSplits.DEFAULT_ROW_BYTES;
        }
        SourceMetadata metadata = context.metadata();
        if (metadata != null) {
            long sampleBytes = metadata.sampleBytes();
            int sampleRows = metadata.sampleRows();
            if (sampleBytes > 0 && sampleRows > 0) {
                return Math.max(1L, Math.ceilDiv(sampleBytes, (long) sampleRows));
            }
        }
        return ExternalLimitSplits.DEFAULT_ROW_BYTES;
    }

    /**
     * How many leading strided probe offsets a demand-limited scan may issue for one file.
     * Under demand this is {@link ExternalLimitSplits#demandCuts}, not a concurrency floor:
     * a single-driver LIMIT issues zero cuts. Gated on {@code rowLimit !=} {@link FormatReader#NO_LIMIT}.
     */
    int probeWaveSize(int rowLimit, long strideBytes, int positionCount) {
        return probeWaveSize(rowLimit, strideBytes, positionCount, ExternalLimitSplits.defaultTaskConcurrency(Settings.EMPTY), 1);
    }

    int probeWaveSize(int rowLimit, long strideBytes, int positionCount, int taskConcurrency, int fileCount) {
        if (positionCount <= 0) {
            return 0;
        }
        int cuts = ExternalLimitSplits.demandCuts(rowLimit, taskConcurrency, fileCount, strideBytes, ExternalLimitSplits.DEFAULT_ROW_BYTES);
        if (cuts == Integer.MAX_VALUE) {
            return positionCount;
        }
        return Math.min(positionCount, cuts);
    }

    /**
     * Cap on proven-walk starts under demand, including the file start at 0.
     * {@link #probeWaveSize} counts remaining cuts (0 is implicit in {@link RecordBoundaryProbe#reduce}).
     * The walk's {@code maxBoundaries} includes 0, so the cap is cuts+1.
     */
    int provenBoundaryCap(int rowLimit, long strideBytes) {
        return provenBoundaryCap(rowLimit, strideBytes, ExternalLimitSplits.defaultTaskConcurrency(Settings.EMPTY), 1);
    }

    int provenBoundaryCap(int rowLimit, long strideBytes, int taskConcurrency, int fileCount) {
        int cuts = ExternalLimitSplits.demandCuts(rowLimit, taskConcurrency, fileCount, strideBytes, ExternalLimitSplits.DEFAULT_ROW_BYTES);
        if (cuts == Integer.MAX_VALUE) {
            return Integer.MAX_VALUE;
        }
        return cuts + 1;
    }

    /**
     * Takes a listing-order prefix of strided offsets totalling the leftover cut budget, and rewrites files
     * past that budget to whole-file splits with no probes. Partial files keep their leftover positions for
     * {@link #fallbackProbeTasks}. Files rewritten to whole-file never re-enter fallback: leftover offsets
     * on a later file would spend GETs the demand already decided not to spend, and would cut a file the
     * query will not read past the LIMIT (2174-safe).
     */
    private List<ProbeTask> selectLeadingProbeTasks(
        List<PlanResult> planResults,
        int remainingCuts,
        Map<DeferredNewlineSplits, List<Long>> remainingPositions
    ) {
        int totalPositions = 0;
        for (PlanResult planResult : planResults) {
            if (planResult instanceof PlanResult.NeedsProbing needsProbing) {
                totalPositions += needsProbing.deferred().positions().size();
            }
        }
        int waveSize = remainingCuts == Integer.MAX_VALUE ? totalPositions : Math.min(totalPositions, Math.max(0, remainingCuts));
        List<ProbeTask> wave = new ArrayList<>(waveSize);
        int remainingBudget = waveSize;
        for (int i = 0; i < planResults.size(); i++) {
            if (planResults.get(i) instanceof PlanResult.NeedsProbing needsProbing) {
                DeferredNewlineSplits deferred = needsProbing.deferred();
                List<Long> positions = deferred.positions();
                if (remainingBudget == 0) {
                    planResults.set(i, new PlanResult.Splits(buildNewlineMacroSplits(deferred, List.of(0L))));
                    continue;
                }
                int take = Math.min(remainingBudget, positions.size());
                for (int p = 0; p < take; p++) {
                    wave.add(new ProbeTask(deferred, positions.get(p)));
                }
                remainingBudget -= take;
                if (take < positions.size()) {
                    remainingPositions.put(deferred, positions.subList(take, positions.size()));
                    demandTruncatedFiles.add(deferred);
                }
            }
        }
        return wave;
    }

    private void recordPooledProbeCount(int issued) {
        assert issued <= MAX_SPLIT_PROBES_CEILING : "pooled probe count [" + issued + "] above the ceiling";
        splitDiscoveryProbes.addAndGet(issued);
    }

    /**
     * When a truncated file's wave found no boundary, probe the rest of that file's grid so a run of NONE
     * cannot collapse it into a single whole-file split. Files past the listing-order budget are rewritten
     * to whole-file splits before this runs, so they never appear in {@code remainingPositions}.
     */
    private List<ProbeTask> fallbackProbeTasks(
        List<ProbeTask> wave,
        List<RecordBoundaryProbe.Outcome> waveOutcomes,
        Map<DeferredNewlineSplits, List<Long>> remainingPositions
    ) {
        if (remainingPositions.isEmpty()) {
            return List.of();
        }
        Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>> byFile = new IdentityHashMap<>();
        for (int i = 0; i < wave.size(); i++) {
            byFile.computeIfAbsent(wave.get(i).deferred(), k -> new ArrayList<>()).add(waveOutcomes.get(i));
        }
        List<ProbeTask> fallback = new ArrayList<>();
        for (Map.Entry<DeferredNewlineSplits, List<Long>> entry : remainingPositions.entrySet()) {
            DeferredNewlineSplits deferred = entry.getKey();
            List<Long> starts = RecordBoundaryProbe.reduce(byFile.getOrDefault(deferred, List.of()));
            if (starts.size() <= 1) {
                demandTruncatedFiles.remove(deferred);
                for (long position : entry.getValue()) {
                    fallback.add(new ProbeTask(deferred, position));
                }
            }
        }
        return fallback;
    }

    private static Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>> groupProbeOutcomes(
        List<ProbeTask> wave,
        List<RecordBoundaryProbe.Outcome> waveOutcomes,
        List<ProbeTask> fallback,
        List<RecordBoundaryProbe.Outcome> fallbackOutcomes
    ) {
        Map<DeferredNewlineSplits, List<RecordBoundaryProbe.Outcome>> outcomesByFile = new IdentityHashMap<>();
        for (int i = 0; i < wave.size(); i++) {
            outcomesByFile.computeIfAbsent(wave.get(i).deferred(), k -> new ArrayList<>()).add(waveOutcomes.get(i));
        }
        for (int i = 0; i < fallback.size(); i++) {
            outcomesByFile.computeIfAbsent(fallback.get(i).deferred(), k -> new ArrayList<>()).add(fallbackOutcomes.get(i));
        }
        return outcomesByFile;
    }

    private List<RecordBoundaryProbe.Outcome> runProbeTasks(
        List<ProbeTask> tasks,
        long probeWindowBytes,
        BooleanSupplier isCancelled,
        boolean serial
    ) throws Exception {
        // Paged discovery already occupies esql_external_io. Gather on that pool deadlocks.
        if (executor == null || serial) {
            List<RecordBoundaryProbe.Outcome> outcomes = new ArrayList<>(tasks.size());
            for (ProbeTask task : tasks) {
                outcomes.add(runProbe(task, probeWindowBytes, isCancelled));
            }
            return outcomes;
        }
        return runGather(tasks, probe -> runProbe(probe, probeWindowBytes, isCancelled), splitDiscoveryConcurrency(), executor);
    }

    private void runProbeTasksAsync(
        List<ProbeTask> tasks,
        long probeWindowBytes,
        BooleanSupplier isCancelled,
        Executor fanOut,
        ActionListener<List<RecordBoundaryProbe.Outcome>> listener
    ) {
        gatherAsync(tasks, (ProbeTask probe, ActionListener<RecordBoundaryProbe.Outcome> itemListener) -> {
            try {
                fanOut.execute(() -> {
                    try {
                        itemListener.onResponse(runProbe(probe, probeWindowBytes, isCancelled));
                    } catch (Exception e) {
                        itemListener.onFailure(e);
                    }
                });
            } catch (Exception e) {
                itemListener.onFailure(e);
            }
        }, splitDiscoveryConcurrency(), fanOut, listener);
    }

    private <T, R> List<R> runGather(List<T> items, CheckedFunction<T, R, Exception> task, int concurrency, Executor executor)
        throws Exception {
        if (BoundedParallelGather.executesInline(items)) {
            return BoundedParallelGather.gather(items, task, concurrency, executor);
        } else {
            return BoundedParallelGather.gather(items, (T probe) -> {
                long cpuStart = ThreadCpuTimer.currentNanos();
                try {
                    return task.apply(probe);
                } finally {
                    if (cpuStart >= 0) splitDiscoveryCpuNanos.addAndGet(ThreadCpuTimer.elapsedNanos(cpuStart));
                }
            }, concurrency, executor);
        }
    }

    /**
     * Probes the one stride offset a task carries, against the file the task belongs to.
     * <p>
     * Carries the cancellation signal as ambient thread-local state so the synchronous retry/throttle backoff
     * inside the probe read can abort a parked sleep on cancel. The scope is thread-local and a probe runs on
     * whichever gather thread picks it up, so it is installed per probe rather than once around the gather.
     */
    private static RecordBoundaryProbe.Outcome runProbe(ProbeTask probe, long windowBytes, BooleanSupplier isCancelled) throws IOException {
        DeferredNewlineSplits deferred = probe.deferred();
        return StorageRetryCancellation.callWithCancellation(
            isCancelled,
            () -> RecordBoundaryProbe.probeAt(
                deferred.splitter(),
                deferred.storageObject(),
                probe.position(),
                deferred.task().fileLength(),
                deferred.minSegment(),
                deferred.task().maxRecordBytes(),
                RecordBoundaryProbe.gridWindow(deferred.strideBytes(), windowBytes),
                isCancelled
            )
        );
    }

    /**
     * How many split-discovery reads may be in flight at once for leftover pinning paths: ORC, text
     * probes, {@code file://}, and {@code gs}. Bounded by {@link #MAX_PARALLEL_SPLIT_DISCOVERY} and
     * clamped to the node's blob-store concurrency because a pinning read holds one of those permits
     * (and an {@code esql_external_io} thread) for as long as its stream is open.
     * <p>
     * The clamp is per query where the permits are per node and per scheme. A configured concurrency
     * of {@code 0} disables permit limiting altogether rather than meaning "no concurrency", so the
     * ceiling applies as-is.
     * <p>
     * Parquet planning that {@link StorageObject#readBytesAsyncReleasesExecutor() releases the executor} uses
     * {@link ExternalSourceSettings#externalIoThreads} instead, via {@link #planningDiscoveryConcurrency}.
     * Probes and sync {@link BoundedParallelGather} keep this 16-pin ceiling.
     * <p>
     * Production {@link #discoverSplitsAsync} must not join: the caller of Phase-2 is {@code SEARCH} or
     * {@code esql_external_io}, and neither may sit in a gather latch. {@code SEARCH} and {@code GENERIC}
     * must not issue these GETs.
     */
    int splitDiscoveryConcurrency() {
        int permits = ExternalSourceSettings.blobStoreConcurrency(settings);
        return permits > 0 ? Math.min(MAX_PARALLEL_SPLIT_DISCOVERY, permits) : MAX_PARALLEL_SPLIT_DISCOVERY;
    }

    /**
     * Prefix-fan-out LIST slots. Same clamp as schema {@code listingConcurrency} and
     * {@link #splitDiscoveryConcurrency}: {@code blobStoreConcurrency} vs
     * {@link #MAX_PARALLEL_SPLIT_DISCOVERY} 16.
     */
    private int listingFanOutConcurrency() {
        return splitDiscoveryConcurrency();
    }

    /**
     * Planning {@link #gatherAsync} concurrency: when every miss is Parquet
     * ({@link FormatNameResolver#resolveFormatName} equals {@link FormatNameResolver#FORMAT_PARQUET},
     * so {@code .parq} counts) and
     * {@link StorageObject#readBytesAsyncReleasesExecutor()} on one peeked
     * {@link StorageProvider#newObject} per distinct scheme,
     * {@link ExternalSourceSettings#externalIoThreads} (never 0). Otherwise
     * {@link #splitDiscoveryConcurrency()}. A null {@code formatRegistry} or any
     * {@code newObject} / resolve failure is conservative (16).
     * Samples survivor indices, not a {@link FileTask} list.
     * Probes and sync {@link BoundedParallelGather} keep {@link #splitDiscoveryConcurrency()}.
     */
    private int planningDiscoveryConcurrency(SurvivorBatch batch, int[] missSlots, @Nullable StorageProvider hoistedProvider) {
        if (formatRegistry == null) {
            return splitDiscoveryConcurrency();
        }
        try {
            FileList fileList = batch.context().fileList();
            Map<String, Object> config = batch.context().config();
            Set<String> seenSchemes = new HashSet<>();
            for (int slot : missSlots) {
                int fileIndex = batch.fileIndices()[slot];
                StoragePath path = fileList.path(fileIndex);
                if (FormatNameResolver.FORMAT_PARQUET.equals(
                    FormatNameResolver.resolveFormatName(config, path.objectName(), formatRegistry)
                ) == false) {
                    return splitDiscoveryConcurrency();
                }
                String scheme = path.scheme();
                if (seenSchemes.add(scheme) == false) {
                    continue;
                }
                StorageProvider provider = resolveProvider(path, config, hoistedProvider);
                StorageObject object = newObject(
                    provider,
                    path,
                    fileList.size(fileIndex),
                    fileList.lastModifiedMillis(fileIndex),
                    fileList.version(fileIndex)
                );
                if (object.readBytesAsyncReleasesExecutor() == false) {
                    return splitDiscoveryConcurrency();
                }
            }
            return ExternalSourceSettings.externalIoThreads(settings);
        } catch (Exception e) {
            return splitDiscoveryConcurrency();
        }
    }

    /**
     * Throws {@link TaskCancelledException} when the originating query has been cancelled, so that a
     * long-running split discovery (e.g. thousands of Parquet footer reads) aborts promptly. Mirrors
     * {@code ExternalSourceResolver.throwIfCancelled}. Thrown from {@code processFileForSplits} it is
     * the {@code fn} passed to {@link BoundedParallelGather#gather}, whose documented fast-fail
     * short-circuits not-yet-started files and rethrows the exception, so cancel latency is bounded to
     * the in-flight slots.
     */
    private static void throwIfCancelled(SplitDiscoveryContext context) {
        if (context.isCancelled().getAsBoolean()) {
            throw new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE);
        }
    }

    /**
     * Input tuple for per-file split discovery, holding all data needed to compute splits
     * for a single file without accessing shared mutable state.
     */
    private record FileTask(
        StoragePath filePath,
        long fileLength,
        @Nullable String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<DatasetField> readSchema,
        @Nullable Map<String, DataType> reconciledTypes,
        int maxRecordBytes,
        DeclaredReadSpec declaredReadSpec,
        // Native file types, physical-keyed. Null when this file's types were not obtained or when
        // fileSchema itself is native. The stats-type authority for normalizing footer range stats,
        // not the overlaid or pinned readSchema types.
        @Nullable Map<String, DataType> inferredFileTypes,
        // File-level statistics: a live harvest from this query's schema resolution, or the same
        // harvest reconstructed from the schema cache's flat _stats.* map. Null when this file was
        // never harvested (no cache entry). tryRangeAwareSplits emits a whole-file split without
        // opening the footer again only when readableUnitCount is 1 and the harvest has column
        // statistics. A slim record still reports a unit count of 1 and must not skip.
        @Nullable SourceStatistics statistics,
        // Coordinator fold (sourceMetadata on the relation). Copied onto each harvest or
        // footer range so split merge cannot serve a column the fold already dropped.
        @Nullable Map<String, Object> foldedSourceMetadata,
        // True when this FIRST_FILE_WINS glob file has no native-type snapshot. Column statistics
        // must be withheld before alignment can interpret them against the pinned read schema.
        boolean unknownNativeTypes,
        // The cluster's minimum transport version, for ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT.
        TransportVersion minTransportVersion
    ) {}

    /**
     * A file that will be macro-split at record boundaries, carrying what the {@link FileTask} does not: how to
     * read the file's bytes, how to recognise a record in them, and where to look.
     * <p>
     * The task is held rather than unpacked so that the two stay one thing. Everything that describes the file
     * itself, and everything the splits are stamped with, already lives on the task, and copying that across
     * would mean a field added there is silently absent from the macro-split path.
     * <p>
     * {@code positions} holds the fixed stride offsets to probe, and so also says which of the two walks this
     * file needs. It is non-empty for a strided splitter, whose offsets are each resolvable without reference to
     * any other and are therefore deferred into the query-wide probe batch. It is empty for a
     * provable-but-not-strided one (quoted or escaped CSV/TSV, selected by
     * {@link RecordSplitter#supportsProvenProbing()}), whose every step depends on the parse state left by the
     * one before it, so only the walk itself can say where to look next. A strided file with no offsets worth
     * probing is never described here at all; see {@link #newlineMacroSplitCandidate}.
     * <p>
     * {@code strideBytes} is the spacing those offsets were laid out at, which is the requested
     * {@code target_split_size} unless {@link #strideBoundedByProbeBudget} widened it, and is what the probes
     * cap their read windows at. The requested size is not carried: nothing past planning needs it.
     * <p>
     * {@code splitter} is shared by every probe of this file, which the {@link RecordSplitter} contract allows:
     * implementations are immutable and safe to call concurrently. {@code storageObject} is shared too, and holds
     * no open resources of its own; each probe owns only the stream it opens.
     */
    private record DeferredNewlineSplits(
        FileTask task,
        StorageObject storageObject,
        RecordSplitter splitter,
        long minSegment,
        long strideBytes,
        List<Long> positions
    ) {}

    /**
     * The outcome of planning one file: its final splits, a descriptor whose record boundaries still need
     * probing, a quoted file waiting for the listing-order walk, or a sequential walk that has already
     * resolved them. Deferring strided probing lets every strided file's probes share a single concurrency
     * budget. Deferring quoted walks under demand lets every quoted file share one W of cuts in listing
     * order; unlimited quoted files still walk in Phase 2 so the fan-out stays parallel. Mixed
     * strided+quoted queries spend a separate W on each path.
     */
    private sealed interface PlanResult {
        /** A file whose splits are settled, because planning already did whatever reading they needed. */
        record Splits(List<ExternalSplit> splits) implements PlanResult {}

        /** A file whose macro-splits can only be built once the probe phase has resolved its record boundaries. */
        record NeedsProbing(DeferredNewlineSplits deferred) implements PlanResult {}

        /**
         * A quoted or escaped file whose sequential walk is deferred until the listing-order budget pass.
         * Unlimited scans never produce this: they walk in Phase 2.
         */
        record NeedsWalk(DeferredNewlineSplits deferred) implements PlanResult {}

        /**
         * A file the sequential walk has already resolved. It carries its starts rather than its splits so that
         * both macro-split paths build splits the same way, and it carries whether the walk gave up early so that
         * a quoted file that under-split is reported alongside the strided ones that did.
         */
        record Walked(DeferredNewlineSplits deferred, List<Long> starts, boolean stoppedBeforeEndOfFile) implements PlanResult {}
    }

    /**
     * How many rows are still wanted, and whether the count can be trusted.
     * <p>
     * A file's planned units say how many records they hold, so producing splits in listing order can stop once the
     * rows already covered reach what the query asked for: every file past that point is one nobody has to open.
     * The arithmetic only holds while three things are true, and each of them fails the budget closed rather than
     * narrowing it — an unusable budget produces every split, exactly as before a limit reached here.
     * <ul>
     *   <li>Nothing between the limit and the relation changes how many rows come out. The walk that recovered the
     *       demand carries it only through commands that promise that, so a filtered or sorted limit never arrives.</li>
     *   <li>The dataset's error policy does not drop rows: under it a unit's record count is what will be decoded,
     *       not what will be emitted.</li>
     *   <li>Every unit planned so far said how many records it holds. One that does not makes the running total a
     *       floor rather than a count, so the budget gives up.</li>
     * </ul>
     */
    private static final class RowBudget {
        private static final RowBudget UNUSABLE = new RowBudget(FormatReader.NO_LIMIT);

        private final long demand;
        private long covered;
        private boolean usable;

        private RowBudget(int demand) {
            // A demand of zero is satisfied before any file is accounted, so the whole planning loop is skipped and
            // the empty result falls through to reading every file in the list. Nothing here would be wrong, but
            // nothing here would be right either: the safety comes from SkipQueryOnLimitZero folding a zero limit
            // away before physical planning, two layers above and with nothing stating the dependency. This says it.
            assert demand == FormatReader.NO_LIMIT || demand > 0
                : "a demand of [" + demand + "] should have been folded away before split discovery";
            this.demand = demand;
            this.usable = demand != FormatReader.NO_LIMIT;
        }

        static boolean isUsable(SplitDiscoveryContext context, @Nullable FormatReader reader) {
            // forReader never returns null: FormatReader#defaultErrorPolicy defaults to STRICT and a null reader
            // resolves to STRICT too, so there is no absent-policy case to guard here. A mock that returns one is
            // a fixture that is not shaped like a reader.
            return context.rowLimit() != FormatReader.NO_LIMIT
                && context.filteredLimit() == false
                && ErrorPolicy.forReader(context.config(), reader).mode() == ErrorPolicy.Mode.FAIL_FAST;
        }

        static RowBudget of(SplitDiscoveryContext context, @Nullable FormatReader reader) {
            if (isUsable(context, reader) == false) {
                return UNUSABLE;
            }
            return new RowBudget(context.rowLimit());
        }

        synchronized boolean satisfied() {
            return usable && covered >= demand;
        }

        /**
         * Whether this budget could ever stop the scan, known without reading a footer. True does not promise the
         * budget will be satisfied - the per-file record counts decide that - only that a prefix of the dataset is
         * worth listing first.
         */
        boolean usableForABoundedListing() {
            return demand != FormatReader.NO_LIMIT;
        }

        /** Folds one planned file in, and gives up if it could not say how many records it holds. */
        synchronized void account(PlanResult result) {
            if (usable == false) {
                return;
            }
            if (result instanceof PlanResult.Splits planned) {
                for (ExternalSplit split : planned.splits()) {
                    SplitStats stats = split.splitStats();
                    long rows = stats == null ? -1 : stats.rowCount();
                    if (rows < 0) {
                        usable = false;
                        return;
                    }
                    covered += rows;
                }
            } else {
                // A file whose splits are settled later cannot be counted now.
                usable = false;
            }
        }
    }

    /** One stride offset to probe, tied back to the file whose boundaries it contributes to. */
    private record ProbeTask(DeferredNewlineSplits deferred, long position) {}

    private static Map<String, DataType> attributesToTypeMap(List<DatasetField> attributes) {
        Map<String, DataType> types = new HashMap<>(attributes.size());
        for (DatasetField a : attributes) {
            types.put(a.name(), a.dataType());
        }
        return types;
    }

    /**
     * File types for footer-stat normalization when no declaration overlaid the read schema. Prefers the
     * pre-pin inferred map so a text UNION_BY_NAME pin on {@code readSchema} does not make
     * {@code file == reconciled} and skip conversion; falls back to {@code readSchema} when nothing
     * retyped this file.
     */
    private static Map<String, DataType> undeclaredStatsFileTypes(
        List<DatasetField> readSchema,
        @Nullable Map<String, DataType> inferredFileTypes
    ) {
        return inferredFileTypes != null ? inferredFileTypes : attributesToTypeMap(readSchema);
    }

    /**
     * Computes the splits for a single file. Uses the hoisted provider when provided (non-null),
     * otherwise falls back to the registry for per-call provider resolution.
     * This method is safe to call concurrently from multiple threads.
     */
    private PlanResult processFileForSplits(
        FileTask task,
        @Nullable StorageProvider hoistedProvider,
        long strideBytes,
        BooleanSupplier isCancelled,
        int rowLimit
    ) throws IOException {
        if (isCancelled.getAsBoolean()) {
            throw new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE);
        }
        // Carry the cancellation signal as ambient thread-local state so the synchronous retry/throttle
        // backoff inside the footer reads below can abort a parked sleep on cancel.
        return StorageRetryCancellation.callWithCancellation(
            isCancelled,
            () -> computeFileSplits(task, hoistedProvider, strideBytes, isCancelled, rowLimit)
        );
    }

    private void processFileForSplitsAsync(
        FileTask task,
        @Nullable StorageProvider hoistedProvider,
        long strideBytes,
        BooleanSupplier isCancelled,
        Executor fanOut,
        int rowLimit,
        @Nullable WarmingGate warmingGate,
        ActionListener<PlanResult> listener
    ) {
        try {
            if (isCancelled.getAsBoolean()) {
                listener.onFailure(new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE));
                return;
            }
            FormatReader configuredReader = resolveConfiguredReader(task.filePath(), task.config());
            if (configuredReader != null && task.declaredReadSpec().provenance() == SchemaProvenance.DECLARED) {
                configuredReader = configuredReader.withDeclaredProvenanceBinding(true);
            }
            if (requiresSequentialWholeFileRead(configuredReader, task.minTransportVersion())) {
                listener.onResponse(
                    new PlanResult.Splits(
                        List.of(
                            wholeFileSplit(
                                task.filePath(),
                                task.fileLength(),
                                task.format(),
                                task.config(),
                                task.partitionValues(),
                                task.columnMapping(),
                                task.readSchema()
                            )
                        )
                    )
                );
                return;
            }
            List<ExternalSplit> fileSplits = new ArrayList<>();
            if (StorageRetryCancellation.callWithCancellation(
                isCancelled,
                () -> tryBlockAlignedSplits(
                    task.filePath(),
                    task.fileLength(),
                    task.format(),
                    task.config(),
                    task.partitionValues(),
                    task.columnMapping(),
                    task.readSchema(),
                    fileSplits,
                    hoistedProvider
                )
            )) {
                listener.onResponse(new PlanResult.Splits(fileSplits));
                return;
            }
            final FormatReader readerForText = configuredReader;
            tryRangeAwareSplitsAsync(task, hoistedProvider, fanOut, warmingGate, ActionListener.wrap(rangeSplits -> {
                runRecordingDiscoveryCpu(() -> {
                    try {
                        if (rangeSplits != null) {
                            listener.onResponse(new PlanResult.Splits(rangeSplits));
                            return;
                        }
                        listener.onResponse(
                            StorageRetryCancellation.callWithCancellation(
                                isCancelled,
                                () -> planTextOrWholeFile(task, hoistedProvider, strideBytes, isCancelled, readerForText, rowLimit)
                            )
                        );
                    } catch (Throwable t) {
                        listener.onFailure(t instanceof Exception e ? e : new ElasticsearchException("Failed to discover splits", t));
                        if (t instanceof Error err) {
                            throw err;
                        }
                    }
                });
            }, listener::onFailure));
        } catch (Throwable t) {
            listener.onFailure(t instanceof Exception e ? e : new ElasticsearchException("Failed to discover splits", t));
            if (t instanceof Error err) {
                throw err;
            }
        }
    }

    private PlanResult computeFileSplits(
        FileTask task,
        @Nullable StorageProvider hoistedProvider,
        long strideBytes,
        BooleanSupplier isCancelled,
        int rowLimit
    ) throws IOException {
        List<ExternalSplit> fileSplits = new ArrayList<>();

        // Resolve the config-aware reader once and reuse it for both the sequential-whole-file gate and the
        // newline-aligned macro-split attempt below, which would otherwise each resolve it independently. The
        // declared-name binding bit rides the typed DeclaredReadSpec (NOT the config map), so it is applied here too,
        // keeping the split-side reader configured exactly as the read-side one is.
        FormatReader configuredReader = resolveConfiguredReader(task.filePath(), task.config());
        if (configuredReader != null && task.declaredReadSpec().provenance() == SchemaProvenance.DECLARED) {
            configuredReader = configuredReader.withDeclaredProvenanceBinding(true);
        }

        // Quoted or escaped CSV/TSV cannot be probed at arbitrary offsets (an in-quote newline, or a
        // backslash-escaped raw newline, would be misread as a record terminator), so no start-anywhere
        // splitting is safe: not newline-aligned macro-splits, nor compressed block/frame-aligned splits.
        // Emit a single whole-file split (identical to the fallback below); the reader consumes it as one
        // sequential stream and finds boundaries quote/escape-aware.
        if (requiresSequentialWholeFileRead(configuredReader, task.minTransportVersion())) {
            fileSplits.add(
                wholeFileSplit(
                    task.filePath(),
                    task.fileLength(),
                    task.format(),
                    task.config(),
                    task.partitionValues(),
                    task.columnMapping(),
                    task.readSchema()
                )
            );
            return new PlanResult.Splits(fileSplits);
        }

        // Try block-aligned splitting for splittable compressed files (e.g. .ndjson.bz2).
        // This is independent of targetSplitSizeBytes — compressed files with splittable
        // codecs are always split at block boundaries when possible.
        if (tryBlockAlignedSplits(
            task.filePath(),
            task.fileLength(),
            task.format(),
            task.config(),
            task.partitionValues(),
            task.columnMapping(),
            task.readSchema(),
            fileSplits,
            hoistedProvider
        )) {
            return new PlanResult.Splits(fileSplits);
        }

        if (tryRangeAwareSplits(
            task.filePath(),
            task.fileLength(),
            task.format(),
            task.config(),
            task.partitionValues(),
            task.columnMapping(),
            task.readSchema(),
            task.reconciledTypes(),
            task.declaredReadSpec(),
            task.inferredFileTypes(),
            task.statistics(),
            task.foldedSourceMetadata(),
            fileSplits,
            hoistedProvider,
            task.unknownNativeTypes()
        )) {
            return new PlanResult.Splits(fileSplits);
        }

        return planTextOrWholeFile(task, hoistedProvider, strideBytes, isCancelled, configuredReader, rowLimit);
    }

    private PlanResult planTextOrWholeFile(
        FileTask task,
        @Nullable StorageProvider hoistedProvider,
        long strideBytes,
        BooleanSupplier isCancelled,
        @Nullable FormatReader configuredReader,
        int rowLimit
    ) throws IOException {
        List<ExternalSplit> fileSplits = new ArrayList<>();
        DeferredNewlineSplits deferred = newlineMacroSplitCandidate(task, strideBytes, hoistedProvider, configuredReader);
        if (deferred == null) {
            fileSplits.add(
                wholeFileSplit(
                    task.filePath(),
                    task.fileLength(),
                    task.format(),
                    task.config(),
                    task.partitionValues(),
                    task.columnMapping(),
                    task.readSchema()
                )
            );
            return new PlanResult.Splits(fileSplits);
        }
        if (deferred.positions().isEmpty() == false) {
            return new PlanResult.NeedsProbing(deferred);
        }
        // Unlimited quoted files walk here so Phase 2's fan-out stays parallel. Under demand, defer so
        // every quoted file in listing order spends one shared W of cuts.
        if (rowLimit != FormatReader.NO_LIMIT) {
            return new PlanResult.NeedsWalk(deferred);
        }
        RecordBoundaryProbe.ProvenWalk walk = provenMacroSplitStarts(deferred, isCancelled, Integer.MAX_VALUE);
        return new PlanResult.Walked(deferred, walk.boundaries(), walk.stoppedBeforeEndOfFile());
    }

    /**
     * Spends the leftover demand-sized cut budget across quoted files in listing order. Files past
     * the budget become whole-file splits and never walk, matching the strided path. Unlimited scans
     * never reach here: they walk in Phase 2. Mixed strided+quoted queries share one remainingCuts
     * across this walk then the strided wave.
     */
    private int walkDeferredQuoted(List<PlanResult> planResults, int remainingCuts, BooleanSupplier isCancelled) throws IOException {
        boolean anyWalk = false;
        for (PlanResult planResult : planResults) {
            if (planResult instanceof PlanResult.NeedsWalk) {
                anyWalk = true;
                break;
            }
        }
        if (anyWalk == false) {
            return remainingCuts;
        }
        for (int i = 0; i < planResults.size(); i++) {
            if (planResults.get(i) instanceof PlanResult.NeedsWalk needsWalk) {
                DeferredNewlineSplits deferred = needsWalk.deferred();
                if (remainingCuts <= 0) {
                    planResults.set(i, new PlanResult.Splits(buildNewlineMacroSplits(deferred, List.of(0L))));
                    continue;
                }
                if (isCancelled.getAsBoolean()) {
                    throw new TaskCancelledException(RecordBoundaryProbe.CANCELLED_MESSAGE);
                }
                int cap = remainingCuts == Integer.MAX_VALUE ? Integer.MAX_VALUE : remainingCuts + 1;
                RecordBoundaryProbe.ProvenWalk walk = provenMacroSplitStarts(deferred, isCancelled, cap);
                remainingCuts -= Math.max(0, walk.boundaries().size() - 1);
                planResults.set(i, new PlanResult.Walked(deferred, walk.boundaries(), walk.stoppedBeforeEndOfFile()));
            }
        }
        return remainingCuts;
    }

    /**
     * Resolves a non-strided candidate's macro-split starts with the sequential proven walk.
     * <p>
     * A splitter that can be probed neither at a fixed offset nor by proving a record start must have been routed
     * to a whole-file split upstream; if one arrives here that gate failed, so fail loud rather than emit
     * mis-aligned macro-splits that silently mis-count rows.
     */
    private RecordBoundaryProbe.ProvenWalk provenMacroSplitStarts(DeferredNewlineSplits deferred, BooleanSupplier isCancelled, int cap)
        throws IOException {
        RecordSplitter splitter = deferred.splitter();
        if (splitter.supportsProvenProbing() == false) {
            throw new IllegalStateException(
                "record splitter ["
                    + splitter.getClass().getName()
                    + "] supports neither strided nor proven probing and cannot be macro-split"
            );
        }
        RecordBoundaryProbe.ProvenWalk walk = RecordBoundaryProbe.provenBoundaries(
            splitter,
            deferred.storageObject(),
            deferred.task().fileLength(),
            deferred.strideBytes(),
            deferred.minSegment(),
            isCancelled,
            cap
        );
        splitDiscoveryProbes.addAndGet(walk.getsIssued());
        return walk;
    }

    /**
     * Resolves the config-aware {@link FormatReader} for a file, or {@code null} when it cannot be resolved
     * (no {@code formatRegistry}, no object name, or an unknown extension). Config-aware so a config
     * override (e.g. {@code mode=plain}, {@code quote=none}) selects the same reader/splitter the read path
     * will actually use: {@code byExtension} alone yields the extension default (quoted for {@code .csv}),
     * whose non-strided splitter would send a plain-mode file down the sequential proven walk instead of the
     * strided one. {@code withConfig} returns {@code null} only for test mocks; the base reader is used
     * in that case. The compression suffix is stripped by {@link FormatNameResolver}, so this resolves the
     * inner text reader for compressed files (e.g. {@code .csv.bz2}) too.
     */
    @Nullable
    private FormatReader resolveConfiguredReader(StoragePath filePath, Map<String, Object> config) {
        if (formatRegistry == null) {
            return null;
        }
        String objectName = filePath.objectName();
        if (objectName == null) {
            return null;
        }
        try {
            FormatReader base = FormatNameResolver.resolveReader(config, objectName, formatRegistry);
            FormatReader configured = base.withConfig(config);
            return configured != null ? configured : base;
        } catch (RuntimeException e) {
            LOGGER.debug(() -> Strings.format("Cannot resolve reader for [%s]; treating it as non-segmentable", objectName), e);
            return null;
        }
    }

    /**
     * Whether the file's config-resolved record splitter forces one sequential whole-file stream instead of any
     * start-anywhere split. A strided splitter (plain CSV/TSV, NDJSON, CSV not declared
     * {@code multiline_fields: true}) is always splittable. A non-strided
     * splitter (other quoted or escaped CSV/TSV, whose records may span a raw newline) is splittable only when it can
     * <em>prove</em> a record start at an arbitrary offset ({@link RecordSplitter#supportsProvenProbing()}) and it
     * is not a compression-delegating reader (a quoted {@code .csv.bz2} stays whole-file: the probe would run
     * against compressed bytes; a strided one is cut at compressed block offsets and its reader drops the partial
     * leading record). Returns {@code false} (splitting allowed) when the reader could not be resolved, so an
     * unresolvable reader is treated as splittable.
     * <p>
     * A file with a header line ({@link FormatReader#readsHeaderLine()}) is also kept whole while
     * {@code minTransportVersion} predates {@link #ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT}.
     */
    private static boolean requiresSequentialWholeFileRead(@Nullable FormatReader reader, TransportVersion minTransportVersion) {
        if (reader == null) {
            return false;
        }
        // Old data nodes cannot bind a split by columns read elsewhere, so the file stays whole. Over the same window a new
        // data node binds headered files as the old ones do (see FileSourceFactory#bindsHeaderByProvenance), whichever
        // coordinator planned the query, so one result never mixes the two bindings.
        if (reader.readsHeaderLine() && minTransportVersion.supports(ESQL_EXTERNAL_TEXT_HEADER_EVERY_SPLIT) == false) {
            return true;
        }
        SegmentableFormatReader seg = AsyncExternalSourceOperatorFactory.resolveSegmentableReader(reader);
        if (seg == null) {
            return false;
        }
        RecordSplitter splitter = seg.recordSplitter();
        // A null splitter (only reachable from mocks) keeps the strided default: splitting stays enabled.
        if (splitter == null || splitter.supportsStridedProbing()) {
            return false;
        }
        boolean provenMacroSplittable = splitter.supportsProvenProbing() && reader instanceof CompressionDelegatingFormatReader == false;
        return provenMacroSplittable == false;
    }

    /**
     * Full-file {@link StorageObject} for {@code fileSplit}, seeded with the file length (and mtime
     * when known) so {@code length()} / {@code lastModified()} do not probe the object store. Size
     * {@code 0} is a real empty object; missing length falls back to the path-only constructor.
     * <p>
     * Used by {@link #storageObjectForSplit} (which then range-wraps the view span), COUNT(*) schema
     * bind (file-leading bytes, not the split window), and range-leaf / batch reads.
     */
    static StorageObject newObjectForFile(StorageProvider storageProvider, FileSplit fileSplit) {
        return newObject(
            storageProvider,
            fileSplit.path(),
            fileLengthHint(fileSplit),
            fileMtimeHint(fileSplit),
            fileVersionHint(fileSplit)
        );
    }

    /**
     * Picks the {@link StorageProvider#newObject} overload. Missing {@code length} is path-only;
     * size {@code 0} is a known empty object; mtime {@code 0} is unknown.
     */
    static StorageObject newObject(StorageProvider storageProvider, StoragePath path, @Nullable Long length, long mtimeMillis) {
        return newObject(storageProvider, path, length, mtimeMillis, null);
    }

    /**
     * As {@link #newObject(StorageProvider, StoragePath, Long, long)}, with the object {@code version} when the listing
     * reported one. A versioned object is created through the versioned overload even when its mtime is unknown, so
     * the version is never dropped. The exception is a split without a length: the SPI creates a version only together
     * with a length, so that object is unversioned. Its footer is read from storage and not cached, which costs a read
     * but cannot answer from a footer of another version.
     */
    static StorageObject newObject(
        StorageProvider storageProvider,
        StoragePath path,
        @Nullable Long length,
        long mtimeMillis,
        @Nullable String version
    ) {
        if (length == null) {
            return storageProvider.newObject(path);
        }
        if (version != null) {
            // An unknown mtime stays unknown, so the object probes it when asked rather than reporting the epoch.
            return storageProvider.newObject(path, length, mtimeMillis > 0 ? Instant.ofEpochMilli(mtimeMillis) : null, version);
        }
        return mtimeMillis > 0
            ? storageProvider.newObject(path, length, Instant.ofEpochMilli(mtimeMillis))
            : storageProvider.newObject(path, length);
    }

    /** The per-file config for a file the listing reported a version for; the query's config otherwise. */
    static Map<String, Object> withFileVersion(Map<String, Object> config, @Nullable String version) {
        if (version == null) {
            return config;
        }
        Map<String, Object> versioned = new HashMap<>(config);
        versioned.put(FILE_VERSION_KEY, version);
        return versioned;
    }

    @Nullable
    private static String fileVersionHint(FileSplit fileSplit) {
        return fileVersion(fileSplit.config());
    }

    /** The file's version from a per-file config, or {@code null} when the listing reported none. */
    @Nullable
    static String fileVersion(Map<String, Object> config) {
        return config.get(FILE_VERSION_KEY) instanceof String version ? version : null;
    }

    /**
     * Builds a {@link StorageObject} that exposes only the bytes for the given {@link FileSplit}.
     * Always wraps the provider's base object in {@link RangeStorageObject} so format readers and
     * splittable decompressors only see the split's compressed byte span (including offset {@code 0}).
     * The inner object is the full file. A span split carries that length in {@code _file_length};
     * {@link FileSplit#length()} is the view span there. A whole-file split (first and last) is not
     * stamped, and its {@link FileSplit#length()} is the file.
     */
    public static StorageObject storageObjectForSplit(StorageProvider storageProvider, FileSplit fileSplit) {
        return new RangeStorageObject(newObjectForFile(storageProvider, fileSplit), fileSplit.offset(), fileSplit.length());
    }

    /**
     * Full-file length. Span splits stamp {@code _file_length} because {@link FileSplit#length()} is
     * only the view. A split that is both first and last is the whole file, so its length is the file
     * even when {@code _file.size} was not retained. Any other split falls back to a retained
     * {@code _file.size}, then {@code null}.
     */
    @Nullable
    private static Long fileLengthHint(FileSplit fileSplit) {
        Object configured = fileSplit.config().get(FILE_LENGTH_KEY);
        if (configured instanceof String s) {
            return Long.parseLong(s);
        }
        if (isFirstInFile(fileSplit) && isLastInFile(fileSplit)) {
            return fileSplit.length();
        }
        Object listed = fileSplit.partitionValues().get(FileMetadataColumns.SIZE);
        return listed instanceof Number n ? n.longValue() : null;
    }

    private static long fileMtimeHint(FileSplit fileSplit) {
        Object modified = fileSplit.partitionValues().get(FileMetadataColumns.MODIFIED);
        return modified instanceof Number n ? n.longValue() : 0L;
    }

    /**
     * Attempts to create block-aligned splits for files with splittable compression.
     * Returns true if block-aligned splits were created, false if the file should
     * fall through to normal splitting logic.
     *
     * <p>Macro-splits are disjoint: split {@code m} ends exactly where split {@code m+1}
     * begins. Records that straddle a macro-split boundary are handled by the codec's
     * decompression wrapper, which switches to "finish-current-line" mode once the split
     * boundary is reached at a block end and emits bytes from the next block up to (and
     * including) the first {@code '\n'}. The subsequent split drops that same tail via
     * {@code skipFirstLine}. This yields exact record counts without duplicates or loss.
     *
     * <p>Protocol cross-references (kept as prose since the datasource plugins are not compile-
     * time dependencies of this module):
     * <ul>
     *   <li>Codec side — {@code Bzip2DecompressionCodec.BlockBoundedDecompressStream}
     *       implements finish-current-line on the split boundary.</li>
     *   <li>Reader side — {@code NdJsonPageIterator.skipToNextLine}, wired through
     *       {@code NdJsonFormatReader.read}'s {@code skipFirstLine} flag, drops the leading
     *       partial record on every non-first split.</li>
     * </ul>
     */
    private boolean tryBlockAlignedSplits(
        StoragePath filePath,
        long fileLength,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<DatasetField> readSchema,
        List<ExternalSplit> splits,
        @Nullable StorageProvider hoistedProvider
    ) {
        if (codecRegistry == null || storageRegistry == null || format == null) {
            return false;
        }

        DecompressionCodec codec = codecRegistry.byExtension(format);

        // Prefer IndexedDecompressionCodec (e.g. zstd seekable) over SplittableDecompressionCodec
        // (e.g. bzip2) when an index is available, since index-based splitting avoids scanning.
        if (codec instanceof IndexedDecompressionCodec indexedCodec) {
            if (tryIndexedSplits(
                indexedCodec,
                filePath,
                fileLength,
                format,
                config,
                partitionValues,
                columnMapping,
                readSchema,
                splits,
                hoistedProvider
            )) {
                return true;
            }
        }

        if (codec instanceof SplittableDecompressionCodec == false) {
            return false;
        }
        SplittableDecompressionCodec splittableCodec = (SplittableDecompressionCodec) codec;

        try {
            // Use the hoisted provider when available to avoid constructing a new cloud client
            // per file. Fall back to the registry for zero-config or legacy callers.
            StorageProvider provider = resolveProvider(filePath, config, hoistedProvider);
            StorageObject object = newObject(provider, filePath, fileLength, 0L, fileVersion(config));
            long[] boundaries = splittableCodec.findBlockBoundaries(object, 0, fileLength, splitDiscoveryCpuNanos::addAndGet);

            if (boundaries.length == 0) {
                splits.add(wholeFileSplit(filePath, fileLength, format, config, partitionValues, columnMapping, readSchema));
                return true;
            }

            // Coalesce block boundaries into macro-splits targeting DEFAULT_MACRO_SPLIT_TARGET
            // compressed bytes. This reduces hundreds of tiny per-block splits into 10-40
            // macro-splits while preserving parallelism.
            int[][] macroSplitRanges = groupBoundaries(boundaries, fileLength, DEFAULT_MACRO_SPLIT_TARGET);
            LOGGER.debug(
                "block-aligned splits for [{}]: boundaries={}, macro-splits={}, fileLength={}",
                filePath,
                boundaries.length,
                macroSplitRanges.length,
                fileLength
            );

            for (int m = 0; m < macroSplitRanges.length; m++) {
                int firstBlockIdx = macroSplitRanges[m][0];
                int lastBlockIdx = macroSplitRanges[m][1];
                long start = boundaries[firstBlockIdx];
                boolean isLastMacroSplit = (m == macroSplitRanges.length - 1);

                long end;
                if (isLastMacroSplit) {
                    end = fileLength;
                } else {
                    // Disjoint macro-splits: split m ends exactly where split m+1 begins.
                    // Records straddling the boundary are completed by the codec's
                    // decompression wrapper (finish-current-line mode), and the
                    // subsequent split drops the same tail via skipFirstLine.
                    int nextMacroFirstBlock = macroSplitRanges[m + 1][0];
                    end = boundaries[nextMacroFirstBlock];
                }

                Map<String, Object> splitConfig = new HashMap<>(config);
                splitConfig.put(COMPRESSED_OFFSET_SPLIT_KEY, "true");
                splitConfig.put(FILE_LENGTH_KEY, Long.toString(fileLength));
                if (m == 0) {
                    splitConfig.put(FIRST_SPLIT_KEY, "true");
                }
                if (isLastMacroSplit) {
                    splitConfig.put(LAST_SPLIT_KEY, "true");
                }
                splits.add(
                    FileSplit.withReadSchema(
                        "file",
                        filePath,
                        start,
                        end - start,
                        format,
                        splitConfig,
                        partitionValues,
                        columnMapping,
                        readSchema
                    )
                );
            }
            return true;
        } catch (IOException e) {
            LOGGER.warn("Failed to scan block boundaries for [{}], falling back to single split", filePath, e);
            return false;
        }
    }

    /**
     * Attempts to create range-aware splits for columnar formats (e.g. Parquet row groups).
     * The format reader reads file metadata (e.g. Parquet footer) to discover independently
     * readable byte ranges. Returns true if range-aware splits were created.
     */
    private boolean tryRangeAwareSplits(
        StoragePath filePath,
        long fileLength,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<DatasetField> readSchema,
        @Nullable Map<String, DataType> reconciledTypes,
        DeclaredReadSpec declaredReadSpec,
        @Nullable Map<String, DataType> inferredFileTypes,
        @Nullable SourceStatistics fileStatistics,
        @Nullable Map<String, Object> foldedSourceMetadata,
        List<ExternalSplit> splits,
        @Nullable StorageProvider hoistedProvider,
        boolean unknownNativeTypes
    ) {
        if (formatRegistry == null || storageRegistry == null || format == null) {
            return false;
        }

        FormatReader base = null;
        FormatReader configured = null;
        FormatReader reader;
        try {
            base = FormatNameResolver.resolveReader(config, filePath.objectName(), formatRegistry);
            configured = base.withConfig(config);
            reader = blockFactory != null && configured != null ? configured.withBlockFactory(blockFactory) : configured;
        } catch (Exception e) {
            FormatReaders.closeDistinctFrom(configured, base);
            return false;
        }

        try {
            if (reader instanceof RangeAwareFormatReader == false) {
                return false;
            }
            RangeAwareFormatReader rangeReader = (RangeAwareFormatReader) reader;

            // One independently readable unit (one Parquet row group / ORC stripe): discovery would
            // reopen the same footer only to emit a single range. The file-level harvest is that
            // unit's extrema only when it carries column statistics. A slim record still reports
            // readableUnitCount == 1 but has no per-column map; skipping would stamp an empty harvest
            // and filtered MIN/MAX would scan. Those files fall through to discoverSplitRanges.
            // A harvest of 0 rows is final too: a footer open would only return an empty range list.
            if (singleUnitHarvest(fileStatistics) || zeroRows(fileStatistics)) {
                splits.add(
                    harvestSplit(
                        filePath,
                        fileLength,
                        format,
                        config,
                        partitionValues,
                        columnMapping,
                        readSchema,
                        reconciledTypes,
                        declaredReadSpec,
                        inferredFileTypes,
                        fileStatistics,
                        foldedSourceMetadata,
                        implicitNullsFor(reader),
                        unknownNativeTypes,
                        DeclaredTypeCoercions.coercionSupport(reader)
                    )
                );
                return true;
            }

            try {
                StorageProvider provider = resolveProvider(filePath, config, hoistedProvider);
                StorageObject object = newObject(provider, filePath, fileLength, 0L, fileVersion(config));

                List<SplitRange> ranges = rangeReader.discoverSplitRanges(object);
                if (ranges.isEmpty()) {
                    return false;
                }
                addRangeAwareSplits(
                    filePath,
                    fileLength,
                    format,
                    config,
                    partitionValues,
                    columnMapping,
                    readSchema,
                    reconciledTypes,
                    declaredReadSpec,
                    inferredFileTypes,
                    ranges,
                    splits,
                    foldedSourceMetadata,
                    implicitNullsFor(reader),
                    unknownNativeTypes,
                    DeclaredTypeCoercions.coercionSupport(reader)
                );
                return true;
            } catch (IOException e) {
                LOGGER.warn("Failed to discover split ranges for [{}], falling back to single split", filePath, e);
                return false;
            }
        } finally {
            FormatReaders.closeDistinctFrom(reader, base);
            if (configured != reader) {
                FormatReaders.closeDistinctFrom(configured, base);
            }
        }
    }

    /**
     * A footer with no row groups reports row count 0. Range discovery returns nothing for it, so the
     * harvest has to stay on the split: a stat-less whole-file split cannot tell an aggregate that the
     * file's partition value does not occur.
     */
    private static boolean zeroRows(@Nullable SourceStatistics fileStatistics) {
        return fileStatistics != null && fileStatistics.rowCount().orElse(-1L) == 0L;
    }

    /** The whole file as one split that carries the file-level harvest as its statistics. */
    private static FileSplit harvestSplit(
        StoragePath filePath,
        long fileLength,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<DatasetField> readSchema,
        @Nullable Map<String, DataType> reconciledTypes,
        DeclaredReadSpec declaredReadSpec,
        @Nullable Map<String, DataType> inferredFileTypes,
        SourceStatistics fileStatistics,
        @Nullable Map<String, Object> foldedSourceMetadata,
        boolean implicitNulls,
        boolean unknownNativeTypes,
        BiPredicate<DataType, DataType> coercionSupport
    ) {
        Map<String, Object> stats = normalizeSplitStats(
            SourceStatisticsSerializer.embedStatistics(Map.of(), fileStatistics),
            readSchema,
            reconciledTypes,
            declaredReadSpec,
            inferredFileTypes,
            foldedSourceMetadata,
            implicitNulls,
            unknownNativeTypes,
            coercionSupport
        );
        return FileSplit.withStatisticsAndReadSchema(
            "file",
            filePath,
            0,
            fileLength,
            format,
            wholeFileSplitConfig(config),
            partitionValues,
            columnMapping,
            stats,
            readSchema
        );
    }

    /** A one-unit harvest can skip a second footer open only when it still carries column stats. */
    private static boolean singleUnitHarvest(@Nullable SourceStatistics fileStatistics) {
        if (fileStatistics == null || fileStatistics.readableUnitCount().orElse(-1) != 1) {
            return false;
        }
        Optional<Map<String, SourceStatistics.ColumnStatistics>> columns = fileStatistics.columnStatistics();
        return columns.isPresent() && columns.get().isEmpty() == false;
    }

    private void tryRangeAwareSplitsAsync(
        FileTask task,
        @Nullable StorageProvider hoistedProvider,
        Executor fanOut,
        @Nullable WarmingGate warmingGate,
        ActionListener<List<ExternalSplit>> listener
    ) {
        if (formatRegistry == null || storageRegistry == null || task.format() == null) {
            listener.onResponse(null);
            return;
        }
        boolean propagateIoFailure = warmingGate != null;
        FormatReader base = null;
        FormatReader configured = null;
        FormatReader reader = null;
        try {
            base = FormatNameResolver.resolveReader(task.config(), task.filePath().objectName(), formatRegistry);
            configured = base.withConfig(task.config());
            reader = blockFactory != null && configured != null ? configured.withBlockFactory(blockFactory) : configured;
        } catch (Throwable t) {
            FormatReaders.closeDistinctFrom(reader, base);
            if (configured != reader) {
                FormatReaders.closeDistinctFrom(configured, base);
            }
            if (t instanceof Exception) {
                listener.onResponse(null);
                return;
            }
            listener.onFailure(new ElasticsearchException("Failed to discover splits", t));
            if (t instanceof Error err) {
                throw err;
            }
            return;
        }
        final FormatReader closeBase = base;
        final FormatReader closeConfigured = configured;
        final FormatReader closeReader = reader;
        ActionListener<List<ExternalSplit>> closing = ActionListener.runAfter(listener, () -> {
            FormatReaders.closeDistinctFrom(closeReader, closeBase);
            if (closeConfigured != closeReader) {
                FormatReaders.closeDistinctFrom(closeConfigured, closeBase);
            }
        });
        if (reader instanceof RangeAwareFormatReader == false) {
            closing.onResponse(null);
            return;
        }
        RangeAwareFormatReader rangeReader = (RangeAwareFormatReader) reader;
        if (zeroRows(task.statistics())) {
            closing.onResponse(
                List.of(
                    harvestSplit(
                        task.filePath(),
                        task.fileLength(),
                        task.format(),
                        task.config(),
                        task.partitionValues(),
                        task.columnMapping(),
                        task.readSchema(),
                        task.reconciledTypes(),
                        task.declaredReadSpec(),
                        task.inferredFileTypes(),
                        task.statistics(),
                        task.foldedSourceMetadata(),
                        implicitNullsFor(reader),
                        task.unknownNativeTypes(),
                        DeclaredTypeCoercions.coercionSupport(reader)
                    )
                )
            );
            return;
        }
        try {
            StorageProvider provider = resolveProvider(task.filePath(), task.config(), hoistedProvider);
            StorageObject object = BudgetedStorageProvider.wrapObject(
                newObject(provider, task.filePath(), task.fileLength(), 0L, fileVersion(task.config())),
                warmingGate
            );
            rangeReader.discoverSplitRangesAsync(object, fanOut, ActionListener.wrap(ranges -> {
                runRecordingDiscoveryCpu(() -> {
                    if (ranges == null || ranges.isEmpty()) {
                        closing.onResponse(null);
                        return;
                    }
                    try {
                        List<ExternalSplit> splits = new ArrayList<>(ranges.size());
                        addRangeAwareSplits(
                            task.filePath(),
                            task.fileLength(),
                            task.format(),
                            task.config(),
                            task.partitionValues(),
                            task.columnMapping(),
                            task.readSchema(),
                            task.reconciledTypes(),
                            task.declaredReadSpec(),
                            task.inferredFileTypes(),
                            ranges,
                            splits,
                            task.foldedSourceMetadata(),
                            implicitNullsFor(closeReader),
                            task.unknownNativeTypes(),
                            DeclaredTypeCoercions.coercionSupport(closeReader)
                        );
                        closing.onResponse(splits);
                    } catch (Throwable t) {
                        closing.onFailure(t instanceof Exception e ? e : new ElasticsearchException("Failed to discover splits", t));
                        if (t instanceof Error err) {
                            throw err;
                        }
                    }
                });
            }, e -> {
                if (propagateIoFailure == false
                    && ExceptionsHelper.unwrap(e, IllegalArgumentException.class) == null
                    && ExceptionsHelper.unwrap(e, IOException.class) != null) {
                    LOGGER.warn("Failed to discover split ranges for [{}], falling back to single split", task.filePath(), e);
                    closing.onResponse(null);
                } else {
                    closing.onFailure(e);
                }
            }));
        } catch (Throwable t) {
            closing.onFailure(t instanceof Exception e ? e : new ElasticsearchException("Failed to discover splits", t));
            if (t instanceof Error err) {
                throw err;
            }
        }
    }

    private static void addRangeAwareSplits(
        StoragePath filePath,
        long fileLength,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<DatasetField> readSchema,
        @Nullable Map<String, DataType> reconciledTypes,
        DeclaredReadSpec declaredReadSpec,
        @Nullable Map<String, DataType> inferredFileTypes,
        List<SplitRange> ranges,
        List<ExternalSplit> splits,
        @Nullable Map<String, Object> foldedSourceMetadata,
        boolean implicitNulls,
        boolean unknownNativeTypes,
        BiPredicate<DataType, DataType> coercionSupport
    ) {
        Map<String, Object> splitConfig = new HashMap<>(config);
        splitConfig.put(RANGE_SPLIT_KEY, "true");
        splitConfig.put(FILE_LENGTH_KEY, Long.toString(fileLength));

        for (SplitRange range : ranges) {
            Map<String, Object> normalized = normalizeRangeStats(
                range,
                readSchema,
                reconciledTypes,
                declaredReadSpec,
                inferredFileTypes,
                foldedSourceMetadata,
                implicitNulls,
                unknownNativeTypes,
                coercionSupport
            );
            var compact = cachedCompactRangeStats(range, normalized);
            if (compact != null) {
                splits.add(
                    FileSplit.withSplitStats(
                        "file",
                        filePath,
                        range.offset(),
                        range.length(),
                        format,
                        splitConfig,
                        partitionValues,
                        columnMapping,
                        compact,
                        readSchema
                    )
                );
                continue;
            }
            splits.add(
                FileSplit.withStatisticsAndReadSchema(
                    "file",
                    filePath,
                    range.offset(),
                    range.length(),
                    format,
                    splitConfig,
                    partitionValues,
                    columnMapping,
                    normalized,
                    readSchema
                )
            );
        }
    }

    @Nullable
    private static Map<String, Object> normalizeRangeStats(
        SplitRange range,
        @Nullable List<DatasetField> readSchema,
        @Nullable Map<String, DataType> reconciledTypes,
        DeclaredReadSpec declaredReadSpec,
        @Nullable Map<String, DataType> inferredFileTypes,
        @Nullable Map<String, Object> foldedSourceMetadata,
        boolean implicitNulls,
        boolean unknownNativeTypes,
        BiPredicate<DataType, DataType> coercionSupport
    ) {
        // A cold first_file_wins sibling has no types captured at resolution. Interpret its stats in the
        // file's own types from the footer; other paths keep their captured (or deliberately absent) types.
        Map<String, DataType> fileTypes = unknownNativeTypes ? range.fileColumnTypes() : inferredFileTypes;
        return normalizeSplitStats(
            range.statistics().isEmpty() ? null : range.statistics(),
            readSchema,
            reconciledTypes,
            declaredReadSpec,
            fileTypes,
            foldedSourceMetadata,
            implicitNulls,
            unknownNativeTypes && fileTypes == null,
            coercionSupport
        );
    }

    @Nullable
    private static org.elasticsearch.xpack.esql.datasources.SplitStats cachedCompactRangeStats(
        SplitRange range,
        @Nullable Map<String, Object> normalized
    ) {
        // Reuse the compact stats only when normalization left the raw footer stats unchanged.
        return normalized == (range.statistics().isEmpty() ? null : range.statistics())
            && range.splitStats() instanceof org.elasticsearch.xpack.esql.datasources.SplitStats compact ? compact : null;
    }

    /**
     * Normalizes raw footer statistics (the {@code _stats.*} map) for stamping onto a split: applies the
     * declared-overlay rekey/poison when a declaration ran, unit-normalizes values to the reconciled query
     * types, reapplies the FIRST_FILE_WINS rewrite or unsigned encode against this file's read schema,
     * then copies fold-level unservability from {@code foldedSourceMetadata}. Returns {@code null} for
     * absent/empty stats. Shared by the per-range path and the single-unit discovery skip in
     * {@link #tryRangeAwareSplits} so both stamp identical stats for one unit.
     */
    @Nullable
    private static Map<String, Object> normalizeSplitStats(
        @Nullable Map<String, Object> rawStats,
        @Nullable List<DatasetField> readSchema,
        @Nullable Map<String, DataType> reconciledTypes,
        DeclaredReadSpec declaredReadSpec,
        @Nullable Map<String, DataType> inferredFileTypes,
        @Nullable Map<String, Object> foldedSourceMetadata,
        boolean implicitNulls,
        boolean unknownNativeTypes,
        BiPredicate<DataType, DataType> coercionSupport
    ) {
        Map<String, Object> stats = rawStats == null || rawStats.isEmpty() ? null : rawStats;
        if (stats == null) {
            return stats;
        }
        if (unknownNativeTypes) {
            stats = SourceStatisticsSerializer.overlayPinnedColumnsOnStats(
                stats,
                ExternalSourceResolver.fileBackedPhysicalColumns(readSchema, declaredReadSpec),
                false
            );
        }
        if (readSchema == null || reconciledTypes == null) {
            // Align against the read schema the reader is pinned to, not the unified type:
            // UNION_BY_NAME widens DATETIME+DATE_NANOS in the output and converts after the read.
            stats = ExternalSourceResolver.alignHarvestWithAnchorTypes(
                stats,
                inferredFileTypes,
                readSchema != null ? attributesToTypeMap(readSchema) : null,
                implicitNulls,
                declaredReadSpec.declaredTypeColumns(),
                coercionSupport
            );
            return SourceStatisticsSerializer.alignHarvestWithFold(stats, foldedSourceMetadata);
        }
        stats = withoutUnsupportedCounts(stats, reconciledTypes);
        // Type authority for the raw footer values. Prefer inferredFileTypes when set (pre-pin / pre-overlay):
        // a text UNION_BY_NAME pin stores the reconciled type on readSchema, which would make
        // file == reconciled and skip the LONG->DOUBLE convert. Fall back to readSchema when nothing
        // retyped this file. A declaration overlays readSchema, so the branch below rekeys and poisons
        // before normalizing with the inferred types.
        Map<String, DataType> statsFileTypes;
        if (declaredReadSpec.isEmpty()) {
            statsFileTypes = undeclaredStatsFileTypes(readSchema, inferredFileTypes);
        } else {
            // S1 boundary, split edition. Rekey the `path` renames (a pure move changes no value, so rekeyed
            // stats stay exact) and poison declared-retyped / date-format columns (the scan's per-value
            // coercion makes pre-coercion stats untrustworthy), BEFORE unit-normalizing. Exact epoch_second /
            // epoch_millis on INTEGER/LONG are rescaled into the declared unit and unpoisoned.
            Map<String, String> physicalToLogical = PhysicalNames.inverse(declaredReadSpec.renames());
            Set<String> poison = new HashSet<>(declaredReadSpec.dateFormats().keySet());
            Set<String> unpoisoned = Set.of();
            if (inferredFileTypes != null) {
                Map<String, DataType> overlaidTypes = attributesToTypeMap(readSchema); // logical, declared types
                for (String logical : declaredReadSpec.declaredTypeColumns()) {
                    String physical = declaredReadSpec.renames().getOrDefault(logical, logical);
                    DataType inferredType = inferredFileTypes.get(physical);
                    // Absent from THIS file (lenient union-by-name overlay skipped it): no footer stat exists
                    // for it here either, so nothing to poison.
                    if (inferredType != null && inferredType != overlaidTypes.get(logical)) {
                        poison.add(logical);
                    }
                }
                SourceStatisticsSerializer.EpochRescale rescale = SourceStatisticsSerializer.rescaleDeclaredEpochColumns(
                    stats,
                    physicalToLogical,
                    SourceStatisticsSerializer.epochScales(declaredReadSpec.dateFormats(), overlaidTypes),
                    inferredFileTypes
                );
                stats = rescale.stats();
                unpoisoned = rescale.unpoisoned();
                poison.removeAll(unpoisoned);
                stats = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(stats, physicalToLogical, poison);
                // Inferred file types, rekeyed to logical so they align with the rekeyed stats + reconciledTypes.
                statsFileTypes = new HashMap<>(inferredFileTypes.size());
                for (Map.Entry<String, DataType> e : inferredFileTypes.entrySet()) {
                    statsFileTypes.put(physicalToLogical.getOrDefault(e.getKey(), e.getKey()), e.getValue());
                }
                // Pin unpoisoned names to the declared type so DATETIME+DATE_NANOS union conversion sees
                // DATETIME (millis→nanos ×1e6), not LONG (identity fallthrough, millis served as nanos).
                for (String logical : unpoisoned) {
                    DataType declaredType = overlaidTypes.get(logical);
                    if (declaredType != null) {
                        statsFileTypes.put(logical, declaredType);
                    }
                }
            } else {
                // No captured inference: cannot prove INTEGER/LONG, so every declared column stays poisoned.
                poison.addAll(declaredReadSpec.declaredTypeColumns());
                stats = SourceStatisticsSerializer.overlayDeclaredSchemaOnStats(stats, physicalToLogical, poison);
                statsFileTypes = attributesToTypeMap(readSchema);
            }
            stats = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, statsFileTypes, reconciledTypes);
            stats = ExternalSourceResolver.alignHarvestWithAnchorTypes(
                stats,
                statsFileTypes,
                attributesToTypeMap(readSchema),
                implicitNulls,
                declaredReadSpec.declaredTypeColumns(),
                coercionSupport
            );
            Map<String, Object> beforeFold = stats;
            stats = SourceStatisticsSerializer.alignHarvestWithFold(stats, foldedSourceMetadata);
            // Dataset-level poison must not wipe per-split epoch bounds and counts this file independently verified.
            return SourceStatisticsSerializer.restoreVerifiedColumnStats(stats, beforeFold, unpoisoned);
        }
        // Footer stats are in each file's LOCAL unit/representation (footer or inferred types, not a
        // pinned or unified type); normalize to the reconciled query type so the split-filter classifier
        // and the filtered merge compare/serve in ONE unit across mixed DATETIME(millis)/DATE_NANOS(nanos)
        // files and LONG/INTEGER files reconciled to DOUBLE, not unit-blind. A non-normalizable
        // representation safe-misses via the marker.
        stats = SourceStatisticsSerializer.normalizeStatsToReconciled(stats, statsFileTypes, reconciledTypes);
        // FIRST_FILE_WINS pins every file to the anchor, so readSchema is the planner type the
        // footer reader null-fills against. UNION_BY_NAME keeps the per-file footer type on
        // readSchema and converts afterwards; comparing against reconciledTypes would treat a
        // representable DATETIME→DATE_NANOS widen as unrepresentable and rewrite the harvest
        // to value_count=0.
        stats = ExternalSourceResolver.alignHarvestWithAnchorTypes(
            stats,
            statsFileTypes,
            attributesToTypeMap(readSchema),
            implicitNulls,
            declaredReadSpec.declaredTypeColumns(),
            coercionSupport
        );
        return SourceStatisticsSerializer.alignHarvestWithFold(stats, foldedSourceMetadata);
    }

    /**
     * {@code stats} without the columns the query has as unsupported. Their counts are of values every row reads as null.
     * Returns {@code stats} itself when it counts no such column, so the caller can keep what it built from it.
     */
    private static Map<String, Object> withoutUnsupportedCounts(Map<String, Object> stats, Map<String, DataType> reconciledTypes) {
        Set<String> counted = new HashSet<>();
        for (Map.Entry<String, DataType> column : reconciledTypes.entrySet()) {
            if (column.getValue() == DataType.UNSUPPORTED
                && (stats.containsKey(SourceStatisticsSerializer.columnNullCountKey(column.getKey()))
                    || stats.containsKey(SourceStatisticsSerializer.columnValueCountKey(column.getKey())))) {
                counted.add(column.getKey());
            }
        }
        return SourceStatisticsSerializer.removeColumnStatFamilies(stats, counted, false);
    }

    /**
     * Footer implicit-nulls for this file's configured reader, including an extensionless object
     * with an explicit {@code format}. An unresolvable reader answers {@code false}: this flag
     * licenses rewriting a present harvest to {@code value_count = 0}, so guessing footer
     * behavior would manufacture an undercount.
     */
    private boolean implicitNullsFor(FileTask task) {
        FormatReader reader = resolveConfiguredReader(task.filePath(), task.config());
        return reader != null && implicitNullsFor(reader);
    }

    private static boolean implicitNullsFor(FormatReader reader) {
        return reader.aggregatePushdownSupport().appliesImplicitNullsForAbsentColumn();
    }

    /**
     * Decides how a file's record boundaries near {@code targetStrideBytes} are to be found and, if they can be,
     * returns everything needed to find them and build the splits, including which of the two walks applies; see
     * {@link DeferredNewlineSplits}. Performs <b>no I/O</b>: for a strided splitter the probe positions are pure
     * arithmetic, so the caller is free to run the probes later and concurrently with other files' probes.
     * <p>
     * Returns {@code null} for every file the caller should read whole, which is both a file that is no
     * macro-split candidate at all and a strided one whose offsets all fall within a minimum segment of
     * end-of-file. Those are one answer rather than two because they call for the same split, and telling them
     * apart downstream would mean carrying a descriptor that describes nothing to cut.
     */
    @Nullable
    private DeferredNewlineSplits newlineMacroSplitCandidate(
        FileTask task,
        long targetStrideBytes,
        @Nullable StorageProvider hoistedProvider,
        @Nullable FormatReader reader
    ) throws IOException {
        long fileLength = task.fileLength();
        if (formatRegistry == null || storageRegistry == null || targetStrideBytes <= 0 || fileLength <= targetStrideBytes) {
            return null;
        }
        if (isNewlineMacroSplitCandidateExtension(task.format()) == false) {
            return null;
        }
        // Reuses the reader resolved once in processFileForSplits (config-aware; see resolveConfiguredReader).
        if (reader == null) {
            return null;
        }
        if (reader instanceof CompressionDelegatingFormatReader) {
            return null;
        }
        if (reader instanceof SegmentableFormatReader == false) {
            return null;
        }
        SegmentableFormatReader segmentableReader = (SegmentableFormatReader) reader;
        RecordSplitter splitter = segmentableReader.recordSplitter(task.maxRecordBytes());
        long minSegment = segmentableReader.minimumSegmentSize();
        boolean strided = splitter.supportsStridedProbing();
        // A strided splitter probes fixed offsets, so its positions are known here without reading anything.
        // The sequential walk chooses its own as it goes, so it carries none.
        List<Long> positions = strided ? RecordBoundaryProbe.stridedPositions(fileLength, targetStrideBytes, minSegment) : List.of();
        if (strided && positions.isEmpty()) {
            return null;
        }
        StorageProvider provider = resolveProvider(task.filePath(), task.config(), hoistedProvider);
        StorageObject object = newObject(provider, task.filePath(), fileLength, 0L, fileVersion(task.config()));
        return new DeferredNewlineSplits(task, object, splitter, minSegment, targetStrideBytes, positions);
    }

    /**
     * The stride every file of a query is cut at: the requested one, or the wider one that keeps the query
     * within {@code maxSplitProbes} record-boundary probes.
     * <p>
     * Consecutive probe offsets are a stride apart on both walks (the strided one probes
     * {@code stride, 2 * stride, ...}, the proven one resumes a stride past each boundary it finds), so a file
     * costs about {@code fileLength / stride} probes and the files being cut collectively cost
     * {@code probedFileBytes / stride}. Dividing by the budget therefore yields the stride at which they spend
     * exactly it. It bounds the offsets, not the spans they resolve to, which come out a stride apart only
     * approximately; see {@link RecordBoundaryProbe#reduce}.
     * <p>
     * {@code probedFileBytes} counts the files that exceed the <em>requested</em> stride, and widening can only
     * take a file below the stride, where it becomes a single whole-file split that costs no probe at all. The
     * budget is thus an upper bound on the probes actually issued, and errs towards spending less than it.
     * <p>
     * It is an estimate off the file extension, not off the reader each file resolves to, so a candidate
     * extension whose reader turns out to be unsplittable is counted even though it issues no probe. That only
     * widens the stride, and only in a scan whose candidate bytes already exceed {@code maxSplitProbes}
     * strides; resolving a reader per file to sharpen it would cost more than the coarser cut does.
     * <p>
     * Widening rather than failing keeps a {@code target_split_size} that suits most of a scan from being
     * rejected because the scan as a whole is large. Logging that the size asked for is not the size in use is
     * the caller's to do, so that this stays arithmetic the caller can evaluate without emitting anything.
     *
     * @param maxSplitProbes the probes this query may issue, from {@link #CONFIG_MAX_SPLIT_PROBES}
     */
    private static long strideBoundedByProbeBudget(long requestedStrideBytes, long probedFileBytes, int maxSplitProbes) {
        return Math.max(requestedStrideBytes, Math.ceilDiv(probedFileBytes, maxSplitProbes));
    }

    /**
     * Builds a candidate file's splits from its resolved macro-split starts: one contiguous split per boundary,
     * the last extending to end-of-file, each stamped so the read side can tell where it sits in the file.
     * Falls back to a single whole-file split when no usable boundary was found.
     * <p>
     * That fallback is silent here because a single start does not say why there was only one, and this method
     * cannot see the walk that produced it: a file whose one boundary would have left a short tail and a file no
     * probe could cut arrive here identically. Only the caller holds the walk's own account of what it found, so
     * reporting a file that was cut into less than it asked for is left to {@link SplitShortfall}.
     */
    private static List<ExternalSplit> buildNewlineMacroSplits(DeferredNewlineSplits deferred, List<Long> starts) {
        FileTask task = deferred.task();
        long fileLength = task.fileLength();
        Map<String, Object> config = task.config();
        if (starts.size() <= 1) {
            return List.of(
                wholeFileSplit(
                    task.filePath(),
                    fileLength,
                    task.format(),
                    config,
                    task.partitionValues(),
                    task.columnMapping(),
                    task.readSchema()
                )
            );
        }
        List<ExternalSplit> splits = new ArrayList<>(starts.size());
        for (int i = 0; i < starts.size(); i++) {
            long start = starts.get(i);
            long end = (i + 1 < starts.size()) ? starts.get(i + 1) : fileLength;
            long length = Math.subtractExact(end, start);
            Map<String, Object> splitConfig = new HashMap<>(config);
            splitConfig.put(RECORD_ALIGNED_MACRO_SPLIT_KEY, "true");
            splitConfig.put(FILE_LENGTH_KEY, Long.toString(fileLength));
            if (i == 0) {
                splitConfig.put(FIRST_SPLIT_KEY, "true");
            }
            if (i == starts.size() - 1) {
                splitConfig.put(LAST_SPLIT_KEY, "true");
            }
            splits.add(
                FileSplit.withReadSchema(
                    "file",
                    task.filePath(),
                    start,
                    length,
                    task.format(),
                    splitConfig,
                    task.partitionValues(),
                    task.columnMapping(),
                    task.readSchema()
                )
            );
        }
        return splits;
    }

    static boolean isNewlineMacroSplitCandidateExtension(@Nullable String format) {
        if (format == null) {
            return false;
        }
        String f = format.toLowerCase(Locale.ROOT);
        return ".ndjson".equals(f) || ".jsonl".equals(f) || ".json".equals(f) || ".csv".equals(f) || ".tsv".equals(f);
    }

    /** Whether this leaf split came from {@link #buildNewlineMacroSplits}. */
    public static boolean isRecordAlignedMacroSplit(FileSplit split) {
        return split != null && "true".equals(split.config().get(RECORD_ALIGNED_MACRO_SPLIT_KEY));
    }

    /**
     * Whether this split covers the start of its file, and so owns the file's leading bytes (a header line,
     * a leading partial record that belongs to no predecessor).
     * <p>
     * Position — where a split sits in its file — is stamped by this class on every split it produces and read
     * back through this method and {@link #isLastInFile}. Deriving it anywhere else risks the two answers
     * drifting apart, which is precisely how a whole-file read came to be treated as "not the last split" and
     * discarded its final record.
     */
    public static boolean isFirstInFile(FileSplit split) {
        return split != null && ("true".equals(split.config().get(FIRST_SPLIT_KEY)) || split.offset() == 0);
    }

    /**
     * Whether this split covers the end of its file, and so owns the file's trailing bytes. Readers key their
     * record-boundary protocol off this: a split that is not last drops its trailing partial record because the
     * next split re-reads those bytes, while a last split must keep it — nothing else will read it.
     * <p>
     * See {@link #isFirstInFile} on why position is derived here and nowhere else.
     */
    public static boolean isLastInFile(FileSplit split) {
        return split != null && ("true".equals(split.config().get(LAST_SPLIT_KEY)) || legacyUnstampedWholeFile(split));
    }

    /**
     * Recognises a whole-file split produced before this class stamped position keys, so a data node still reads
     * such a split correctly during a rolling upgrade. Splits are built on the coordinator and sent to data nodes,
     * so an older coordinator emits no position keys at all.
     * <p>
     * This is the only place an absent LAST-position key is interpreted, and it is BWC-only: delete it once no
     * supported coordinator predates the stamping. (An absent FIRST key is read from {@code offset() == 0}
     * permanently and by design — range splits carry no position keys at all and rely on it.) It recognises
     * legacy shapes by ruling out every protocol that
     * implies a split covers part of a file, which is sound only because that list is closed over the producers
     * in this class as of the stamping change — <b>a new split shape must stamp its position keys</b> rather than
     * rely on being absent from this list.
     */
    private static boolean legacyUnstampedWholeFile(FileSplit split) {
        Map<String, Object> config = split.config();
        return split.offset() == 0
            && "true".equals(config.get(RECORD_ALIGNED_MACRO_SPLIT_KEY)) == false
            && "true".equals(config.get(COMPRESSED_OFFSET_SPLIT_KEY)) == false
            && "true".equals(config.get(RANGE_SPLIT_KEY)) == false;
    }

    private boolean tryIndexedSplits(
        IndexedDecompressionCodec indexedCodec,
        StoragePath filePath,
        long fileLength,
        String format,
        Map<String, Object> config,
        Map<String, Object> partitionValues,
        @Nullable ColumnMapping columnMapping,
        @Nullable List<DatasetField> readSchema,
        List<ExternalSplit> splits,
        @Nullable StorageProvider hoistedProvider
    ) {
        try {
            StorageProvider provider = resolveProvider(filePath, config, hoistedProvider);
            StorageObject object = newObject(provider, filePath, fileLength, 0L, fileVersion(config));

            if (indexedCodec.hasIndex(object) == false) {
                return false;
            }

            FrameIndex index = indexedCodec.readIndex(object);
            List<FrameIndex.FrameEntry> frames = index.frames();
            if (frames.isEmpty()) {
                splits.add(wholeFileSplit(filePath, fileLength, format, config, partitionValues, columnMapping, readSchema));
                return true;
            }

            // Group frames into macro-splits targeting DEFAULT_MACRO_SPLIT_TARGET
            long accumulated = 0;
            long groupStart = frames.get(0).compressedOffset();
            int splitCount = 0;

            for (int i = 0; i < frames.size(); i++) {
                FrameIndex.FrameEntry frame = frames.get(i);
                accumulated += frame.compressedSize();
                boolean isLast = (i == frames.size() - 1);

                if (accumulated >= DEFAULT_MACRO_SPLIT_TARGET || isLast) {
                    long groupEnd = frame.compressedOffset() + frame.compressedSize();
                    Map<String, Object> splitConfig = new HashMap<>(config);
                    splitConfig.put(COMPRESSED_OFFSET_SPLIT_KEY, "true");
                    splitConfig.put(FILE_LENGTH_KEY, Long.toString(fileLength));
                    if (splitCount == 0) {
                        splitConfig.put(FIRST_SPLIT_KEY, "true");
                    }
                    if (isLast) {
                        splitConfig.put(LAST_SPLIT_KEY, "true");
                    }
                    splits.add(
                        FileSplit.withReadSchema(
                            "file",
                            filePath,
                            groupStart,
                            groupEnd - groupStart,
                            format,
                            splitConfig,
                            partitionValues,
                            columnMapping,
                            readSchema
                        )
                    );
                    splitCount++;
                    accumulated = 0;
                    if (isLast == false) {
                        groupStart = frames.get(i + 1).compressedOffset();
                    }
                }
            }
            return true;
        } catch (IOException e) {
            LOGGER.warn("Failed to read frame index for [{}], falling back", filePath, e);
            return false;
        }
    }

    /**
     * Resolves the {@link StorageProvider} to use for a single-file operation.
     * Returns the hoisted inline-config lease when present; empty-config reads use the
     * registry default. A missing hoist with non-empty config is a programming error
     * (creating a provider here would leak a pool lease). Unreachable when the hoist
     * in {@code discoverSplits} ran; fails as {@link AssertionError}, not a user ISE.
     */
    private StorageProvider resolveProvider(StoragePath filePath, Map<String, Object> config, @Nullable StorageProvider hoistedProvider) {
        if (hoistedProvider != null) {
            return hoistedProvider;
        }
        if (config != null && carriesQueryConfig(config)) {
            throw new AssertionError("inline-config split discovery requires a hoisted storage provider");
        }
        return storageRegistry.provider(filePath);
    }

    /**
     * Whether a config carries query options. A file's version is internal bookkeeping, not an option: a query with no
     * {@code WITH} options has no hoisted provider, and its files must still resolve through the registry default.
     */
    static boolean carriesQueryConfig(Map<String, Object> config) {
        return config.size() > (config.containsKey(FILE_VERSION_KEY) ? 1 : 0);
    }

    /**
     * Groups consecutive block boundary indices into macro-splits, each targeting
     * approximately {@code targetSize} compressed bytes. Returns an array of
     * {@code [firstBlockIndex, lastBlockIndex]} pairs (inclusive).
     */
    static int[][] groupBoundaries(long[] boundaries, long fileLength, long targetSize) {
        if (boundaries.length == 0) {
            return new int[0][];
        }
        if (boundaries.length == 1) {
            return new int[][] { { 0, 0 } };
        }

        List<int[]> groups = new ArrayList<>();
        int groupStart = 0;

        for (int i = 1; i < boundaries.length; i++) {
            long groupSpan = boundaries[i] - boundaries[groupStart];
            if (groupSpan >= targetSize) {
                groups.add(new int[] { groupStart, i - 1 });
                groupStart = i;
            }
        }
        // Last group
        groups.add(new int[] { groupStart, boundaries.length - 1 });

        return groups.toArray(new int[0][]);
    }

    /**
     * Resolves the effective target split size from the config map, falling back to the
     * constructor-provided value. Delegates to {@link ByteSizeValue#parseBytesSizeValue} for
     * unit parsing (accepts {@code "64mb"}, {@code "1gb"}, {@code "1024b"}, etc.).
     * Unitless values (e.g. {@code "1024"}) are rejected — a unit suffix is always required.
     *
     * <p>{@code ByteSizeValue} throws {@link org.elasticsearch.ElasticsearchParseException}
     * on malformed input — an {@link org.elasticsearch.ElasticsearchException} subclass that
     * {@code SplitDiscoveryPhase} already handles without wrapping.
     */
    private long resolveTargetSplitSize(Map<String, Object> config) {
        if (config == null) {
            return targetSplitSizeBytes;
        }
        Object value = config.get(CONFIG_TARGET_SPLIT_SIZE);
        if (value == null) {
            return targetSplitSizeBytes;
        }
        String s = value.toString().trim();
        if (s.isEmpty()) {
            return targetSplitSizeBytes;
        }
        return validateTargetSplitSize(s);
    }

    /**
     * Parses and validates an already-trimmed {@code target_split_size} value, returning the size in
     * bytes. Shared by the query path ({@link #resolveTargetSplitSize}) and the dataset CRUD validator
     * so both accept exactly the same inputs. The caller owns trimming and the null/empty fallback to a
     * default; this method always parses.
     *
     * @throws org.elasticsearch.ElasticsearchParseException if the unit suffix is missing or malformed
     * @throws IllegalArgumentException                      if the resulting size is not positive
     */
    public static long validateTargetSplitSize(String value) {
        long result = ByteSizeValue.parseBytesSizeValue(value, CONFIG_TARGET_SPLIT_SIZE).getBytes();
        Check.clientError(result > 0, "Invalid value for [{}]: [{}]; must be positive", CONFIG_TARGET_SPLIT_SIZE, value);
        return result;
    }

    /**
     * Resolves the bytes each of this query's record-boundary probes may read, falling back to
     * {@link RecordBoundaryProbe#DEFAULT_SPLIT_PROBE_WINDOW}. The default lives on the constant rather than on a
     * field of this provider because every constructor overload would otherwise have to carry a value none of
     * them has anything to say about.
     */
    private static long resolveSplitProbeWindow(Map<String, Object> config) {
        if (config == null) {
            return RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW;
        }
        Object value = config.get(CONFIG_SPLIT_PROBE_WINDOW);
        if (value == null) {
            return RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW;
        }
        String s = value.toString().trim();
        if (s.isEmpty()) {
            return RecordBoundaryProbe.DEFAULT_SPLIT_PROBE_WINDOW;
        }
        return validateSplitProbeWindow(s);
    }

    /**
     * Parses and validates an already-trimmed {@code split_probe_window} value, returning the size in bytes.
     * Shared by the query path ({@link #resolveSplitProbeWindow}) and the dataset CRUD validator so both accept
     * exactly the same inputs. The caller owns trimming and the null/empty fallback to a default; this method
     * always parses.
     *
     * @throws org.elasticsearch.ElasticsearchParseException if the unit suffix is missing or malformed
     * @throws IllegalArgumentException                      if the resulting size is not positive
     */
    public static long validateSplitProbeWindow(String value) {
        long result = ByteSizeValue.parseBytesSizeValue(value, CONFIG_SPLIT_PROBE_WINDOW).getBytes();
        Check.clientError(result > 0, "Invalid value for [{}]: [{}]; must be positive", CONFIG_SPLIT_PROBE_WINDOW, value);
        return result;
    }

    /**
     * Resolves the record-boundary probes this query may issue, falling back to
     * {@link #DEFAULT_MAX_SPLIT_PROBES}.
     */
    private static int resolveMaxSplitProbes(Map<String, Object> config) {
        if (config == null) {
            return DEFAULT_MAX_SPLIT_PROBES;
        }
        Object value = config.get(CONFIG_MAX_SPLIT_PROBES);
        if (value == null) {
            return DEFAULT_MAX_SPLIT_PROBES;
        }
        String s = value.toString().trim();
        if (s.isEmpty()) {
            return DEFAULT_MAX_SPLIT_PROBES;
        }
        return validateMaxSplitProbes(s);
    }

    /**
     * Parses and validates an already-trimmed {@code max_split_probes} value, returning the count. It is a
     * count of reads rather than a size, so it parses as a plain integer and takes no unit suffix, which is what
     * its rejection message says where {@link #validateSplitProbeWindow} says only that the value must be
     * positive. Both reject as client errors, so a bad value for either key answers 400.
     * <p>
     * Unlike the window, this one has a ceiling of its own ({@link #MAX_SPLIT_PROBES_CEILING}) because it is the
     * key that costs planning heap rather than only bytes read.
     *
     * @throws IllegalArgumentException if the value is not an integer, is not positive, or is above the ceiling
     */
    public static int validateMaxSplitProbes(String value) {
        int result;
        try {
            result = Integer.parseInt(value);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(
                Strings.format("Invalid value for [%s]: [%s]; must be a positive integer", CONFIG_MAX_SPLIT_PROBES, value),
                e
            );
        }
        Check.clientError(result > 0, "Invalid value for [{}]: [{}]; must be positive", CONFIG_MAX_SPLIT_PROBES, value);
        Check.clientError(
            result <= MAX_SPLIT_PROBES_CEILING,
            "Invalid value for [{}]: [{}]; must not exceed [{}]",
            CONFIG_MAX_SPLIT_PROBES,
            value,
            MAX_SPLIT_PROBES_CEILING
        );
        return result;
    }

    /**
     * Validates that a dataset's two probe keys do not together ask for more than {@link #MAX_PROBE_BUDGET_BYTES}
     * of reads. Resolves the effective values, defaulting whichever key is absent, because one key on its own is
     * enough to blow the budget against the other's default: a check that skipped absent keys would accept a
     * dataset at registration and then reject every query over it.
     */
    public static void validateProbeBudget(Map<String, Object> config) {
        validateProbeBudget(resolveSplitProbeWindow(config), resolveMaxSplitProbes(config));
    }

    /**
     * Rejects a probe budget above {@link #MAX_PROBE_BUDGET_BYTES}, expressed as the widest window the given
     * probe count leaves room for. The message names a window rather than the product because the product is what
     * the user did not ask for, and dividing also keeps the check itself away from a multiplication that a large
     * enough window would overflow.
     */
    static void validateProbeBudget(long splitProbeWindowBytes, int maxSplitProbes) {
        long widestWindow = MAX_PROBE_BUDGET_BYTES / maxSplitProbes;
        Check.clientError(
            splitProbeWindowBytes <= widestWindow,
            "[{}] of [{}] times [{}] of [{}] exceeds [{}]; lower either (at [{}] probes the window can be at most [{}])",
            CONFIG_SPLIT_PROBE_WINDOW,
            ByteSizeValue.ofBytes(splitProbeWindowBytes),
            CONFIG_MAX_SPLIT_PROBES,
            maxSplitProbes,
            ByteSizeValue.ofBytes(MAX_PROBE_BUDGET_BYTES),
            maxSplitProbes,
            ByteSizeValue.ofBytes(widestWindow)
        );
    }

    /**
     * Returns the Query schema with partition columns removed — those columns' values come from
     * paths, not file bytes, so they don't participate in file-read narrowing.
     */
    static ExternalSchema stripPartitionColumns(ExternalSchema querySchema, @Nullable PartitionMetadata partitionInfo) {
        if (querySchema.isEmpty() || partitionInfo == null || partitionInfo.isEmpty()) {
            return querySchema;
        }
        Set<String> partitionColumns = partitionInfo.partitionColumns().keySet();
        if (partitionColumns.isEmpty()) {
            return querySchema;
        }
        List<DatasetField> filtered = new ArrayList<>(querySchema.size());
        for (DatasetField attr : querySchema) {
            if (partitionColumns.contains(attr.name()) == false) {
                filtered.add(attr);
            }
        }
        if (filtered.size() == querySchema.size()) {
            return querySchema;
        }
        return new ExternalSchema(filtered);
    }

    /**
     * Discovery-only value map for filter evaluation: a fresh copy of the survivor's frozen
     * partition map (hive partitions and {@code _file.*} listing values). Unbound {@code _file.*}
     * keys are dropped, because those names are ordinary data columns and must not prune the
     * listing by storage stat or block a missing-column skip. Bound per-file constants (the
     * standard names, all but {@code _score} null) are overlaid only when a hint names one of
     * them, and only for names bound as metadata in the relation's output, matching the reader.
     * Data columns retain their physical values or missing-column null-fill. The frozen map
     * itself carries hive and {@code _file.*} only.
     */
    private static Map<String, Object> discoveryFilterValues(
        Map<String, Object> partitionValues,
        Set<String> metadataColumnNames,
        boolean overlayPerFileConstants,
        Set<String> unboundFileMetadataNames
    ) {
        Map<String, Object> filterValues = new HashMap<>(partitionValues.size() + ExternalMetadataColumns.PER_FILE_CONSTANT_NAMES.size());
        filterValues.putAll(partitionValues);
        for (String name : unboundFileMetadataNames) {
            filterValues.remove(name);
        }
        if (overlayPerFileConstants) {
            for (Map.Entry<String, Object> constant : ExternalMetadataColumns.extractPerFileConstants().entrySet()) {
                if (metadataColumnNames.contains(constant.getKey())) {
                    filterValues.put(constant.getKey(), constant.getValue());
                }
            }
        }
        return filterValues;
    }

    /**
     * Names from {@code candidates} that a filter references. Empty when nothing matches. Callers pass a
     * set that is already limited to the names this scan should treat as bound.
     */
    private static Set<String> referencedNames(List<Expression> filterHints, Set<String> candidates) {
        if (filterHints.isEmpty() || candidates.isEmpty()) {
            return Set.of();
        }
        Set<String> matched = null;
        for (Expression hint : filterHints) {
            for (Attribute attribute : hint.references()) {
                String name = attribute.name();
                if (candidates.contains(name)) {
                    if (matched == null) {
                        matched = new LinkedHashSet<>();
                    }
                    matched.add(name);
                }
            }
        }
        return matched == null ? Set.of() : matched;
    }

    /** Members of {@code candidates} that are also in {@code bound}. */
    private static Set<String> namesInBoth(Set<String> bound, Set<String> candidates) {
        if (bound.isEmpty() || candidates.isEmpty()) {
            return Set.of();
        }
        Set<String> both = null;
        for (String name : candidates) {
            if (bound.contains(name)) {
                if (both == null) {
                    both = new LinkedHashSet<>();
                }
                both.add(name);
            }
        }
        return both == null ? Set.of() : both;
    }

    /**
     * Returns {@code true} when the file can be skipped because a filter conjunct references a
     * column absent from the file and evaluates to UNKNOWN (which becomes FALSE in WHERE context).
     * <p>
     * Only simple leaf predicates are checked: comparisons ({@code =, !=, <, >, <=, >=}),
     * {@link In}, {@link IsNotNull}, {@link StartsWith}, {@link WildcardLike}, and {@link RLike}.
     * These all evaluate to UNKNOWN/FALSE for a missing column.
     * {@link IsNull} on a missing column evaluates to TRUE (all rows match), so it does NOT
     * trigger a skip.
     * <p>
     * Compound expressions (OR, NOT) and multi-column expressions are conservatively kept.
     *
     * @param filterHints AND-separated filter conjuncts from ancestor FilterExec nodes
     * @param fileColumnNames names of columns present in this file's schema
     * @return {@code true} if the file can be safely skipped
     */
    static boolean skipIfFilterOnMissingColumns(List<Expression> filterHints, Set<String> fileColumnNames) {
        for (Expression conjunct : filterHints) {
            String columnName = extractFilterColumnName(conjunct);
            if (columnName == null) {
                continue;
            }
            if (fileColumnNames.contains(columnName)) {
                continue;
            }
            // Column is missing from this file — determine the skip decision based on predicate type
            if (conjunct instanceof IsNull) {
                // IS NULL on missing column → TRUE (all rows match) → do NOT skip
                continue;
            }
            // All other recognized leaf predicates evaluate to UNKNOWN → FALSE in WHERE context → skip
            return true;
        }
        return false;
    }

    /**
     * Gate A: determines whether {@code SlotListingCoordinator} may start with the page-1
     * speculative hold engaged. Rejects before the initial LIST so rejected queries keep raw
     * {@code holdSpeculativeForPageOne == false} from construction (full BASE overlap).
     *
     * <p>Dormant pending listing/metadata caching: {@code startPagedOrFanOut} currently
     * disables the hold unconditionally in production and there are no production callers.
     */
    boolean evaluateGateA(
        SplitDiscoveryContext context,
        @Nullable PartitionSortKey partitionSortKey,
        List<GlobExpander.Slot> slots,
        PartitionConfig partitionConfig,
        @Nullable TemplatePartitionDetector.WalkLayout templateLayout,
        String glob
    ) {
        if (partitionSortKey == null
            || partitionSortKey.holdEligible() == false
            || partitionSortKey.holdLimit() <= 0
            || partitionSortKey.dataType() == DataType.UNSIGNED_LONG) {
            return false;
        }
        if (context.filterHints().isEmpty() == false || context.filePruningHints().isEmpty() == false || context.filteredLimit()) {
            return false;
        }
        if (slots.isEmpty() || (slots.getFirst() instanceof GlobExpander.Slot.Folder) == false) {
            return false;
        }
        GlobExpander.Slot.Folder firstFolder = (GlobExpander.Slot.Folder) slots.getFirst();
        if (HivePartitionFolderOrder.isNonNullTypedFolder(
            firstFolder,
            partitionSortKey,
            partitionConfig.declaredTypes(),
            templateLayout
        ) == false) {
            return false;
        }
        if (partitionSortKey.nullsFirst()) {
            for (GlobExpander.Slot slot : slots) {
                if (slot instanceof GlobExpander.Slot.Folder folder
                    && HivePartitionFolderOrder.isNonNullTypedFolder(
                        folder,
                        partitionSortKey,
                        partitionConfig.declaredTypes(),
                        templateLayout
                    ) == false) {
                    return false;
                }
            }
        }
        return isExactFooterNoDropReader(context, glob);
    }

    private boolean isExactFooterNoDropReader(SplitDiscoveryContext context, String glob) {
        if (formatRegistry == null) {
            return false;
        }
        Map<String, Object> config = context.config();
        Object rawFormat = config.get("format");
        FormatReader base = null;
        if (rawFormat instanceof String s && s.isEmpty() == false) {
            try {
                base = formatRegistry.byName(s);
            } catch (RuntimeException e) {
                return false;
            }
            if (base == null) {
                return false;
            }
        } else {
            String sourceType = context.metadata().sourceType();
            if (sourceType != null && sourceType.isEmpty() == false) {
                try {
                    base = formatRegistry.byName(sourceType);
                } catch (RuntimeException ignored) {
                    base = null;
                }
            }
            if (base == null) {
                int dot = glob.lastIndexOf('.');
                if (dot >= 0 && dot + 1 < glob.length()) {
                    try {
                        base = formatRegistry.byName(glob.substring(dot + 1));
                    } catch (RuntimeException ignored) {
                        base = null;
                    }
                }
            }
        }
        if (base == null) {
            return false;
        }
        FormatReader reader;
        try {
            FormatReader configured = base.withConfig(config);
            reader = configured != null ? configured : base;
        } catch (RuntimeException e) {
            return false;
        }
        if ((reader instanceof RangeAwareFormatReader) == false) {
            return false;
        }
        ErrorPolicy policy = ErrorPolicy.forReader(config, reader);
        return policy.mode() == ErrorPolicy.Mode.FAIL_FAST
            && (context.declaredReadSpec() == null || context.declaredReadSpec().dropsRowsOnCoercionFailure(policy) == false);
    }

    /**
     * Gate B: returns {@code true} iff {@code splits} prove at least {@code limit} surviving
     * non-overlapping rows using existing planned {@link SplitStats#rowCount()} values without
     * reading extra footers. Rejects empty pages, non-{@link FileSplit} entries (including
     * composite splits), missing or negative row counts, duplicate non-range file paths (to avoid
     * double-counting whole-file totals), mixed range and whole-file splits for the same path, and
     * overlapping or invalid byte ranges on {@link #RANGE_SPLIT_KEY} splits. Uses saturating math
     * with early stop at {@code limit}.
     */
    static boolean hasSufficientPageOneRows(List<ExternalSplit> splits, int limit) {
        if (limit <= 0 || splits.isEmpty()) {
            return false;
        }
        long covered = 0L;
        Map<StoragePath, List<long[]>> seenByPath = new HashMap<>();
        for (ExternalSplit split : splits) {
            if ((split instanceof FileSplit) == false) {
                return false;
            }
            FileSplit fileSplit = (FileSplit) split;
            StoragePath path = fileSplit.path();
            boolean isRangeSplit = "true".equals(fileSplit.config().get(RANGE_SPLIT_KEY));
            List<long[]> prior = seenByPath.get(path);
            if (isRangeSplit == false) {
                if (prior != null) {
                    // Duplicate whole-file or mixed whole+range split for the same path; fail closed.
                    return false;
                }
                seenByPath.put(path, List.of());
            } else {
                long start = fileSplit.offset();
                long len = fileSplit.length();
                if (start < 0L || len <= 0L || start > Long.MAX_VALUE - len) {
                    return false;
                }
                long end = start + len;
                if (prior == null) {
                    List<long[]> ranges = new ArrayList<>(4);
                    ranges.add(new long[] { start, end });
                    seenByPath.put(path, ranges);
                } else if (prior.isEmpty()) {
                    // Prior whole-file split for the same path; fail closed.
                    return false;
                } else {
                    for (long[] existing : prior) {
                        if (start < existing[1] && existing[0] < end) {
                            return false;
                        }
                    }
                    prior.add(new long[] { start, end });
                }
            }
            SplitStats stats = fileSplit.splitStats();
            long rows = stats == null ? -1L : stats.rowCount();
            if (rows < 0L) {
                return false;
            }
            if (rows >= limit - covered) {
                return true;
            }
            covered += rows;
        }
        return false;
    }

    /**
     * Filter conjuncts that footer min/max may classify. Partition, metadata, and virtual columns are
     * excluded: a payload-absent column reads as all-null in {@link SplitFilterClassifier}, which would
     * drop files that match on a Hive path value or {@code _file.*}. Mixed OR of partition+data is
     * dropped as a whole (conservative keep) rather than classified.
     */
    static List<Expression> dataColumnStatsFilter(SplitDiscoveryContext context) {
        List<Expression> hints = context.filterHints();
        if (hints.isEmpty()) {
            return List.of();
        }
        Set<String> skipNames = new HashSet<>();
        PartitionMetadata partitionInfo = context.partitionInfo();
        if (partitionInfo != null && partitionInfo.isEmpty() == false) {
            skipNames.addAll(partitionInfo.partitionColumns().keySet());
        }
        skipNames.addAll(context.metadataColumnNames());
        List<Expression> data = new ArrayList<>(hints.size());
        for (Expression hint : hints) {
            if (skipForStatsClassification(hint, skipNames)) {
                continue;
            }
            data.add(hint);
        }
        return data.isEmpty() ? List.of() : List.copyOf(data);
    }

    private static boolean skipForStatsClassification(Expression conjunct, Set<String> skipNames) {
        for (Attribute attr : conjunct.references()) {
            if (skipNames.contains(attr.name()) || PushdownPredicates.isVirtualColumn(attr)) {
                return true;
            }
        }
        return false;
    }

    private static PlanResult dropStatsMisses(PlanResult result, List<Expression> statsFilter) {
        if (statsFilter.isEmpty() || result instanceof PlanResult.Splits == false) {
            return result;
        }
        PlanResult.Splits planned = (PlanResult.Splits) result;
        List<ExternalSplit> kept = dropStatsMisses(planned.splits(), statsFilter);
        return kept == planned.splits() ? result : new PlanResult.Splits(kept);
    }

    /**
     * Drops splits whose min/max cannot overlap {@code statsFilter}. Splits without statistics stay
     * (AMBIGUOUS). Footer formats treat an absent column as all-null ({@code implicitNulls=true});
     * text splits typically have no stats and are kept. Package-visible for tests.
     */
    static List<ExternalSplit> dropStatsMisses(List<ExternalSplit> splits, List<Expression> statsFilter) {
        if (statsFilter.isEmpty() || splits.isEmpty()) {
            return splits;
        }
        Expression rewritten = rewriteStatsFilter(statsFilter);
        List<ExternalSplit> kept = null;
        for (int i = 0; i < splits.size(); i++) {
            ExternalSplit split = splits.get(i);
            if (isStatsMiss(rewritten, split.splitStats())) {
                if (kept == null) {
                    kept = new ArrayList<>(splits.subList(0, i));
                }
            } else if (kept != null) {
                kept.add(split);
            }
        }
        return kept == null ? splits : kept;
    }

    private static Expression rewriteStatsFilter(List<Expression> statsFilter) {
        return PushdownLiteralConversion.rewrite(statsFilter.size() == 1 ? statsFilter.getFirst() : Predicates.combineAnd(statsFilter));
    }

    private static boolean isStatsMiss(Expression rewritten, @Nullable SplitStats stats) {
        return stats != null && SplitFilterClassifier.classifyRewritten(rewritten, stats, true) == SplitFilterClassifier.SplitMatch.MISS;
    }

    /** Whether the operand is a literal that is not null, which is what makes a missing column answer false. */
    private static boolean isNonNullLiteral(Expression e) {
        return e instanceof Literal literal && literal.value() != null;
    }

    /**
     * Extracts the single column name from a simple leaf predicate, or {@code null} for
     * compound/multi-column expressions that cannot be evaluated for file skipping.
     */
    private static String extractFilterColumnName(Expression expr) {
        if (expr instanceof BinaryComparison bc) {
            String left = extractColumnName(bc.left());
            String right = extractColumnName(bc.right());
            // Only handle single-column leaf predicates (column op literal)
            if (left != null && bc.right() instanceof Literal) {
                return left;
            }
            if (right != null && bc.left() instanceof Literal) {
                return right;
            }
            return null;
        }
        if (expr instanceof In in) {
            return extractColumnName(in.value());
        }
        if (expr instanceof IsNull isNull) {
            return extractColumnName(isNull.field());
        }
        if (expr instanceof IsNotNull isNotNull) {
            return extractColumnName(isNotNull.field());
        }
        // The multivalue comparison functions name their column the same way, when their other operands are literals. A
        // missing column is the empty set, so each of these is then false for every row of a file that lacks it — the
        // same answer Equals gives, and the reason such a file can be skipped unread. The literal requirement is
        // load-bearing for mv_contains: the empty set contains the empty set, so mv_contains(missing, b) is true on
        // every row where b is null, and a column b can be.
        if (expr instanceof MvContains mvContains) {
            return isNonNullLiteral(mvContains.right()) ? extractColumnName(mvContains.left()) : null;
        }
        if (expr instanceof MvIntersects mvIntersects) {
            return isNonNullLiteral(mvIntersects.right()) ? extractColumnName(mvIntersects.left()) : null;
        }
        if (expr instanceof MvInRange mvInRange) {
            return isNonNullLiteral(mvInRange.lower()) && isNonNullLiteral(mvInRange.upper()) ? extractColumnName(mvInRange.field()) : null;
        }
        if (expr instanceof MvCompare mvCompare) {
            return isNonNullLiteral(mvCompare.bound()) ? extractColumnName(mvCompare.field()) : null;
        }
        if (expr instanceof StartsWith startsWith) {
            return extractColumnName(startsWith.str());
        }
        if (expr instanceof WildcardLike like) {
            return extractColumnName(like.field());
        }
        if (expr instanceof RLike rlike) {
            return extractColumnName(rlike.field());
        }
        return null;
    }

    private List<Expression> eligibleHivePruningHints(SplitDiscoveryContext context) {
        List<Expression> rawHints = context.filePruningHints();
        PartitionMetadata partitionInfo = context.partitionInfo();
        if (rawHints.isEmpty() || partitionInfo == null || partitionInfo.isEmpty()) {
            return List.of();
        }
        Map<String, DataType> partitionCols = partitionInfo.partitionColumns();
        Set<String> metadataNames = context.metadataColumnNames();
        Set<String> renamedCols = context.declaredReadSpec().renames().keySet();
        List<Expression> eligible = new ArrayList<>();
        for (Expression hint : rawHints) {
            for (Expression conjunct : Predicates.splitAnd(hint)) {
                if (conjunct.references().isEmpty() == false
                    && conjunct.references()
                        .stream()
                        .allMatch(ref -> isEligibleHivePartitionRef(ref, partitionCols, metadataNames, renamedCols))) {
                    eligible.add(conjunct);
                }
            }
        }
        return eligible;
    }

    private static boolean isEligibleHivePartitionRef(
        Attribute ref,
        Map<String, DataType> partitionCols,
        Set<String> metadataNames,
        Set<String> renamedCols
    ) {
        final String fieldName;
        if (ref.getClass() == ReferenceAttribute.class) {
            fieldName = ref.name();
        } else if (ref.getClass() == FieldAttribute.class) {
            FieldAttribute fa = (FieldAttribute) ref;
            if (fa.parentName() != null) {
                return false;
            }
            fieldName = fa.fieldName().string();
        } else {
            return false;
        }
        return ref.synthetic() == false
            && partitionCols.get(fieldName) == ref.dataType()
            && metadataNames.contains(fieldName) == false
            && renamedCols.contains(fieldName) == false;
    }

    static boolean matchesPartitionFilters(Map<String, Object> partitionValues, List<Expression> filters) {
        return matchesPartitionFilters(partitionValues, filters, new IdentityHashMap<>());
    }

    static boolean matchesPartitionFilters(
        Map<String, Object> partitionValues,
        List<Expression> filters,
        IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata
    ) {
        for (Expression filter : filters) {
            Boolean result = evaluateFilter(filter, partitionValues, regexAutomata);
            if (result != null && result == false) {
                return false;
            }
        }
        return true;
    }

    static Boolean evaluateFilter(Expression filter, Map<String, Object> partitionValues) {
        return evaluateFilter(filter, partitionValues, new IdentityHashMap<>());
    }

    /**
     * Three-valued evaluation of {@code filter} against constant partition values.
     * {@code true} and {@code false} are exact. {@code null} means the matcher cannot decide: SQL UNKNOWN
     * (a null partition value) or a shape it does not evaluate. {@code regexAutomata} caches compiled
     * LIKE/RLIKE runs for one filter instance shared across splits.
     */
    public static Boolean evaluateFilter(
        Expression filter,
        Map<String, Object> partitionValues,
        IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata
    ) {
        return switch (filter) {
            case Equals eq -> evaluateComparison(eq.left(), eq.right(), partitionValues, PartitionValueMatcher::equalIfComparable);
            case NotEquals neq -> {
                Boolean result = evaluateComparison(neq.left(), neq.right(), partitionValues, PartitionValueMatcher::equalIfComparable);
                yield result != null ? result == false : null;
            }
            case GreaterThanOrEqual gte -> evaluateComparison(
                gte.left(),
                gte.right(),
                partitionValues,
                (a, b) -> ordered(a, b, cmp -> cmp >= 0)
            );
            case GreaterThan gt -> evaluateComparison(gt.left(), gt.right(), partitionValues, (a, b) -> ordered(a, b, cmp -> cmp > 0));
            case LessThanOrEqual lte -> evaluateComparison(
                lte.left(),
                lte.right(),
                partitionValues,
                (a, b) -> ordered(a, b, cmp -> cmp <= 0)
            );
            case LessThan lt -> evaluateComparison(lt.left(), lt.right(), partitionValues, (a, b) -> ordered(a, b, cmp -> cmp < 0));
            case In in -> {
                String columnName = extractColumnName(in.value());
                if (columnName == null || partitionValues.containsKey(columnName) == false) {
                    yield null;
                }
                Object partitionValue = partitionValues.get(columnName);
                if (partitionValue == null) {
                    yield null;
                }
                Boolean found = false;
                for (Expression listItem : in.list()) {
                    if (listItem instanceof Literal lit) {
                        if (zerosOfOppositeSign(partitionValue, lit.value())) {
                            found = null;
                        } else {
                            Boolean eq = PartitionValueMatcher.equalIfComparable(partitionValue, lit.value());
                            if (eq == null) {
                                found = null;
                            } else if (eq) {
                                found = true;
                                break;
                            }
                        }
                    } else {
                        yield null;
                    }
                }
                yield found;
            }
            case IsNull isNull -> {
                String columnName = extractColumnName(isNull.field());
                if (columnName == null || partitionValues.containsKey(columnName) == false) {
                    yield null;
                }
                yield partitionValues.get(columnName) == null;
            }
            case IsNotNull isNotNull -> {
                String columnName = extractColumnName(isNotNull.field());
                if (columnName == null || partitionValues.containsKey(columnName) == false) {
                    yield null;
                }
                yield partitionValues.get(columnName) != null;
            }
            // A partition value is single, so each of these reads as its scalar sibling does. Two differences live in
            // the helpers below: they read `field OP literal` only, and the ordered forms take a value exactly on the
            // bound from their default inclusivity.
            case MvContains mvContains -> evaluateMvLeaf(
                mvContains.left(),
                mvContains.right(),
                partitionValues,
                PartitionValueMatcher::equalIfComparable
            );
            case MvIntersects mvIntersects -> evaluateMvIntersects(mvIntersects, partitionValues);
            case MvInRange mvInRange -> {
                Boolean onBound = onTheBound(mvInRange.options(), true);
                yield nullableAnd(
                    evaluateMvLeaf(mvInRange.field(), mvInRange.lower(), partitionValues, (v, b) -> above(v, b, onBound)),
                    evaluateMvLeaf(mvInRange.field(), mvInRange.upper(), partitionValues, (v, b) -> below(v, b, onBound))
                );
            }
            case MvGreater mvGreater -> evaluateMvLeaf(
                mvGreater.field(),
                mvGreater.bound(),
                partitionValues,
                (v, b) -> above(v, b, onTheBound(mvGreater.options(), false))
            );
            case MvLess mvLess -> evaluateMvLeaf(
                mvLess.field(),
                mvLess.bound(),
                partitionValues,
                (v, b) -> below(v, b, onTheBound(mvLess.options(), false))
            );
            case And and -> nullableAnd(
                evaluateFilter(and.left(), partitionValues, regexAutomata),
                evaluateFilter(and.right(), partitionValues, regexAutomata)
            );
            case Or or -> nullableOr(
                evaluateFilter(or.left(), partitionValues, regexAutomata),
                evaluateFilter(or.right(), partitionValues, regexAutomata)
            );
            case Not not -> nullableNot(evaluateFilter(not.field(), partitionValues, regexAutomata));
            case StartsWith startsWith -> evaluateStartsWith(startsWith, partitionValues);
            case WildcardLike like -> evaluateRegexMatch(
                like,
                like.field(),
                like.pattern(),
                like.caseInsensitive(),
                partitionValues,
                regexAutomata
            );
            case RLike rlike -> evaluateRegexMatch(
                rlike,
                rlike.field(),
                rlike.pattern(),
                rlike.caseInsensitive(),
                partitionValues,
                regexAutomata
            );
            default -> null;
        };
    }

    /**
     * The engine's {@code IN} orders doubles with {@code Double.compare}, so unlike {@code ==} it tells {@code -0.0}
     * from {@code 0.0}, and the matcher does not. For such a pair {@code IN} is left unknown. The matcher's "equal"
     * prunes matching files under {@code NOT IN}; copying the engine's current "not equal" is right only while
     * {@code IN} disagrees with {@code ==}, and would prune matching files under plain {@code IN} once the two agree.
     */
    private static boolean zerosOfOppositeSign(Object a, Object b) {
        return StatValueComparator.zerosOfOppositeSign(a, b);
    }

    private static Boolean nullableAnd(Boolean a, Boolean b) {
        if (Boolean.FALSE.equals(a) || Boolean.FALSE.equals(b)) {
            return false;
        }
        if (a == null || b == null) {
            return null;
        }
        return a && b;
    }

    private static Boolean nullableOr(Boolean a, Boolean b) {
        if (Boolean.TRUE.equals(a) || Boolean.TRUE.equals(b)) {
            return true;
        }
        if (a == null || b == null) {
            return null;
        }
        return false;
    }

    private static Boolean nullableNot(Boolean a) {
        return a == null ? null : a == false;
    }

    private static Boolean evaluateComparison(
        Expression left,
        Expression right,
        Map<String, Object> partitionValues,
        BiFunction<Object, Object, Boolean> comparator
    ) {
        String columnName = extractColumnName(left);
        Object literalValue = extractLiteralValue(right);
        if (columnName != null && literalValue != null && partitionValues.containsKey(columnName)) {
            Object partitionValue = partitionValues.get(columnName);
            // `column OP literal`
            return partitionValue != null ? comparator.apply(partitionValue, literalValue) : null;
        }
        columnName = extractColumnName(right);
        literalValue = extractLiteralValue(left);
        if (columnName != null && literalValue != null && partitionValues.containsKey(columnName)) {
            Object partitionValue = partitionValues.get(columnName);
            // `literal OP column` — the operands keep their sides. Passing the column first would evaluate
            // `column OP literal`, which for an asymmetric operator is the exact inverse: `2024 > year` would be
            // tested as `year > 2024` and prune precisely the files that match. LiteralsOnTheRight normalizes this
            // shape away before we ever see it, so the bug is unreachable today — but the matcher must not depend on
            // an optimizer rule it has no way to enforce.
            return partitionValue != null ? comparator.apply(literalValue, partitionValue) : null;
        }
        return null;
    }

    /**
     * {@code field OP literal} for a multivalue comparison function, and only that way round. A binary comparison is
     * symmetric under operand swap, which is why {@link #evaluateComparison} also tries {@code literal OP column}; these
     * are not — {@code mv_contains(literal, column)} asks whether the column's values are a subset of the literal's,
     * a different predicate — so a literal on the left is unknown rather than evaluated. So is a field that is not a
     * plain column: a case-insensitive DSL term arrives as {@code mv_contains(TO_LOWER(p), lowered)}, and partition
     * values hold the original case, so {@link #extractColumnName} returning null for it is what keeps that file.
     * <p>
     * A null partition value is unknown here, where the function itself would answer false (it reads a null as the
     * empty set). Unknown is strictly less informative than the true answer, and the connectives below are monotone in
     * that ordering, so the difference can only keep a file the exact answer would prune — never prune one it would
     * keep, under {@code Not} included.
     */
    private static Boolean evaluateMvLeaf(
        Expression field,
        Expression literal,
        Map<String, Object> partitionValues,
        BiFunction<Object, Object, Boolean> comparator
    ) {
        String columnName = extractColumnName(field);
        Object literalValue = extractLiteralValue(literal);
        // A list-valued literal is "contains all of these", not the scalar bound.
        if (columnName == null
            || literalValue == null
            || literalValue instanceof List
            || partitionValues.containsKey(columnName) == false) {
            return null;
        }
        Object partitionValue = partitionValues.get(columnName);
        return partitionValue != null ? comparator.apply(partitionValue, literalValue) : null;
    }

    /**
     * {@code mv_intersects(p, [v...])}: the partition value is in the set. The set arrives as a single list-valued
     * literal, not the list of literals {@code In} carries. A set with no non-null member is unknown rather than false.
     */
    private static Boolean evaluateMvIntersects(MvIntersects mvIntersects, Map<String, Object> partitionValues) {
        String columnName = extractColumnName(mvIntersects.left());
        Object literalValue = extractLiteralValue(mvIntersects.right());
        if (columnName == null || literalValue == null || partitionValues.containsKey(columnName) == false) {
            return null;
        }
        Object partitionValue = partitionValues.get(columnName);
        if (partitionValue == null) {
            return null;
        }
        List<?> values = literalValue instanceof List<?> list ? list : List.of(literalValue);
        boolean sawValue = false;
        boolean undecidable = false;
        for (Object value : values) {
            if (value != null) {
                sawValue = true;
                Boolean eq = PartitionValueMatcher.equalIfComparable(partitionValue, value);
                if (eq == null) {
                    undecidable = true;
                } else if (eq) {
                    return true;
                }
            }
        }
        if (sawValue == false) {
            return null;
        }
        return undecidable ? null : false;
    }

    /**
     * What an ordered multivalue function answers for a value lying exactly on its bound. The inclusivity is an option
     * — {@code mv_in_range} defaults to inclusive, {@code mv_greater} / {@code mv_less} to strict — and when no options
     * were given, the default is the answer. That is not an edge case: a DSL {@code range} on an integer column always
     * arrives as an optionless {@code mv_in_range} with its bounds already made inclusive, and integer range bounds land
     * on partition values constantly ({@code year >= 2025} over {@code year=2025}). With options present the answer is
     * left unknown rather than parse them here.
     * <p>
     * Guessing instead would be wrong rather than loose: {@code NOT mv_greater(year, 2022)} is true for every row of a
     * {@code year=2022} file because the bound is strict, and reading it as inclusive negates {@code 2022 >= 2022} to
     * false and prunes that file.
     */
    private static Boolean onTheBound(Expression options, boolean defaultInclusive) {
        return options == null ? defaultInclusive : null;
    }

    /** Ordered comparison that keeps the file when the values are not the same kind. */
    private static Boolean ordered(Object a, Object b, IntPredicate pred) {
        Integer cmp = PartitionValueMatcher.orderedCompare(a, b);
        return cmp == null ? null : pred.test(cmp);
    }

    /** TRUE strictly above {@code bound}, FALSE strictly below, {@code onBound} exactly on it. Kind mismatch keeps. */
    private static Boolean above(Object value, Object bound, Boolean onBound) {
        Integer cmp = PartitionValueMatcher.orderedCompare(value, bound);
        if (cmp == null) {
            return null;
        }
        return cmp > 0 ? Boolean.TRUE : cmp < 0 ? Boolean.FALSE : onBound;
    }

    /** TRUE strictly below {@code bound}, FALSE strictly above, {@code onBound} exactly on it. Kind mismatch keeps. */
    private static Boolean below(Object value, Object bound, Boolean onBound) {
        Integer cmp = PartitionValueMatcher.orderedCompare(value, bound);
        if (cmp == null) {
            return null;
        }
        return cmp < 0 ? Boolean.TRUE : cmp > 0 ? Boolean.FALSE : onBound;
    }

    private static String extractColumnName(Expression expr) {
        return switch (expr) {
            case FieldAttribute fa -> fa.name();
            // Metadata _score is per-row, not per-file; type-checked so a physical column named _score still prunes.
            case NamedExpression ne when MetadataAttribute.isScoreAttribute(ne) -> null;
            case NamedExpression ne -> ne.name();
            default -> null;
        };
    }

    private static Object extractLiteralValue(Expression expr) {
        return switch (expr) {
            case Literal lit -> lit.value();
            default -> null;
        };
    }

    /**
     * Exact prefix match on a listing value. Missing key or a non-string value is unknown — the file
     * is kept. Never rewritten to a GTE/LT range here; that conversion is a listing-hint superset only.
     */
    private static Boolean evaluateStartsWith(StartsWith startsWith, Map<String, Object> partitionValues) {
        String columnName = extractColumnName(startsWith.str());
        Object literalValue = extractLiteralValue(startsWith.prefix());
        if (columnName == null || literalValue == null || partitionValues.containsKey(columnName) == false) {
            return null;
        }
        BytesRef value = bytesOf(partitionValues.get(columnName));
        BytesRef prefix = bytesOf(literalValue);
        if (value == null || prefix == null) {
            return null;
        }
        return ByteMatchers.startsWith(value, prefix);
    }

    /**
     * Exact LIKE / RLIKE match on a listing value via {@link AutomataMatch}. Compiles the automaton
     * once per expression identity in {@code regexAutomata} so a 10k-file listing does not
     * determinize the same pattern 10k times. A missing key, a non-string value, or an automaton
     * too complex to determinize is unknown.
     */
    private static Boolean evaluateRegexMatch(
        Expression regexExpr,
        Expression field,
        AbstractStringPattern pattern,
        boolean caseInsensitive,
        Map<String, Object> partitionValues,
        IdentityHashMap<Expression, ByteRunAutomaton> regexAutomata
    ) {
        String columnName = extractColumnName(field);
        if (columnName == null || partitionValues.containsKey(columnName) == false) {
            return null;
        }
        BytesRef value = bytesOf(partitionValues.get(columnName));
        if (value == null) {
            return null;
        }
        ByteRunAutomaton run;
        if (regexAutomata.containsKey(regexExpr)) {
            run = regexAutomata.get(regexExpr);
        } else {
            run = AutomataMatch.compile(pattern.createAutomaton(caseInsensitive));
            regexAutomata.put(regexExpr, run);
        }
        if (run == null) {
            return null;
        }
        return AutomataMatch.matches(value, run);
    }

    /**
     * Listing values for {@code _file.name}/{@code path}/{@code directory} are {@link BytesRef};
     * Hive string partitions are {@link String}. Anything else cannot be a string match.
     */
    @Nullable
    private static BytesRef bytesOf(Object value) {
        if (value instanceof BytesRef bytesRef) {
            return bytesRef;
        }
        if (value instanceof String string) {
            return new BytesRef(string);
        }
        return null;
    }

}
