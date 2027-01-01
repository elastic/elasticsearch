/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.NumericUtils;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.compression.CompressionCodecFactory;
import org.apache.parquet.filter2.predicate.FilterPredicate;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.ColumnPath;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.internal.column.columnindex.ColumnIndex;
import org.apache.parquet.internal.column.columnindex.OffsetIndex;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreaker;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.common.time.DateFormatter;
import org.elasticsearch.common.util.concurrent.FutureUtils;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.UninitializedArrays;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.StorageRetryCancellation;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractor;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorProducer;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnarRowDropHelper;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.DeclaredTypeCoercions;
import org.elasticsearch.xpack.esql.datasources.spi.DynamicThreshold;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalCredentialsExpiredException;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NodeByteBudget;
import org.elasticsearch.xpack.esql.datasources.spi.RowGroupIo;
import org.elasticsearch.xpack.esql.datasources.spi.SharedErrorBudget;
import org.elasticsearch.xpack.esql.datasources.spi.SkipWarnings;
import org.elasticsearch.xpack.esql.datasources.spi.StorageIoAffinity;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.NavigableMap;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntConsumer;

/**
 * Default Parquet column iterator with vectorized decoding and I/O prefetch.
 *
 * <p>Adds parallel column chunk prefetch: while decoding row group N, prefetches row group N+1's
 * data via {@link CoalescedRangeReader} and feeds it directly to {@link PrefetchedRowGroupBuilder}
 * so that subsequent reads are served from memory instead of network I/O.
 *
 * <p>Always uses {@link PageColumnReader} for vectorized batch decoding of flat columns and
 * {@code ColumnReader} for list columns. When {@link RowRanges} are provided (from
 * {@link ColumnIndexRowRangesComputer}), pages whose row span doesn't overlap are skipped,
 * and prefetch is scoped to only the surviving pages.
 *
 * <p>Both this iterator and the baseline {@code ParquetColumnIterator} share list-column
 * decoding and utility helpers via {@link ParquetColumnDecoding}. The baseline remains
 * a test oracle via {@link ParquetFormatReader#withBaselinePath()} and the package-private
 * boolean constructor, not a dataset {@code optimized_reader=false} setting.
 *
 * <p><b>Memory:</b> Prefetched bytes live on the heap and are charged to the REQUEST circuit
 * breaker via {@link BlockFactory#breaker()}; the charge is released when the chunks'
 * {@link Releasable} is closed at row-group rollover. If the breaker check fails during a
 * prefetch, async storage re-tickets once and fails the query on a second miss; local disk
 * still drains speculative reservations and retries that row group through synchronous I/O.
 * The local fallback can therefore also be refused when the row group's chunks do not fit.
 * {@link #fillPrefetchQueue} admits
 * unread queued groups under {@link #MAX_QUEUED_PREFETCH_BYTES} (I/O-sized) and the node-wide
 * {@link ParquetIoWatermark} (I/O plus footer decode working-set; dest/dict shortfalls
 * {@code forceAdd} and never wait). {@link #prefetchDepth} is a count wish, not the memory bound.
 * A required group (first group or empty queue) uses {@code admitAsync} ({@code GROUP_HOLD})
 * and parks {@link #waitForReady} until the ticket grants. Phase 2 never takes a second ticket
 * (#161464 folded decode into the phase inputs; this iterator holds {@code max} of the two
 * phases). Look-ahead refill from
 * {@link #triggerNextRowGroupPrefetch} uses {@code tryAdmit} and refuses once
 * {@code used + next} would exceed the cap — an empty queue there is the next group, not
 * the current one.
 *
 * <p><b>Trivially-passes guard:</b> when late materialization is enabled and row-group
 * statistics prove every row satisfies the pushed filter ({@link TriviallyPassesChecker}), or the
 * dictionaries read for pruning do ({@link DictionaryPruning#allMatch}),
 * the iterator routes that row group through {@code nextStandard} for the remainder of the
 * row group, skipping per-row filter evaluation and survivor compaction. This benefits queries
 * that mix selective and non-selective row groups (e.g., time-bucketed data with skewed
 * filter selectivity).
 */
final class OptimizedParquetColumnIterator implements CloseableIterator<Page>, ColumnExtractorProducer {

    private static final Logger logger = LogManager.getLogger(OptimizedParquetColumnIterator.class);
    private static final AtomicBoolean PHASE2_SHORTFALL_WARNED = new AtomicBoolean();

    private final ParquetFileReader reader;
    private final MessageType projectedSchema;
    private final List<DatasetField> attributes;
    private final int batchSize;
    private final BlockFactory blockFactory;
    private final String createdBy;
    private final String fileLocation;
    /** See {@link #coercionWarnings()}. */
    private SkipWarnings coercionWarnings;
    private final ParquetColumnDecoding.ListCorruptionHandler listCorruptionHandler;
    /** See {@link #nullListElementWarnings()}. */
    private SkipWarnings nullListElementWarnings;
    /**
     * Relay for this eager read's informational warnings, or {@code null} to fall back to emitting directly via
     * {@code HeaderWarning}. This iterator runs on a background reader thread under the async source, so a non-null
     * sink (the source buffer relay) is required for the warnings to reach the response; see
     * {@link #coercionWarnings()}.
     */
    @Nullable
    private final Consumer<String> warningSink;
    @Nullable
    private Set<String> emittedPushedPredicateWarnings;
    private final Consumer<String> pushedPredicateWarningSink = this::emitPushedPredicateWarning;

    private void emitPushedPredicateWarning(String msg) {
        if (emittedPushedPredicateWarnings == null) {
            emittedPushedPredicateWarnings = new HashSet<>();
        }
        if (emittedPushedPredicateWarnings.add(msg)) {
            if (warningSink != null) {
                warningSink.accept(msg);
            } else {
                HeaderWarning.addWarning(msg);
            }
        }
    }

    /** The read's error policy; strict ({@code fail_fast}) makes {@link #coercionWarnings()} return {@code null}. */
    private final ErrorPolicy errorPolicy;
    /**
     * Per-batch row-drop accumulator for {@code skip_row} mode; {@code null} for other modes.
     * Initialized once in the constructor; {@link ColumnarRowDropHelper#beginBatch} is called
     * before each decoded batch in {@link #nextStandard}.
     */
    @Nullable
    private final ColumnarRowDropHelper rowDropHelper;
    private final ColumnInfo[] columnInfos;
    private final RowEmitter emitter;
    /** The rows of the current row group; between row groups, those of none. */
    private RowEmitter.Rows groupRows = RowEmitter.Rows.AS_READ;
    private final PreloadedRowGroupMetadata preloadedMetadata;
    private final StorageObject storageObject;
    private final ParquetStorageObjectAdapter adapter;
    private final Set<String> projectedColumnPaths;
    private final Set<ColumnPath> projectedColumnIndexPaths;
    private final Set<ColumnPath> listColumnIndexPaths;
    private final Set<String> predicateColumnPaths;
    private final Set<ColumnPath> predicateColumnIndexPaths;
    private final Set<String> projectionOnlyColumnPaths;
    private final Set<ColumnPath> projectionOnlyColumnIndexPaths;
    private final CircuitBreaker breaker;
    private final RowRanges[] allRowRanges;
    /**
     * Per-row-group survival flag: {@code true} = read this row group; {@code false} = skip
     * (dropped by row-group level filter — stats, bloom, dictionary). When {@code null}, all
     * row groups survive.
     */
    private final boolean[] survivingRowGroups;
    /**
     * Precomputed lookup mapping every ordinal {@code i} to the smallest surviving ordinal
     * {@code >= i} (or {@code length} if none survive). Built once in the constructor so each
     * call to {@link #nextSurvivingRowGroupOrdinal(int)} is O(1) instead of O(K).
     */
    private final int[] nextSurvivor;
    /**
     * File-global row index of the first row in each row group, computed as a prefix sum over
     * {@link BlockMetaData#getRowCount()} in footer iteration order. Used to materialise the
     * synthetic {@link ColumnExtractor#ROW_POSITION_COLUMN} column when present in the projection;
     * the iterator turns each emitted row's (row-group ordinal, in-block index) coordinate into
     * a stable file-global {@code long} the deferred-extraction path can later use to look the
     * row up directly from the file's footer. An expansion uses it to name the file row in a
     * malformed-list failure. {@code null} when the projection does not include {@code _rowPosition}
     * and no list is expanded.
     */
    private final long[] rowGroupFirstRowGlobal;
    /**
     * Index of the {@code _rowPosition} slot in {@link #columnInfos}, or {@code -1} when the
     * projection does not include the synthetic column. Cached up-front so the per-batch emit
     * paths skip the regular column read for that slot and fill it from
     * {@link #rowGroupFirstRowGlobal} instead.
     */
    private final int rowPositionColumnIndex;
    /**
     * Owning {@link ParquetFormatReader}; only consulted when the iterator builds a matching
     * {@link ColumnExtractor} via {@link #createColumnExtractor(Consumer)}. Kept out of the regular emit
     * paths so the iterator does not depend on the broader format reader's state for forward scan.
     */
    private final ParquetFormatReader formatReader;
    /**
     * The file's full footer; passed to the produced {@link ColumnExtractor} unchanged so it
     * addresses every row group regardless of whether the iterator's reader was opened on the
     * full file or on a range. {@code null} iff {@link #rowPositionColumnIndex} is {@code -1}.
     */
    private final ParquetMetadata fullFooter;
    private final DynamicThreshold dynamicThreshold;
    private final ColumnDescriptor sortColumnDescriptor;
    private final String sortColumnPath;
    @Nullable
    private final ColumnPath sortColumnIndexPath;
    private final PrimitiveType sortColumnPrimitiveType;
    /**
     * How the sort column's raw statistics relate to the DECODED values the threshold bound is published in, or
     * {@code null} when the column is not a rescaled temporal (a plain long is the identity and needs no mapping) or
     * when no exact relation exists (decline the skip). Resolved once; the threshold rail is otherwise unit-blind and
     * compares a decoded bound against raw stats, dropping the row groups holding the true extremes.
     */
    @Nullable
    private final DeclaredTypeCoercions.RawDecodeRelation sortDecodeRelation;
    /** Whether the sort column reads as a temporal type at all; a plain long keeps the raw pass-through. */
    private final boolean sortColumnIsTemporal;
    /**
     * Whether the sort column's own parquet annotation makes decode scale relative to the raw statistics
     * (TIMESTAMP/TIME(MICROS), DATE, DECIMAL) even when the ES|QL type is a plain LONG — e.g. a declared {@code long}
     * over a TIMESTAMP(MICROS) column, or over a TIME(MICROS) one. Without this the raw stat would be compared
     * against a decoded-unit bound and skip the wrong groups. Consulted alongside the declared relation; this is the
     * same authority the pushdown side uses ({@code ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats}).
     */
    private final boolean sortColumnAnnotationScales;
    /**
     * Whether the sort column's ESQL type is {@code UNSIGNED_LONG} — i.e. the scan sign-flip-encodes every value it
     * reads (see {@code PageColumnReader#readLongColumn}, keyed on the ESQL type rather than the physical
     * annotation). For a physical {@code UINT_64}, a raw footer/page-index bound must go through the identical
     * {@link ParquetColumnDecoding#encodeUnsignedLong} transform before it is compared against the threshold, which
     * is published from already-encoded blocks; otherwise any value at or above 2^63 sign-wraps to a domain the
     * comparison never accounts for. A plain signed {@code INT64} declared as
     * {@code UNSIGNED_LONG} also sets this flag, but its statistics use signed ordering and therefore cannot be
     * transformed safely; {@link #unsignedLongStat(long)} declines threshold pruning for that shape. A column
     * explicitly declared as signed {@code LONG} over a physical UINT64 keeps {@code sortType == LONG}, so this stays
     * {@code false} for it and the raw pass-through below is unaffected — that declaration's block values are never
     * sign-flipped either.
     */
    private final boolean sortColumnIsUnsignedLong;
    /**
     * High bits OR-ed into every emitted {@code _rowPosition} value once
     * {@link #setExtractorId(int)} has been called: {@code ((long) extractorId) << LOCAL_POSITION_BITS}.
     * The factory installs the id between {@link #createColumnExtractor(Consumer)} and the first call to
     * {@link #next()}, so by the time we materialise {@code _rowPosition} we always have a value
     * for it. Stays at {@code -1} when the projection has no row-position column ({@link
     * #rowPositionColumnIndex} {@code < 0}); we never read the field in that case.
     * <p>
     * Encoding here saves a per-page block re-allocation that the previous
     * {@code EncodingRowRefIterator} wrapper was forced to do — we already own the {@code long[]}
     * holding the values and can stamp the high bits as we fill it.
     */
    private long rowPositionEncodingHighBits = -1L;
    private final CompressionCodecFactory codecFactory;
    private int rowBudget;
    /**
     * Count wish for async prefetches ahead of the consumed row group. Initialized from
     * {@link #computePrefetchDepth} based on projected column size (1-3), then adapted
     * at runtime: grows by {@link #PREFETCH_DEPTH_GROWTH} on stall detection (the
     * prefetch future was not ready when consumed), shrinks by 1 after
     * {@link #SHRINK_AFTER_NO_STALLS} consecutive no-stall row groups. Growth is
     * suppressed when the circuit breaker exceeds {@link #BREAKER_GROWTH_THRESHOLD}
     * utilization. Normally bounded by [{@link #prefetchDepthFloor},
     * {@link #MAX_PREFETCH_DEPTH}]; a failed prefetch temporarily enters one-entry probe mode.
     * {@link #fillPrefetchQueue} also refuses extra groups once unread queued bytes would
     * exceed {@link #prefetchByteBudget}, so a high wish on a wide file may still queue one
     * group. The in-use current row group is not counted against that budget.
     */
    private int prefetchDepth;
    private final int prefetchDepthFloor;
    private boolean probing;
    private int consecutiveNoStalls;
    private final ArrayDeque<PendingPrefetch> pendingPrefetches = new ArrayDeque<>();
    /**
     * Footer-estimated bytes of unread entries in {@link #pendingPrefetches}. Adjusted on
     * enqueue, consume, skip-mismatch, and cancel. Does not include the in-use current row group.
     */
    private long queuedPrefetchBytes;
    /**
     * Cap on {@link #queuedPrefetchBytes}. Defaults to {@link #MAX_QUEUED_PREFETCH_BYTES}.
     * Tests inject a smaller value after construction so the next {@link #fillPrefetchQueue}
     * honors it without needing large fixtures.
     */
    private long prefetchByteBudget = MAX_QUEUED_PREFETCH_BYTES;
    /**
     * Breaker-accounted heap buffers holding the chunks currently in use by {@link #rowGroup}.
     * Released at row-group rollover so the charge returns immediately rather than waiting for
     * GC. Closing the releasable releases the {@code DirectReadBuffer} charge via
     * {@code DirectReadBuffer.close()}.
     */
    private Releasable currentChunksReleasable;
    /**
     * Lease of the row group whose buffers currently live in {@link #currentChunksReleasable}.
     * Finished when that group is dropped, not when phase-1 bytes are released mid-group.
     */
    private RowGroupIo heldLease;
    /**
     * Group reservation covering {@code max(phase1, phase2)} (or the stacked trivial-fallback
     * total). Dropped at group release or when no rows match. I/O leftover of the current
     * phase is {@link ParquetIoWatermark.AdmitHold#dropIoRemainder dropped} when that GET
     * settles; two-phase phase-1 keeps the reservation until {@link ParquetIoWatermark.AdmitHold#retarget}.
     */
    private ParquetIoWatermark.AdmitHold currentGroupHold;
    /** Original group ticket ({@code max} of the two phases). Used to assert phase-2 retarget. */
    private long currentGroupReservation;
    /** Times phase-2 filtered size grew past remaining reservation (rounding). */
    private long phase2TrimGrowths;
    /** Times the consume-time trivially-passes fallback ran (expected unreachable). */
    private long trivialFallbackForced;
    /** Shortfall tracker for dest/dict charges that exceed the current phase decode estimate. */
    private ParquetDecodeBudget currentDecodeBudget;
    /** One lease per ordinal, created on first use and bound once. */
    private RowGroupIo[] rowGroupLeases;

    private PrefetchedPageReadStore rowGroup;
    private ColumnReader[] columnReaders;
    private ParquetColumnDecoding.ListColumnReader[] listColumnReaders;
    private PageColumnReader[] pageColumnReaders;
    private boolean validateListExhaustion;
    /** Mirrors the sink installed on {@link #pageColumnReaders} by {@link #applyDropHelperSinks}; passed to list-column reads. */
    @Nullable
    private IntConsumer listColumnSink;
    private long rowsRemainingInGroup;
    /**
     * The rows the current row group reads, when not all of them: a flat column keeps whole pages, which break at rows of
     * their own, so each batch reads its rows by position from {@link #sparseCursor}, the group row it starts at.
     */
    @Nullable
    private RowRanges sparseRows;
    private long sparseCursor;
    private long rowsBeforeCurrentGroup;
    private long currentGroupRowsForBudget;
    private boolean exhausted = false;
    private int rowGroupOrdinal = -1;
    private int pageBatchIndexInRowGroup = 0;
    private boolean lastBatchTruncatedProjection = false;

    private final boolean lateMaterialization;
    /**
     * Cached at construction: remaining row budget with no record filter, no ColumnIndex
     * {@link RowRanges}, no late-materialization, no dynamic-threshold TopN, and no
     * {@link #rowDropHelper}. The other inputs are final; {@link #rowBudget} only walks down toward 0
     * and never back to {@link FormatReader#NO_LIMIT}, so this never flips for the iterator's lifetime.
     * <p>
     * The {@link #rowDropHelper} term is what keeps a {@code skip_row} read off the prefix clip: the clip
     * sizes its window in source rows, and a dropped row makes the batch emit fewer than it decoded, so a
     * window sized to the exact budget can come up short with the make-up rows never read.
     */
    private final boolean unfilteredLimit;
    /**
     * A filtered {@code LIMIT} that emits every row of a group whose statistics prove all-match: that proof covers
     * every pushed conjunct, and no {@code skip_row} policy or TopN threshold can drop such a row. Those groups then
     * count toward the budget in {@link #limitPrefetchCovered}.
     */
    private final boolean allMatchLimit;
    /**
     * When {@code true}, switches the prefetch + decode pipeline to a per-row-group two-phase
     * I/O flow: Phase 1 fetches only predicate column chunks, the iterator fully decodes them
     * to evaluate the filter and accumulate a global survivor mask, and Phase 2 then fetches
     * only the projection column pages that contain at least one survivor. On remote storage
     * with a selective filter this avoids the dominant cost of transferring projection-only
     * column data (typically large strings) for rows that are immediately filtered out.
     *
     * <p>Disabled when:
     * <ul>
     *   <li>Late materialization is off ({@link #lateMaterialization} is false).</li>
     *   <li>The storage object is local (non-async) — the extra Phase-1 → Phase-2 sequencing
     *       adds latency without saving meaningful I/O on a memory-mapped file.</li>
     *   <li>Predicate columns are themselves a large fraction of projected bytes — the savings
     *       on projection columns no longer justify the per-row-group sequential dependency
     *       (see {@link #TWO_PHASE_PREDICATE_BYTE_RATIO_THRESHOLD}).</li>
     *   <li>Any projected column is a list column — list decoding goes through
     *       {@code ColumnReadStoreImpl} which expects a single combined {@link PageReader}
     *       store; supporting it under two-phase is left for follow-up work.</li>
     *   <li>There are no projection-only columns (every projected column is also a predicate
     *       column) — there is nothing for Phase 2 to save.</li>
     * </ul>
     */
    private final boolean useTwoPhase;
    private final boolean[] isPredicateColumn;
    /** Predicate columns with a leaf that can test their dictionary entries: only these record dictionary ids. */
    private final boolean[] recordsDictionaryIds;
    private final ParquetPushedExpressions pushedExpressions;
    private final List<EvalStage> evalStages;
    private final boolean stagedPredicateEval;
    private final boolean hasFalliblePredicateCast;
    /**
     * Captures {@code STRICT} declared-type cast failures by source row position so filtered,
     * staged, and list-expanding {@code LIMIT} scans can decode full batches and only throw when
     * the earliest failing row lies at or before the {@code rowBudget}-th output row.
     */
    @Nullable
    private final DeferredStrictErrors deferredStrictErrors;
    /** Static per-scan LIMIT input cap for STRICT declared-type list or list-child casts. */
    private final boolean capInputForStrictListCast;
    /**
     * The parquet-mr {@link FilterPredicate} resolved by {@code ParquetFormatReader} for this scan,
     * passed through unchanged so the trivially-passes check sees the same predicate that drove
     * row-group pruning and ColumnIndex {@link RowRanges} computation. Translating again here
     * would be wasted work and could subtly diverge if the caller's schema differs from
     * {@link #projectedSchema}.
     *
     * <p>{@code null} when the trivially-passes guard is inactive: late materialization is off,
     * the reader did not resolve a file-level predicate, or predicate resolution failed earlier
     * (in which case the reader logged a warning and passed {@code null} through).
     */
    private final FilterPredicate triviallyPassesPredicate;
    private final Set<ColumnPath> triviallyPassesTemporalBoundsColumns;
    private final Set<ColumnPath> triviallyPassesNonNegativeLongColumns;
    /** Row groups whose dictionaries prove every row matches; {@code null} when none was probed for that. */
    @Nullable
    private final boolean[] dictionaryAllMatch;
    private final WordMask survivorMask;
    /**
     * Memoizes the dictionary-match bitmap computed by {@link ParquetPushedExpressions} for
     * every pushed leaf predicate, so the predicate is evaluated against the dictionary
     * once per row group rather than once per batch. Parquet dictionary ids are fixed for a
     * row group; this map does not hold the ordinal-path dict vector. Validity is the stamp
     * wipe in {@link #dictionaryBitmapsForCurrentRowGroup}.
     *
     * <p>Lifecycle by stamp, not by callback: {@link #dictionaryBitmapsForCurrentRowGroup}
     * compares the cached row-group ordinal with the current one and wipes the map on a
     * mismatch. This makes the cache self-invalidating — a missed wipe in {@code advanceRowGroup}
     * (e.g. on the two-phase "all rows filtered, try next row group" retry path) cannot
     * leak entries into a different row group's evaluation.
     *
     * <p>It also carries the {@link IntegerDictionaryIds} of the batch's integer predicate
     * blocks, registered as {@link #readColumnBlock} decodes them.
     *
     * <p>{@code null} when late materialization is off; in that case no dictionary fast path
     * runs and the map would be pure overhead.
     */
    private final IntegerDictionaryIds.RowGroupMemo dictionaryBitmaps;
    private int dictionaryBitmapsRowGroup = -1;
    private long rowsEliminatedByLateMaterialization;

    long rowsEliminatedByLateMaterializationForTests() {
        return rowsEliminatedByLateMaterialization;
    }

    /**
     * When {@code true}, row-group statistics prove every row in the current row group satisfies
     * the pushed filter, so late materialization is bypassed for this row group: filter
     * evaluation and survivor compaction are skipped, and the standard read path is used.
     */
    private boolean currentRowGroupTriviallyPasses;
    /**
     * {@link #triviallyPasses} verdict per row-group ordinal. Each check builds a per-column map and the LIMIT look-ahead
     * re-reads the whole queue on every admission; footer statistics are fixed, so each group is checked once.
     */
    private Boolean[] triviallyPassesVerdicts;
    /** Diagnostic counter: number of row groups for which the filter was proven to trivially pass. */
    private long rowGroupsWithTrivialFilter;

    /**
     * Per-row-group two-phase decode state. Populated in {@link #advanceRowGroup()} when
     * {@link #useTwoPhase} is active and the current row group survives Phase-1 filter
     * evaluation; consumed batch-by-batch in {@link #nextTwoPhaseBatch(int)} and cleared in
     * {@link #closeTwoPhaseState()} when the iterator advances to the next row group or is
     * closed.
     */
    private TwoPhaseRowGroup twoPhase;
    /**
     * Diagnostic counter: number of row groups served via the two-phase Phase-2 page-skipping
     * path (i.e., where Phase 2 fetched only surviving pages instead of full chunks).
     */
    private long twoPhaseRowGroupsWithPageSkipping;
    /**
     * Diagnostic counter: number of row groups where two-phase fell back to fetching whole
     * projection chunks because the survivor RowRanges was too dense or fragmented to
     * benefit from page skipping.
     */
    private long twoPhaseRowGroupsFullProjectionFetch;
    /** Diagnostic counter: number of row groups skipped entirely because no row survived the filter. */
    private long twoPhaseRowGroupsAllFiltered;
    /** Projection columns whose two-phase batch took the bulk decode. Tests pin the arm. */
    private int bulkDecodedColumns;

    /** Reader-level counters shared with the owning {@link ParquetFormatReader}. */
    @Nullable
    private final ParquetReaderCounters counters;

    /**
     * Async readiness for {@link #waitForReady()} / {@link #tryAdvance()}. OPEN_PENDING is the
     * first-group ticket; later groups use GROUP_TICKET_PENDING. I/O states wait on a prefetch
     * future. DECODING means a page (or EOF) can be produced without parking the caller.
     */
    enum ReadinessPhase {
        OPEN_PENDING,
        GROUP_TICKET_PENDING,
        GROUP_IO_PENDING,
        DECODING,
        PHASE2_IO_PENDING,
        DONE
    }

    /**
     * Outcome of re-issuing I/O for the current required row group.
     * {@link #FAIL} is a real miss — never used to hide a GET that produced nothing.
     */
    private enum ReticketOutcome {
        /** Ticket, grant, or GET is outstanding. */
        WORK,
        /** Current group is dominated, or {@code noFurtherCandidates}/{@code budgetExhausted}. */
        SKIP,
        /** Real miss: the group is still required and nothing is outstanding. */
        FAIL
    }

    private volatile ReadinessPhase readinessPhase = ReadinessPhase.DECODING;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicReference<SubscribableListener<Void>> pendingReady = new AtomicReference<>();
    private volatile Exception pendingFailure;
    /** Ticket in flight for a required group; cancelled from {@link #close()}. Phase 2 never tickets. */
    private volatile SubscribableListener<ParquetIoWatermark.AdmitHold> pendingTicket;
    /**
     * Hold published by a ticket grant. The grant callback only stores this and {@link #signalReady()};
     * {@link #consumeGrantedIo()} on the consumer thread starts the GET.
     */
    private volatile GrantedIo grantedIo;
    private final AtomicBoolean ticketAbandoned = new AtomicBoolean();
    /** True when {@link #waitForReady()} parked; consumed by {@link #prefetchSucceeded} as a stall. */
    private boolean ioParked;
    /** Phase-2 prefetch started after predicate decode; completed on {@link #waitForReady()}. */
    @Nullable
    private CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> phase2Future;
    @Nullable
    private Phase2Pending phase2Pending;
    /** One async re-ticket per row group; a second transient miss surfaces instead of looping. */
    private boolean groupPrefetchRetried;
    /** One Phase-2 ungated retry per group; a second miss surfaces instead of looping. */
    private boolean phase2Retried;
    /** Executor for contended ticket grants; the callback must only publish the hold and signal. */
    private static final Executor TICKET_GRANT_EXECUTOR = Runnable::run;

    OptimizedParquetColumnIterator(
        ParquetFileReader reader,
        MessageType projectedSchema,
        List<DatasetField> attributes,
        int batchSize,
        BlockFactory blockFactory,
        int rowLimit,
        String createdBy,
        String fileLocation,
        ColumnInfo[] columnInfos,
        @Nullable ExpansionPlan expansionPlan,
        PreloadedRowGroupMetadata preloadedMetadata,
        StorageObject storageObject,
        ParquetStorageObjectAdapter adapter,
        RowRanges[] allRowRanges,
        boolean[] survivingRowGroups,
        long[] rowGroupFirstRowGlobalOverride,
        CompressionCodecFactory codecFactory,
        ParquetPushedExpressions pushedExpressions,
        FilterPredicate triviallyPassesPredicate,
        Set<ColumnPath> triviallyPassesTemporalBoundsColumns,
        Set<ColumnPath> triviallyPassesNonNegativeLongColumns,
        @Nullable boolean[] dictionaryAllMatch,
        ParquetFormatReader formatReader,
        ParquetMetadata fullFooter,
        DynamicThreshold dynamicThreshold,
        ColumnDescriptor sortColumnDescriptor,
        @Nullable ParquetReaderCounters counters,
        ErrorPolicy errorPolicy,
        @Nullable Consumer<String> warningSink,
        @Nullable SharedErrorBudget sharedErrorBudget
    ) {
        this.errorPolicy = errorPolicy;
        this.warningSink = warningSink;
        this.listCorruptionHandler = new ParquetColumnDecoding.ListCorruptionHandler(
            errorPolicy,
            fileLocation,
            warningSink,
            false,
            sharedErrorBudget
        );
        this.reader = reader;
        this.projectedSchema = projectedSchema;
        this.attributes = attributes;
        this.batchSize = batchSize;
        this.blockFactory = blockFactory;
        this.rowBudget = rowLimit;
        this.createdBy = createdBy != null ? createdBy : "";
        this.fileLocation = fileLocation;
        this.columnInfos = columnInfos;
        this.preloadedMetadata = preloadedMetadata;
        this.storageObject = storageObject;
        this.adapter = adapter;
        this.breaker = blockFactory.breaker();
        this.allRowRanges = allRowRanges;
        this.survivingRowGroups = survivingRowGroups;
        this.nextSurvivor = buildNextSurvivorLookup(survivingRowGroups);
        this.rowPositionColumnIndex = findRowPositionSlot(columnInfos);
        this.formatReader = formatReader;
        this.fullFooter = fullFooter;
        this.dynamicThreshold = dynamicThreshold;
        this.sortColumnDescriptor = sortColumnDescriptor;
        String resolvedSortPath = sortColumnDescriptor == null ? null : String.join(".", sortColumnDescriptor.getPath());
        ColumnInfo sortInfo = findSortColumnInfo(sortColumnDescriptor, columnInfos);
        // When the sort column has no ColumnInfo (e.g. unreadable due to a divergent physical type
        // under first_file_wins, so the iterator emits nulls instead of decoding it), its on-disk
        // statistics do not reflect the emitted values and must not drive threshold pruning.
        this.sortColumnPath = sortInfo == null ? null : resolvedSortPath;
        this.sortColumnIndexPath = sortInfo == null ? null : ColumnPath.get(sortColumnDescriptor.getPath());
        this.sortColumnPrimitiveType = sortInfo == null ? null : sortColumnDescriptor.getPrimitiveType();
        DataType sortType = sortInfo == null ? null : sortInfo.esqlType();
        this.sortColumnIsTemporal = sortType == DataType.DATETIME || sortType == DataType.DATE_NANOS;
        this.sortColumnAnnotationScales = sortColumnPrimitiveType != null
            && sortColumnPrimitiveType.getLogicalTypeAnnotation() != null
            && ParquetColumnDecoding.integralDecodeScalesRelativeToRawStats(sortColumnPrimitiveType.getLogicalTypeAnnotation());
        this.sortColumnIsUnsignedLong = sortType == DataType.UNSIGNED_LONG;
        this.sortDecodeRelation = resolveSortDecodeRelation(sortColumnPrimitiveType, sortType, sortInfo);
        this.codecFactory = codecFactory;
        this.counters = counters;
        this.pushedExpressions = pushedExpressions;
        // Built before the predicate classification and unfilteredLimit below: both have to know whether this read can
        // drop rows.
        this.rowDropHelper = sharedErrorBudget != null
            ? ColumnarRowDropHelper.forSharedBudget(sharedErrorBudget)
            : ColumnarRowDropHelper.forPolicy(errorPolicy, fileLocation);
        this.isPredicateColumn = classifyPredicateColumns(attributes, columnInfos, pushedExpressions, rowDropHelper != null);
        this.recordsDictionaryIds = markColumns(
            attributes,
            columnInfos,
            pushedExpressions == null ? Set.of() : pushedExpressions.dictionaryIdColumnNames()
        );
        this.lateMaterialization = pushedExpressions != null;
        // Staged scalar casts report failures in compacted survivor coordinates.
        // Keep staging disabled for skip_row, which needs failed positions in source coordinates.
        if (rowDropHelper == null && pushedExpressions != null && pushedExpressions.expressions().size() > 1) {
            this.evalStages = buildEvalStages(attributes, columnInfos, isPredicateColumn, pushedExpressions);
        } else {
            this.evalStages = List.of();
        }
        this.stagedPredicateEval = evalStages.size() > 1;
        boolean fallibleCast = false;
        for (int col = 0; col < columnInfos.length; col++) {
            if (isPredicateColumn[col] && columnInfos[col] != null && needsCastOrWarn(columnInfos[col])) {
                fallibleCast = true;
                break;
            }
        }
        this.hasFalliblePredicateCast = fallibleCast;
        this.unfilteredLimit = ParquetFormatReader.unfilteredLimit(
            rowBudget,
            survivingRowGroups != null,
            allRowRanges != null,
            lateMaterialization,
            dynamicThreshold != null,
            rowDropHelper != null
        );
        this.survivorMask = lateMaterialization ? new WordMask() : null;
        this.dictionaryBitmaps = lateMaterialization ? new IntegerDictionaryIds.RowGroupMemo() : null;
        // Caller supplies null when late materialization is off; defensively also drop it here so
        // the trivially-passes check is gated by a single condition below.
        this.triviallyPassesPredicate = lateMaterialization ? triviallyPassesPredicate : null;
        this.triviallyPassesTemporalBoundsColumns = this.triviallyPassesPredicate != null && triviallyPassesTemporalBoundsColumns != null
            ? triviallyPassesTemporalBoundsColumns
            : Set.of();
        this.triviallyPassesNonNegativeLongColumns = this.triviallyPassesPredicate != null && triviallyPassesNonNegativeLongColumns != null
            ? triviallyPassesNonNegativeLongColumns
            : Set.of();
        this.dictionaryAllMatch = dictionaryAllMatch;
        this.allMatchLimit = rowLimit != FormatReader.NO_LIMIT
            && this.triviallyPassesPredicate != null
            && rowDropHelper == null
            && dynamicThreshold == null;

        this.projectedColumnPaths = buildProjectedColumnPaths(columnInfos);
        this.projectedColumnIndexPaths = buildProjectedColumnIndexPaths(columnInfos);
        this.listColumnIndexPaths = buildListColumnIndexPaths(columnInfos);
        this.emitter = expansionPlan == null
            ? RowEmitter.AS_READ
            : new RowExpansion(
                expansionPlan,
                attributes,
                fileLocation,
                blockFactory,
                rowDropHelper != null,
                coercionWarnings(),
                warningSink
            );
        // Not listColumnIndexPaths: a child's pages follow row ranges only for a limit's prefix, which checks every projected column.
        projectedColumnPaths.addAll(emitter.leafPaths());
        if (expansionPlan != null) {
            for (ColumnDescriptor leaf : expansionPlan.leaves()) {
                projectedColumnIndexPaths.add(ColumnPath.get(leaf.getPath()));
            }
        }
        // For full-file reads the prefix sum can be derived from the reader's blocks directly.
        // For range-restricted reads the caller must supply file-global offsets — those are the
        // identities the deferred-extraction path expects to look up against the full footer.
        this.rowGroupFirstRowGlobal = rowPositionColumnIndex >= 0 || emitter.namesFileRows()
            ? (rowGroupFirstRowGlobalOverride != null ? rowGroupFirstRowGlobalOverride : buildRowGroupFirstRowGlobal(reader.getRowGroups()))
            : null;
        this.predicateColumnPaths = buildColumnPaths(columnInfos, isPredicateColumn, true);
        this.predicateColumnIndexPaths = buildColumnIndexPaths(columnInfos, isPredicateColumn, true);
        this.projectionOnlyColumnPaths = buildColumnPaths(columnInfos, isPredicateColumn, false);
        this.projectionOnlyColumnIndexPaths = buildColumnIndexPaths(columnInfos, isPredicateColumn, false);
        this.useTwoPhase = emitter.needsEveryPage() == false
            && shouldUseTwoPhase(
                lateMaterialization,
                storageObject,
                columnInfos,
                reader.getRowGroups(),
                projectedColumnIndexPaths,
                predicateColumnIndexPaths,
                projectionOnlyColumnIndexPaths,
                fileLocation
            );
        // That path does not give its rows to the emitter, so an expansion on it would emit rows as they were read.
        assert expansionPlan == null || useTwoPhase == false : "an expanding read must not take the two-phase path";
        this.deferredStrictErrors = rowLimit != FormatReader.NO_LIMIT
            && rowDropHelper == null
            && coercionWarnings() == null
            && useTwoPhase == false
            && (emitter != RowEmitter.AS_READ || stagedPredicateEval || hasFalliblePredicateCast) ? new DeferredStrictErrors() : null;
        this.capInputForStrictListCast = rowLimit != FormatReader.NO_LIMIT
            && rowDropHelper == null
            && coercionWarnings() == null
            && hasStrictListCast(columnInfos, expansionPlan);
        this.prefetchDepthFloor = computePrefetchDepthForPaths(reader.getRowGroups(), this.projectedColumnIndexPaths);
        this.prefetchDepth = this.prefetchDepthFloor;

        reader.setRequestedSchema(projectedSchema);

        prefetchFirstRowGroup();
    }

    /**
     * Seeds the prefetch queue at construction time so that the first {@link #advanceRowGroup()}
     * call finds ready data instead of falling through to synchronous I/O. Storage without
     * {@link StorageObject#supportsNativeAsync()} stays on that sync path. The first group
     * {@link NodeByteBudget#tryAdmit}s, then {@link NodeByteBudget#admitAsync} if refused, and
     * this method returns without waiting — {@link #waitForReady()} parks until the ticket and
     * GET complete.
     */
    private void prefetchFirstRowGroup() {
        if (storageObject == null || storageObject.supportsNativeAsync() == false) {
            return;
        }
        if (dynamicThreshold != null && dynamicThreshold.noFurtherCandidates()) {
            return;
        }
        if (budgetExhausted()) {
            return;
        }
        int startOrdinal = nextSurvivingRowGroupOrdinal(0);
        fillPrefetchQueue(startOrdinal, true);
    }

    /**
     * Fills the prefetch queue starting from ordinal {@code fromOrdinal}. Admission requires
     * both {@code size < prefetchDepth} (count wish) and, when the queue is non-empty,
     * {@code queuedPrefetchBytes + nextI/O <= prefetchByteBudget} (queue depth is I/O-sized;
     * the node byte budget holds the full reservation). The node-wide
     * {@link ParquetIoWatermark} is a second gate: look-ahead is refused when {@code used + next}
     * would exceed {@code heap / 8}. A required empty-queue group (constructor first group or a
     * re-ticket) uses {@link ParquetIoWatermark#admitAsync} instead of parking this thread. Refills
     * from {@link #triggerNextRowGroupPrefetch} always
     * use non-blocking {@code tryAdmit}, including when the queue is empty — that empty queue is the
     * next group, not the current one; {@link #waitForReady()} parks until a later re-ticket grants.
     * Breaker
     * accounting for the prefetched bytes happens inside {@code readBytesAsync}. Actual
     * {@code DirectReadBuffer} sizes are charged to the watermark at alloc; each alloc drops
     * that many leftover {@link ParquetIoWatermark.AdmitHold} estimate bytes so sibling in-flight
     * GETs stay charged. Leftover I/O estimate is dropped when the future settles; decode
     * working-set stays on the hold until the group releases. If a prefetch trips the breaker it
     * surfaces as a failed future. Async storage re-tickets once; a second miss fails the query.
     * Local disk still falls back to breaker-accounted sync I/O for that row group.
     */
    private void fillPrefetchQueue(int fromOrdinal) {
        fillPrefetchQueue(fromOrdinal, false);
    }

    private void fillPrefetchQueue(int fromOrdinal, boolean firstGroupMayBlock) {
        if (storageObject == null || storageObject.supportsNativeAsync() == false) {
            return;
        }
        List<BlockMetaData> rowGroups = reader.getRowGroups();
        int nextOrdinal = fromOrdinal;
        while (pendingPrefetches.size() < prefetchDepth && nextOrdinal < rowGroups.size()) {
            if (budgetExhausted()) {
                break;
            }
            boolean required = firstGroupMayBlock && pendingPrefetches.isEmpty();
            if (limitPrefetchCovered(required)) {
                break;
            }
            if (dynamicThreshold != null && dynamicThreshold.noFurtherCandidates()) {
                break;
            }
            BlockMetaData nextBlock = rowGroups.get(nextOrdinal);
            if (rowGroupDominatedByThreshold(nextBlock)) {
                nextOrdinal = nextSurvivingRowGroupOrdinal(nextOrdinal + 1);
                continue;
            }
            // Trivially-passes groups fetch every projected column on one ticket so peak is
            // P1+P2 until rollover. The filter path keeps predicate-only Phase 1.
            boolean trivialFull = triviallyPasses(nextOrdinal);
            Set<String> phaseColumns = useTwoPhase && trivialFull == false ? predicateColumnPaths : projectedColumnPaths;
            boolean fullProjection = phaseColumns == projectedColumnPaths;
            try {
                RowRanges nextRowRanges = allRowRanges != null && nextOrdinal < allRowRanges.length ? allRowRanges[nextOrdinal] : null;
                RowRanges thresholdRanges = thresholdRowRanges(nextOrdinal, nextBlock);
                if (thresholdRanges != null) {
                    if (thresholdRanges.isEmpty()) {
                        nextOrdinal = nextSurvivingRowGroupOrdinal(nextOrdinal + 1);
                        continue;
                    }
                    nextRowRanges = nextRowRanges == null ? thresholdRanges : nextRowRanges.intersect(thresholdRanges);
                }
                if (lateMaterialization) {
                    // Late-mat (single-phase or two-phase) handles row-level filtering itself via
                    // the survivor mask and would double-filter if ColumnIndex RowRanges were
                    // applied to the predicate-column prefetch here.
                    nextRowRanges = null;
                }
                RowRanges limitRanges = limitPrefixRowRanges(nextOrdinal, nextBlock, (long) rowBudget - limitCoveredRows());
                if (limitRanges != null) {
                    nextRowRanges = nextRowRanges == null ? limitRanges : nextRowRanges.intersect(limitRanges);
                }
                if (nextRowRanges != null && canSynchronizeListRows(nextOrdinal) == false) {
                    nextRowRanges = null;
                }
                if (nextRowRanges != null && nextRowRanges.isEmpty()) {
                    // Column-index eliminated this group: no rows, no GET. Skipping it leaves
                    // later matching groups queued. Do not enqueueEmptyPrefetch here — that path
                    // is for groups that still have rows (unsupported-only KEEP).
                    nextOrdinal = nextSurvivingRowGroupOrdinal(nextOrdinal + 1);
                    continue;
                }
                if (expandsWholeRowGroups()) {
                    nextRowRanges = null;
                }
                long prefetchBytes;
                Set<ColumnPath> phaseExactPaths = exactPathsFor(phaseColumns);
                if (nextRowRanges != null) {
                    prefetchBytes = ColumnChunkPrefetcher.computePrefetchBytes(
                        ColumnChunkPrefetcher.computeFilteredPageRangesForPaths(
                            nextBlock,
                            nextRowRanges,
                            preloadedMetadata,
                            nextOrdinal,
                            phaseExactPaths,
                            nextBlock.getRowCount()
                        )
                    );
                } else {
                    prefetchBytes = ColumnChunkPrefetcher.computePrefetchBytesForPaths(nextBlock, phaseExactPaths);
                }
                long decodeBytes = ParquetDecodeWorkingSet.estimateBytesForPaths(nextBlock, phaseExactPaths);
                boolean twoPhaseGroup = useTwoPhase && trivialFull == false;
                GroupAdmitBytes sizes = groupAdmitBytes(prefetchBytes, decodeBytes, nextBlock, twoPhaseGroup);
                if (prefetchBytes <= 0) {
                    // Zero-byte groups still have rows (unsupported-only KEEP). Queue a completed
                    // empty map so takePendingPrefetch sees success, not a miss that re-tickets
                    // and drainForFallback twice (AssertionError on esql_worker).
                    enqueueEmptyPrefetch(nextOrdinal);
                    nextOrdinal = nextSurvivingRowGroupOrdinal(nextOrdinal + 1);
                    continue;
                }
                // Queue depth is I/O-sized (max of the two phase I/O sizes); the node byte
                // budget holds the full reservation. Remaining capacity, not a sum: a huge
                // footer length cannot wrap a long add and admit a group we already know cannot
                // fit. When queued already exceeds the cap (empty-queue overrun), the
                // right-hand side is negative and any positive size fails the check.
                if (pendingPrefetches.isEmpty() == false && sizes.queueBytes() > prefetchByteBudget - queuedPrefetchBytes) {
                    break;
                }
                ParquetIoWatermark watermark = formatReader.ioWatermark();
                ParquetIoWatermark.AdmitHold admitHold = null;
                ParquetIoWatermark.ByteGate byteGate;
                if (watermark != null) {
                    admitHold = watermark.tryAdmit(sizes.reservation());
                    if (admitHold == null) {
                        if (required) {
                            startRequiredGroupTicket(
                                nextOrdinal,
                                nextBlock,
                                phaseColumns,
                                nextRowRanges,
                                decodeBytes,
                                sizes.reservation(),
                                sizes.queueBytes(),
                                twoPhaseGroup
                            );
                            return;
                        }
                        break;
                    }
                    byteGate = ParquetIoWatermark.ByteGate.GROUP_HOLD;
                } else {
                    byteGate = ParquetIoWatermark.ByteGate.UNGATED;
                }
                boolean reserved = admitHold != null;
                RowGroupIo lease = null;
                boolean queued = false;
                try {
                    lease = leaseFor(nextOrdinal);
                    CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = startPrefetchIo(
                        nextOrdinal,
                        nextBlock,
                        phaseColumns,
                        nextRowRanges,
                        lease,
                        watermark,
                        admitHold,
                        byteGate
                    );
                    if (admitHold != null && twoPhaseGroup == false) {
                        attachHoldToFuture(future, admitHold, decodeBytes);
                    }
                    enqueuePrefetch(
                        nextOrdinal,
                        future,
                        sizes.queueBytes(),
                        lease,
                        watermark,
                        required,
                        fullProjection,
                        decodeBytes,
                        admitHold
                    );
                    queued = true;
                    reserved = false;
                } finally {
                    if (reserved) {
                        admitHold.drop();
                    }
                    if (queued == false && lease != null && lease.isFinished() == false) {
                        lease.finish();
                        if (watermark != null) {
                            watermark.clearOwner(lease);
                        }
                        if (rowGroupLeases != null && rowGroupLeases[nextOrdinal] == lease) {
                            rowGroupLeases[nextOrdinal] = null;
                        }
                    }
                }
            } catch (Exception e) {
                if (firstGroupMayBlock && pendingPrefetches.isEmpty()) {
                    throw e instanceof RuntimeException runtime ? runtime : new ElasticsearchException(e);
                }
                logger.debug("Failed to initiate prefetch for row group [{}] in [{}]: {}", nextOrdinal, fileLocation, e.getMessage());
                break;
            }
            nextOrdinal = nextSurvivingRowGroupOrdinal(nextOrdinal + 1);
        }
    }

    private void startRequiredGroupTicket(
        int ordinal,
        BlockMetaData block,
        Set<String> columns,
        @Nullable RowRanges rowRanges,
        long decodeBytes,
        long reservation,
        long queueBytes,
        boolean retainHold
    ) {
        ParquetIoWatermark watermark = formatReader.ioWatermark();
        RowGroupIo lease = leaseFor(ordinal);
        boolean first = rowGroupOrdinal < 0 && pendingPrefetches.isEmpty();
        setPhase(first ? ReadinessPhase.OPEN_PENDING : ReadinessPhase.GROUP_TICKET_PENDING);
        ticketAbandoned.set(false);
        // I/O starts in consumeGrantedIo after grant. This lease holds no force-added bytes while waiting.
        SubscribableListener<ParquetIoWatermark.AdmitHold> ticket = watermark.admitAsync(
            reservation,
            lease,
            ticketCancel(lease),
            TICKET_GRANT_EXECUTOR
        );
        pendingTicket = ticket;
        ticket.addListener(ActionListener.wrap(hold -> {
            publishGrantedIo(
                new GrantedIo(hold, ordinal, block, columns, rowRanges, lease, watermark, queueBytes, decodeBytes, retainHold)
            );
        }, this::failReady));
    }

    /**
     * Starts the GET for a published ticket hold. Must run on the iterator consumer
     * ({@code esql_worker} / {@code hasNext}), never on the budget releaser thread.
     */
    private void consumeGrantedIo() {
        GrantedIo granted = grantedIo;
        if (granted == null) {
            return;
        }
        grantedIo = null;
        if (closed.get() || ticketAbandoned.get() || exhausted) {
            discardUnusedGrant(granted);
            signalReady();
            return;
        }
        if (rowGroupDominatedByThreshold(granted.block)) {
            discardUnusedGrant(granted);
            if (closed.get() || ticketAbandoned.get() || exhausted) {
                // close() already published DONE; setPhase(DECODING) would overwrite it.
                signalReady();
                return;
            }
            // Unpark waiters so advanceRowGroup can skip this group. Bare signalReady() leaves
            // GROUP_TICKET_PENDING / OPEN_PENDING and waitForReady parks with nothing outstanding.
            setPhase(ReadinessPhase.DECODING);
            return;
        }
        boolean reserved = true;
        try {
            CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = startPrefetchIo(
                granted.ordinal,
                granted.block,
                granted.columns,
                granted.rowRanges,
                granted.lease,
                granted.watermark,
                granted.hold,
                ParquetIoWatermark.ByteGate.GROUP_HOLD
            );
            if (granted.retainHold == false) {
                attachHoldToFuture(future, granted.hold, granted.decodeBytes);
            }
            enqueuePrefetch(
                granted.ordinal,
                future,
                granted.queueBytes,
                granted.lease,
                granted.watermark,
                true,
                granted.columns == projectedColumnPaths || granted.columns.equals(projectedColumnPaths),
                granted.decodeBytes,
                granted.hold
            );
            reserved = false;
            if (closed.get() || ticketAbandoned.get()) {
                cancelPendingPrefetch();
                signalReady();
            }
        } catch (Exception e) {
            if (reserved) {
                discardUnusedGrant(granted);
            }
            failReady(e);
        }
    }

    /**
     * Ends the scan once LIMIT is filled or a TopN threshold rules out every remaining group. No further row group can
     * add rows, so a granted ticket must not start its GET, and a still-pending ticket must be cancelled so its
     * reservation is released rather than held until {@link #close()}. Marking the ticket abandoned is what the ticket
     * and prefetch cancellation predicates observe.
     */
    // Visible for testing: a pending or granted ticket cannot be staged deterministically through tryAdvance().
    void endScan() {
        exhausted = true;
        ticketAbandoned.set(true);
        boolean hadPendingTicket = pendingTicket != null;
        pendingTicket = null;
        dropGrantedIo();
        ParquetIoWatermark watermark = formatReader.ioWatermark();
        if (hadPendingTicket && watermark != null) {
            // Only a queued ticket needs the node-wide wait queue to notice its cancellation; scanning it for
            // unrelated waiters would be wasted work.
            watermark.nodeByteBudget().wakeWaiters();
        }
        setPhase(ReadinessPhase.DONE);
        releaseHeldIo();
        signalReady();
    }

    private void publishGrantedIo(GrantedIo granted) {
        grantedIo = granted;
        pendingTicket = null;
        if (closed.get() || ticketAbandoned.get()) {
            dropGrantedIo();
        }
        signalReady();
    }

    private void dropGrantedIo() {
        GrantedIo granted = grantedIo;
        grantedIo = null;
        if (granted != null) {
            discardUnusedGrant(granted);
        }
    }

    /**
     * Drops a hold that never started a GET and finishes its lease so the node-wide overshoot
     * slot is not pinned until {@link #close()}.
     */
    private void discardUnusedGrant(GrantedIo granted) {
        granted.hold.drop();
        RowGroupIo lease = granted.lease;
        if (lease == null || lease.isFinished()) {
            return;
        }
        lease.finish();
        if (granted.watermark != null) {
            granted.watermark.clearOwner(lease);
        }
        if (rowGroupLeases != null
            && granted.ordinal >= 0
            && granted.ordinal < rowGroupLeases.length
            && rowGroupLeases[granted.ordinal] == lease) {
            rowGroupLeases[granted.ordinal] = null;
        }
    }

    private CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> startPrefetchIo(
        int ordinal,
        BlockMetaData block,
        Set<String> columns,
        @Nullable RowRanges rowRanges,
        RowGroupIo lease,
        ParquetIoWatermark watermark,
        @Nullable ParquetIoWatermark.AdmitHold admitHold,
        ParquetIoWatermark.ByteGate byteGate
    ) {
        Set<ColumnPath> exactColumns = exactPathsFor(columns);
        if (rowRanges != null) {
            try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, true)) {
                return ColumnChunkPrefetcher.prefetchAsyncForPaths(
                    storageObject,
                    block,
                    exactColumns,
                    rowRanges,
                    preloadedMetadata,
                    ordinal,
                    block.getRowCount(),
                    breaker,
                    watermark,
                    admitHold,
                    formatReader.footerBytes(),
                    byteGate
                );
            }
        }
        try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, true)) {
            return ColumnChunkPrefetcher.prefetchAsyncForPaths(
                storageObject,
                block,
                exactColumns,
                breaker,
                watermark,
                admitHold,
                formatReader.footerBytes(),
                byteGate
            );
        }
    }

    private void enqueuePrefetch(
        int ordinal,
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future,
        long prefetchBytes,
        RowGroupIo lease,
        ParquetIoWatermark watermark,
        boolean required,
        boolean fullProjection
    ) {
        enqueuePrefetch(ordinal, future, prefetchBytes, lease, watermark, required, fullProjection, 0L, null);
    }

    private void enqueuePrefetch(
        int ordinal,
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future,
        long prefetchBytes,
        RowGroupIo lease,
        ParquetIoWatermark watermark,
        boolean required,
        boolean fullProjection,
        long decodeBytes,
        @Nullable ParquetIoWatermark.AdmitHold hold
    ) {
        pendingPrefetches.addLast(new PendingPrefetch(ordinal, future, prefetchBytes, lease, watermark, fullProjection, decodeBytes, hold));
        queuedPrefetchBytes += prefetchBytes;
        watchPrefetch(future);
        if (required && future.isDone() == false) {
            setPhase(ReadinessPhase.GROUP_IO_PENDING);
        }
    }

    private void attachHoldToFuture(
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future,
        ParquetIoWatermark.AdmitHold hold,
        long decodeBytes
    ) {
        attachHoldToFuture(future, hold, decodeBytes, true);
    }

    private void attachHoldToFuture(
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future,
        ParquetIoWatermark.AdmitHold hold,
        long decodeBytes,
        boolean dropOnError
    ) {
        attachHoldToFuture(future, hold, decodeBytes, dropOnError, () -> closed.get() || ticketAbandoned.get());
    }

    private static void attachHoldToFuture(
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future,
        ParquetIoWatermark.AdmitHold hold,
        long decodeBytes,
        boolean dropOnError,
        BooleanSupplier abandoned
    ) {
        future.whenComplete((chunks, error) -> {
            if (abandoned.getAsBoolean()) {
                // Close/abandon always drops; dropOnError=false is only for a live Phase-2 retry.
                // Do not release chunks here — DirectReadBuffer.close() is not idempotent.
                hold.drop();
                return;
            }
            if (error != null || chunks == null) {
                if (dropOnError) {
                    hold.drop();
                }
            } else {
                hold.dropIoRemainder(decodeBytes);
            }
        });
    }

    private void enqueueEmptyPrefetch(int ordinal) {
        enqueuePrefetch(
            ordinal,
            CompletableFuture.completedFuture(new ColumnChunkPrefetcher.PrefetchedChunks(new TreeMap<>(), () -> {})),
            0L,
            null,
            null,
            false,
            true
        );
    }

    private void watchPrefetch(CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future) {
        future.whenComplete((ignored, error) -> signalReady());
    }

    private BooleanSupplier ticketCancel(RowGroupIo lease) {
        BooleanSupplier ambient = StorageRetryCancellation.current();
        BooleanSupplier captured = ambient == null ? () -> false : ambient;
        return () -> closed.get() || ticketAbandoned.get() || captured.getAsBoolean() || (lease != null && lease.isCancelled());
    }

    private void setPhase(ReadinessPhase phase) {
        this.readinessPhase = phase;
        if (phase == ReadinessPhase.DECODING || phase == ReadinessPhase.DONE) {
            signalReady();
        }
    }

    ReadinessPhase readinessPhase() {
        return readinessPhase;
    }

    private boolean isReadyNow() {
        // An exhausted LIMIT is ready: no further row group can add rows, so a caller must not park
        // on an in-flight prefetch; tryAdvance() then returns EOF and releases it.
        if (pendingFailure != null || closed.get() || exhausted || budgetExhausted()) {
            return true;
        }
        if (hasBufferedRows()) {
            return true;
        }
        if (grantedIo != null) {
            return true;
        }
        if (phase2Future != null) {
            return phase2Future.isDone();
        }
        SubscribableListener<ParquetIoWatermark.AdmitHold> ticket = pendingTicket;
        if (ticket != null && ticket.isDone() == false) {
            return false;
        }
        int needed = neededRowGroupOrdinal();
        for (PendingPrefetch pending : pendingPrefetches) {
            if (pending.ordinal() == needed) {
                return pending.future().isDone();
            }
        }
        PendingPrefetch head = pendingPrefetches.peekFirst();
        if (head != null && head.ordinal() != needed) {
            // Stale prefix (ordinal < needed) or empty current (ordinal > needed): takePendingPrefetch
            // can dequeue/skip without parking on the wrong group's future.
            return true;
        }
        return switch (readinessPhase) {
            case OPEN_PENDING, GROUP_TICKET_PENDING, GROUP_IO_PENDING, PHASE2_IO_PENDING -> false;
            case DECODING, DONE -> true;
        };
    }

    private void signalReady() {
        SubscribableListener<Void> listener = pendingReady.getAndSet(null);
        if (listener == null) {
            return;
        }
        Exception failure = pendingFailure;
        if (failure != null) {
            listener.onFailure(failure);
        } else {
            listener.onResponse(null);
        }
    }

    private void failReady(Exception e) {
        dropGrantedIo();
        closePhase2Pending();
        if (closed.get() || ticketAbandoned.get()) {
            // A ticket abandoned by close() or by LIMIT EOF is cancelled on purpose; that is not a read failure.
            signalReady();
            return;
        }
        pendingFailure = e;
        readinessPhase = ReadinessPhase.DONE;
        SubscribableListener<Void> listener = pendingReady.getAndSet(null);
        if (listener != null) {
            listener.onFailure(e);
        }
    }

    private void throwIfFailed() {
        Exception failure = pendingFailure;
        if (failure == null) {
            return;
        }
        if (failure instanceof RuntimeException runtimeException) {
            throw runtimeException;
        }
        throw new ElasticsearchException(failure);
    }

    private void awaitReady() {
        throwIfFailed();
        SubscribableListener<Void> ready = waitForReady();
        if (ready.isDone()) {
            throwIfFailed();
            return;
        }
        CompletableFuture<Void> future = new CompletableFuture<>();
        ready.addListener(ActionListener.wrap(v -> future.complete(null), future::completeExceptionally));
        StorageRetryCancellation.getWithCancellationChecks(future);
        throwIfFailed();
    }

    @Override
    public SubscribableListener<Void> waitForReady() {
        throwIfFailed();
        if (isReadyNow()) {
            return SubscribableListener.newSucceeded(null);
        }
        ioParked = true;
        SubscribableListener<Void> existing = pendingReady.get();
        if (existing != null) {
            return existing;
        }
        SubscribableListener<Void> fresh = new SubscribableListener<>();
        if (pendingReady.compareAndSet(null, fresh) == false) {
            return pendingReady.get();
        }
        if (isReadyNow()) {
            signalReady();
            return SubscribableListener.newSucceeded(null);
        }
        return fresh;
    }

    /**
     * M1: drop look-ahead only. The current group's reservation and overshoot owner stay until
     * that group releases. The reservation is never revoked here. Clearing the owner while
     * those bytes remain charged would admit a second overshoot. {@code waitForSpace} is the
     * driver, not a byte-gate waiter, so this is not a deadlock. The next group's later
     * re-request does not spend that group's GET retry.
     */
    @Override
    public void revokeOvershootOnPark() {
        cancelPendingPrefetch();
    }

    @Override
    public Page tryAdvance() {
        throwIfFailed();
        if (closed.get() || exhausted) {
            consumeGrantedIo();
            return null;
        }
        if (budgetExhausted()) {
            endScan();
            return null;
        }
        consumeGrantedIo();
        if (hasBufferedRows() == false) {
            if (isReadyNow() == false) {
                return null;
            }
            try {
                if (advanceRowGroup() == false) {
                    return null;
                }
            } catch (IOException | IllegalArgumentException e) {
                throw ParquetReadFailures.wrap(
                    e,
                    "Failed to read Parquet row group [" + (rowGroupOrdinal + 1) + "] in file [" + fileLocation + "]"
                );
            }
            if (hasBufferedRows() == false) {
                return null;
            }
        }
        return emitReadyPage();
    }

    @Override
    public boolean isExhausted() {
        throwIfFailed();
        return closed.get() || exhausted || budgetExhausted();
    }

    private boolean budgetExhausted() {
        return rowBudget != FormatReader.NO_LIMIT && rowBudget <= 0;
    }

    /**
     * Source rows already open or queued. Used to stop later-group prefetch and to prefix-clip
     * a later group's pages to the remaining need rather than the original {@link #rowBudget}.
     */
    private long limitCoveredRows() {
        long rows = 0;
        if (rowGroupOrdinal >= 0) {
            rows += rowsRemainingInGroup;
        }
        for (PendingPrefetch pending : pendingPrefetches) {
            rows += reader.getRowGroups().get(pending.ordinal()).getRowCount();
        }
        return rows;
    }

    /**
     * True when the open and queued row groups are sure to fill {@link #rowBudget}, so later groups would never be
     * read. For an unfiltered {@code LIMIT} every source row counts. A filtered one counts only the groups whose
     * statistics prove every row matches ({@link #allMatchLimit}): another group may yield no survivors. That credit
     * never stops a {@code required} admission, the group the scan is waiting on: refusing it would fail the scan
     * (defensive, as a required admission starts with an empty queue and no open group).
     * Both counts are taken from the live queue on each call, so a group is not counted twice across a rollover, a
     * cancellation or a granted ticket.
     */
    private boolean limitPrefetchCovered(boolean required) {
        if (unfilteredLimit) {
            return limitCoveredRows() >= rowBudget;
        }
        return allMatchLimit && required == false && allMatchCoveredRows() >= rowBudget;
    }

    /**
     * Rows of the open group, when it is all-match, plus those of the queued all-match groups. An undecided group adds
     * nothing. The open group is the one built, not just chosen: until then {@link #rowsRemainingInGroup} may still
     * describe the previous group.
     */
    private long allMatchCoveredRows() {
        long rows = rowGroup != null && currentRowGroupTriviallyPasses ? rowsRemainingInGroup : 0;
        for (PendingPrefetch pending : pendingPrefetches) {
            int ordinal = pending.ordinal();
            if (triviallyPasses(ordinal)) {
                rows += reader.getRowGroups().get(ordinal).getRowCount();
            }
        }
        return rows;
    }

    /**
     * True when every row of the group at {@code ordinal} matches the pushed filter, by footer statistics or by the
     * dictionaries read for pruning. Look-ahead and the open group must agree, so both ask here.
     */
    private boolean triviallyPasses(int ordinal) {
        if (triviallyPassesPredicate == null) {
            return false;
        }
        if (dictionaryAllMatch != null && dictionaryAllMatch[ordinal]) {
            return true;
        }
        if (triviallyPassesVerdicts == null) {
            triviallyPassesVerdicts = new Boolean[reader.getRowGroups().size()];
        }
        Boolean verdict = triviallyPassesVerdicts[ordinal];
        if (verdict == null) {
            verdict = TriviallyPassesChecker.check(
                triviallyPassesPredicate,
                reader.getRowGroups().get(ordinal),
                triviallyPassesTemporalBoundsColumns,
                triviallyPassesNonNegativeLongColumns
            );
            triviallyPassesVerdicts[ordinal] = verdict;
        }
        return verdict;
    }

    /**
     * Prefix {@code [0, min(remainingNeed, rgRows))} when every projected column has an OffsetIndex
     * so filtered prefetch fetches dictionary + overlapping pages instead of the full chunk.
     * {@code remainingNeed} is the rows this group can still contribute ({@link #rowBudget} minus
     * already-open and already-queued groups at prefetch time; remaining {@link #rowBudget} at
     * decode time). Missing index on any projected column → {@code null} (full chunk):
     * {@link PrefetchedRowGroupBuilder} falls back to a sequential full-chunk read for index-less
     * columns, while {@code rowsRemainingInGroup} would still become {@code selectedRowCount()}
     * of the clipped ranges. Mixed files are rare enough that skipping the clip is safer.
     * A prefix that covers the whole group is also {@code null}: clipping would be a no-op.
     */
    private RowRanges limitPrefixRowRanges(int ordinal, BlockMetaData block, long remainingNeed) {
        if (unfilteredLimit == false) {
            return null;
        }
        if (hasAllOffsetIndexes(ordinal, projectedColumnIndexPaths) == false) {
            return null;
        }
        long rgRows = block.getRowCount();
        long end = Math.min(remainingNeed, rgRows);
        if (end <= 0) {
            return RowRanges.of(0, 0, rgRows);
        }
        if (end >= rgRows) {
            return null;
        }
        return RowRanges.of(0, end, rgRows);
    }

    /**
     * Whether an expansion needs every page of a row group. The positions of a child are list entries, which row ranges do
     * not select, so a group is skipped whole or not at all. The exception is the prefix of an unfiltered limit: each row
     * gives at least one output row, so the limit is met before the pages that were fetched run out.
     */
    private boolean expandsWholeRowGroups() {
        return emitter.needsEveryPage() && unfilteredLimit == false;
    }

    private boolean hasAllOffsetIndexes(int ordinal, Set<ColumnPath> columnPaths) {
        if (preloadedMetadata == null || columnPaths == null || columnPaths.isEmpty()) {
            return false;
        }
        for (ColumnPath path : columnPaths) {
            if (preloadedMetadata.getOffsetIndex(ordinal, path) == null) {
                return false;
            }
        }
        return true;
    }

    /**
     * Filtered repeated-column readers need page row indexes so parquet-mr can synchronize
     * columns whose pages have different row boundaries. Without an OffsetIndex for every list
     * column, fall back to full chunks and let the downstream RECHECK filter select rows.
     */
    private boolean canSynchronizeListRows(int ordinal) {
        return listColumnIndexPaths.isEmpty() || hasAllOffsetIndexes(ordinal, listColumnIndexPaths);
    }

    private boolean rowGroupDominatedByThreshold(BlockMetaData block) {
        if (dynamicThreshold == null || sortColumnPath == null || sortColumnPrimitiveType == null) {
            return false;
        }
        ColumnChunkMetaData sortColumn = sortColumn(block);
        if (sortColumn == null) {
            return false;
        }
        Statistics<?> statistics = sortColumn.getStatistics();
        if (statistics == null || statistics.isEmpty()) {
            return false;
        }
        if (statistics.hasNonNullValue() == false) {
            return dynamicThreshold.dominatesNulls(statistics.getNumNulls());
        }
        if (dynamicThreshold.elementType() == ElementType.BYTES_REF) {
            BytesRef min = bytesRefFromStats(statistics.genericGetMin());
            BytesRef max = bytesRefFromStats(statistics.genericGetMax());
            return min != null && max != null && dynamicThreshold.dominatesUtf8Sanitized(min, max, statistics.getNumNulls());
        }
        Long rawMin = rawValueFromStats(statistics.genericGetMin());
        Long rawMax = rawValueFromStats(statistics.genericGetMax());
        return rawMin != null && rawMax != null && dynamicThreshold.dominates(rawMin, rawMax, statistics.getNumNulls());
    }

    private RowRanges thresholdRowRanges(int rowGroupOrdinal, BlockMetaData block) {
        if (dynamicThreshold == null || sortColumnIndexPath == null || sortColumnPrimitiveType == null) {
            return null;
        }
        if (hasAmbiguousDottedPath(block, sortColumnPath)) {
            return null;
        }
        boolean isBytesRef = dynamicThreshold.elementType() == ElementType.BYTES_REF;
        if (isBytesRef && isStringSortColumn() == false) {
            return null;
        }
        ColumnIndex columnIndex = preloadedMetadata.getColumnIndex(rowGroupOrdinal, sortColumnIndexPath);
        OffsetIndex offsetIndex = preloadedMetadata.getOffsetIndex(rowGroupOrdinal, sortColumnIndexPath);
        if (columnIndex == null || offsetIndex == null) {
            return null;
        }
        return thresholdRowRanges(
            dynamicThreshold,
            isBytesRef,
            columnIndex,
            offsetIndex,
            block.getRowCount(),
            isBytesRef ? null : this::rawValueFromPageIndex
        );
    }

    /** Package-private so tests can cover synthetic {@link ColumnIndex} cases such as absent {@code nullCounts}. */
    static RowRanges thresholdRowRanges(
        DynamicThreshold threshold,
        boolean isBytesRef,
        ColumnIndex columnIndex,
        OffsetIndex offsetIndex,
        long rowCount,
        @Nullable Function<ByteBuffer, Long> rawValueDecoder
    ) {
        int pageCount = offsetIndex.getPageCount();
        List<ByteBuffer> minValues = columnIndex.getMinValues();
        List<ByteBuffer> maxValues = columnIndex.getMaxValues();
        List<Boolean> nullPages = columnIndex.getNullPages();
        List<Long> nullCounts = columnIndex.getNullCounts();
        if (minValues.size() != pageCount || maxValues.size() != pageCount) {
            return null;
        }
        List<long[]> surviving = new ArrayList<>();
        for (int page = 0; page < pageCount; page++) {
            long pageStart = offsetIndex.getFirstRowIndex(page);
            long pageEnd = (page + 1 < pageCount) ? offsetIndex.getFirstRowIndex(page + 1) : rowCount;
            if (nullPages != null && page < nullPages.size() && Boolean.TRUE.equals(nullPages.get(page))) {
                if (threshold.dominatesNulls(pageEnd - pageStart) == false) {
                    surviving.add(new long[] { pageStart, pageEnd });
                }
                continue;
            }
            boolean hasNullCount = nullCounts != null && page < nullCounts.size();
            if (hasNullCount == false && threshold.nullsFirst()) {
                surviving.add(new long[] { pageStart, pageEnd });
                continue;
            }
            long nullCount = hasNullCount ? nullCounts.get(page) : 0L;
            boolean dominated;
            if (isBytesRef) {
                BytesRef min = bytesRefFromPageIndex(minValues.get(page));
                BytesRef max = bytesRefFromPageIndex(maxValues.get(page));
                dominated = min != null && max != null && threshold.dominatesUtf8Sanitized(min, max, nullCount);
            } else {
                Long rawMin = rawValueDecoder.apply(minValues.get(page));
                Long rawMax = rawValueDecoder.apply(maxValues.get(page));
                dominated = rawMin != null && rawMax != null && threshold.dominates(rawMin, rawMax, nullCount);
            }
            if (dominated == false) {
                surviving.add(new long[] { pageStart, pageEnd });
            }
        }
        return RowRanges.fromUnsorted(surviving, rowCount);
    }

    /**
     * Returns {@code true} when more than one column chunk in {@code block} shares {@code dottedPath}.
     * {@link PreloadedRowGroupMetadata} keys column and offset indexes by dotted path, so lookup is
     * unsafe when literal and nested paths collide (e.g. {@code ["a.b"]} and {@code ["a", "b"]}).
     */
    static boolean hasAmbiguousDottedPath(BlockMetaData block, String dottedPath) {
        int matches = 0;
        for (ColumnChunkMetaData column : block.getColumns()) {
            if (column.getPath().toDotString().equals(dottedPath) && ++matches > 1) {
                return true;
            }
        }
        return false;
    }

    private ColumnChunkMetaData sortColumn(BlockMetaData block) {
        return sortColumn(block, sortColumnDescriptor);
    }

    static ColumnChunkMetaData sortColumn(BlockMetaData block, ColumnDescriptor descriptor) {
        String[] expected = descriptor.getPath();
        for (ColumnChunkMetaData column : block.getColumns()) {
            if (Arrays.equals(column.getPath().toArray(), expected)) {
                return column;
            }
        }
        return null;
    }

    /**
     * Extract a column's raw string statistic ({@code min}/{@code max}) as a {@link BytesRef} for
     * {@code BYTES_REF} thresholding. The column must be physically {@code BINARY} <em>and</em> carry
     * a {@link LogicalTypeAnnotation.StringLogicalTypeAnnotation}, which is the only annotation that
     * guarantees the column's statistics use the unsigned UTF-8 byte order of {@link BytesRef#compareTo}
     * and the encoded TopN bound. This mirrors the ORC reader's {@code isStringFamily} gate.
     * <p>
     * Restricting to that annotation is deliberately conservative. A {@code DECIMAL}-as-binary column
     * (which a UNION_BY_NAME shape can route here when the logical column is a string) computes its
     * min/max with a <em>numeric</em> comparator, so reusing those bounds against a string bound would
     * be incorrect; other unannotated {@code BINARY} columns (raw bytes, JSON/BSON) are byte-comparable
     * in principle but are skipped here for safety and ORC parity rather than pruned. All such columns
     * return {@code null} so the row group is never skipped.
     */
    private BytesRef bytesRefFromStats(Object value) {
        if (value instanceof Binary binary && isStringSortColumn()) {
            return new BytesRef(binary.getBytes());
        }
        return null;
    }

    private boolean isStringSortColumn() {
        return sortColumnPrimitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BINARY
            && sortColumnPrimitiveType.getLogicalTypeAnnotation() instanceof LogicalTypeAnnotation.StringLogicalTypeAnnotation;
    }

    /**
     * Zero-copy view of a page-index string bound without mutating {@code buf.position()} or
     * {@code buf.limit()}. An empty buffer represents the valid empty string {@code ""}, not null.
     */
    @Nullable
    static BytesRef bytesRefFromPageIndex(@Nullable ByteBuffer buf) {
        if (buf == null) {
            return null;
        }
        int len = buf.remaining();
        if (len == 0) {
            return new BytesRef();
        }
        if (buf.hasArray()) {
            return new BytesRef(buf.array(), buf.arrayOffset() + buf.position(), len);
        }
        byte[] copy = new byte[len];
        buf.get(buf.position(), copy, 0, len);
        return new BytesRef(copy);
    }

    private Long rawValueFromStats(Object value) {
        if (value == null) {
            return null;
        }
        ElementType elementType = dynamicThreshold.elementType();
        return switch (elementType) {
            case LONG -> {
                if (sortColumnPrimitiveType.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT64) {
                    yield null;
                }
                long raw = ((Number) value).longValue();
                // An unsigned_long sort column's blocks are sign-flip-encoded (ESQL's canonical representation).
                // Transform only UINT_64 stats, whose unsigned ordering is preserved by that encoding; a plain
                // signed INT64 declared unsigned_long has signed-ordered stats and must decline.
                if (sortColumnIsUnsignedLong) {
                    yield unsignedLongStat(raw);
                }
                // A plain long sort column has no relation and its raw value is its decoded value. A rescaled temporal
                // one must be mapped into the decoded domain the threshold bound lives in, or the comparison skips the
                // wrong groups. A null relation on a temporal column (DECIMAL/unsigned, or TIME under a declared
                // type the relation does not cover) declines the skip — safe.
                if (sortDecodeRelation == null) {
                    // Decline the skip when decode scales relative to the raw stats but no exact relation was
                    // resolved: a temporal column with no relation (DECIMAL/unsigned, or TIME where the declared
                    // type is not date_nanos), OR a plain LONG whose annotation still scales (declared long over
                    // TIMESTAMP(MICROS) or over TIME(MICROS); an INFERRED TIME(MICROS) is date_nanos now, not a
                    // long, and resolves a ScaleUp relation rather than arriving here) — the
                    // comparison would otherwise skip the wrong groups. Only a genuinely non-scaling long passes its
                    // raw value through.
                    yield (sortColumnIsTemporal || sortColumnAnnotationScales) ? null : raw;
                }
                yield DeclaredTypeCoercions.rawStatToDecoded(sortDecodeRelation, raw);
            }
            case INT -> {
                if (sortColumnPrimitiveType.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT32) {
                    yield null;
                }
                // Decline when the annotation rescales: the raw stat lives in a different unit than the decoded bound.
                // Mirrors the same gate in the LONG arm; rawDecodeRelation returns nothing for INT32, so no mapping
                // is ever resolvable and declining is the only correct answer.
                if (sortColumnAnnotationScales) {
                    yield null;
                }
                int raw = ((Number) value).intValue();
                // UINT_32 footer statistics are ordered unsigned, so sign-extension would produce a negative long for
                // values above Integer.MAX_VALUE. Widen unsigned to match normalizeStatValue's treatment.
                yield ParquetColumnDecoding.isUnsignedInt32(sortColumnPrimitiveType) ? Integer.toUnsignedLong(raw) : (long) raw;
            }
            case DOUBLE -> {
                if (sortColumnPrimitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.DOUBLE
                    || sortColumnPrimitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.FLOAT) {
                    double d = ((Number) value).doubleValue();
                    yield Double.isNaN(d) ? null : NumericUtils.doubleToSortableLong(d);
                }
                yield null;
            }
            case BOOLEAN -> sortColumnPrimitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BOOLEAN
                ? (((Boolean) value) ? 1L : 0L)
                : null;
            default -> null;
        };
    }

    private Long rawValueFromPageIndex(ByteBuffer value) {
        if (value == null || value.remaining() == 0) {
            return null;
        }
        // Parquet page-index bounds use the type's plain encoding; numeric plain values are little-endian.
        ByteBuffer ordered = value.duplicate().order(ByteOrder.LITTLE_ENDIAN);
        return switch (dynamicThreshold.elementType()) {
            case LONG -> {
                if (sortColumnPrimitiveType.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT64) {
                    yield null;
                }
                long raw = ordered.getLong();
                // Same mapping and physical-ordering gate as rawValueFromStats.
                if (sortColumnIsUnsignedLong) {
                    yield unsignedLongStat(raw);
                }
                // Same mapping as rawValueFromStats: a rescaled temporal column's page bound must reach the decoded
                // domain the threshold lives in; a plain long is the identity; a temporal column with no exact
                // relation declines the page skip.
                if (sortDecodeRelation == null) {
                    yield (sortColumnIsTemporal || sortColumnAnnotationScales) ? null : raw;
                }
                yield DeclaredTypeCoercions.rawStatToDecoded(sortDecodeRelation, raw);
            }
            case INT -> {
                // Same rescale-decline and unsigned-widening gates as rawValueFromStats.
                if (sortColumnPrimitiveType.getPrimitiveTypeName() != PrimitiveType.PrimitiveTypeName.INT32) {
                    yield null;
                }
                if (sortColumnAnnotationScales) {
                    yield null;
                }
                int raw = ordered.getInt();
                yield ParquetColumnDecoding.isUnsignedInt32(sortColumnPrimitiveType) ? Integer.toUnsignedLong(raw) : (long) raw;
            }
            case DOUBLE -> switch (sortColumnPrimitiveType.getPrimitiveTypeName()) {
                case FLOAT -> {
                    float f = ordered.getFloat();
                    yield Float.isNaN(f) ? null : NumericUtils.doubleToSortableLong(f);
                }
                case DOUBLE -> {
                    double d = ordered.getDouble();
                    yield Double.isNaN(d) ? null : NumericUtils.doubleToSortableLong(d);
                }
                default -> null;
            };
            case BOOLEAN -> sortColumnPrimitiveType.getPrimitiveTypeName() == PrimitiveType.PrimitiveTypeName.BOOLEAN
                ? (ordered.get() != 0 ? 1L : 0L)
                : null;
            default -> null;
        };
    }

    /**
     * Maps a raw {@code UINT_64} statistic into the sign-flip-encoded domain used by ESQL blocks and the TopN
     * threshold. A plain signed {@code INT64} declared as {@code UNSIGNED_LONG} cannot use this mapping: its min/max
     * were selected under signed ordering, so a range spanning both sign halves would have its endpoints reversed
     * after the sign flip and could make threshold pruning discard competitive rows.
     */
    private Long unsignedLongStat(long raw) {
        return ParquetColumnDecoding.isUnsignedInt64(sortColumnPrimitiveType) ? ParquetColumnDecoding.encodeUnsignedLong(raw) : null;
    }

    /** Projected-size threshold that raises the initial count floor to 3. Not a memory cap; see {@link #MAX_QUEUED_PREFETCH_BYTES}. */
    private static final long DEEPER_PREFETCH_BYTES = 32_000_000L;
    /**
     * Cap on unread queued prefetch bytes per iterator. Queue depth is I/O-sized
     * ({@code max} of the two phase I/O sizes); the node byte budget holds the full reservation.
     * Distinct from {@link #DEEPER_PREFETCH_BYTES}, which only sizes the initial count floor.
     * An empty queue always admits one row group even when that group exceeds this cap, so the
     * scan cannot stall waiting for a group that never starts.
     */
    static final long MAX_QUEUED_PREFETCH_BYTES = 32_000_000L;
    private static final long SHALLOW_PREFETCH_BYTES = 8_000_000L;
    static final int MAX_PREFETCH_DEPTH = 8;
    private static final int PREFETCH_DEPTH_GROWTH = 2;
    static final int SHRINK_AFTER_NO_STALLS = 3;
    private static final double BREAKER_GROWTH_THRESHOLD = 0.75;

    /**
     * Computes the initial (floor) prefetch depth from the projected byte footprint of the
     * first row group. This value serves as the floor for the adaptive depth — the runtime
     * stall detector may increase depth up to {@link #MAX_PREFETCH_DEPTH} but never below
     * this byte-based result. {@link #limitPrefetchCovered} still stops the queue once open
     * plus queued groups cover an unfiltered {@code LIMIT} budget, or all-match groups cover a
     * filtered one, so extra groups are not fetched even when this floor is greater than 1.
     */
    // Package-private for deterministic capped-request-wave policy tests.
    static int computePrefetchDepth(List<BlockMetaData> rowGroups, Set<String> projectedColumnPaths) {
        if (rowGroups.isEmpty()) {
            return 1;
        }
        BlockMetaData block = rowGroups.get(0);
        long projectedBytes = 0;
        for (ColumnChunkMetaData col : block.getColumns()) {
            if (projectedColumnPaths.contains(col.getPath().toDotString())) {
                projectedBytes += col.getTotalSize();
            }
        }
        return prefetchDepthForBytes(projectedBytes);
    }

    static int computePrefetchDepthForPaths(List<BlockMetaData> rowGroups, Set<ColumnPath> projectedColumnPaths) {
        if (rowGroups.isEmpty()) {
            return 1;
        }
        BlockMetaData block = rowGroups.get(0);
        long projectedBytes = 0;
        for (ColumnChunkMetaData col : block.getColumns()) {
            if (projectedColumnPaths.contains(col.getPath())) {
                projectedBytes += col.getTotalSize();
            }
        }
        return prefetchDepthForBytes(projectedBytes);
    }

    private static int prefetchDepthForBytes(long projectedBytes) {
        // Larger projected sizes need a higher count floor: an S3 GET for a 20MB string column
        // takes ~200ms while decode takes ~10ms, so single-ahead can't hide the latency.
        // {@link #MAX_QUEUED_PREFETCH_BYTES} limits unread queued bytes; the circuit breaker is
        // the allocate-time backstop if a footer estimate is wrong.
        //
        // Two-phase note: under two-phase the queued prefetches carry only predicate columns, so
        // the actual queued bytes are a fraction of {@code projectedBytes}. We intentionally keep
        // the depth sized on the full projection footprint because the synchronous Phase-2 fetch
        // we issue inside {@code advanceRowGroup} is what dominates per-row-group latency under
        // two-phase, and a deeper queue lets Phase 1 of the next row group overlap that wait.
        if (projectedBytes > DEEPER_PREFETCH_BYTES) {
            return 3;
        }
        if (projectedBytes > SHALLOW_PREFETCH_BYTES) {
            return 2;
        }
        return 1;
    }

    /**
     * The projected {@link ColumnInfo} for the sort column, found in a single scan of {@code columnInfos}, or
     * {@code null} when there is no sort column. Its {@link ColumnInfo#esqlType() esqlType} and
     * {@link ColumnInfo#dateFormatter() dateFormatter} are both read from this one lookup — the sort column's ESQL
     * type and its declared date format are no longer re-scanned independently.
     */
    @Nullable
    private static ColumnInfo findSortColumnInfo(@Nullable ColumnDescriptor sortColumnDescriptor, ColumnInfo[] columnInfos) {
        if (sortColumnDescriptor == null) {
            return null;
        }
        String[] expected = sortColumnDescriptor.getPath();
        for (ColumnInfo info : columnInfos) {
            if (info != null && info.descriptor() != null && Arrays.equals(info.descriptor().getPath(), expected)) {
                return info;
            }
        }
        return null;
    }

    /**
     * The raw-to-decoded relation for a temporal sort column, or {@code null} when the column is a plain long (its
     * raw value IS its decoded value) or admits no exact relation. Consulted once so the per-row-group skip is not a
     * per-consumer re-derivation of the unit rule. Both the ESQL type and the declared format come from the single
     * {@link #findSortColumnInfo} lookup the constructor already performed.
     */
    @Nullable
    private static DeclaredTypeCoercions.RawDecodeRelation resolveSortDecodeRelation(
        PrimitiveType sortColumnPrimitiveType,
        @Nullable DataType sortType,
        @Nullable ColumnInfo sortInfo
    ) {
        if (sortColumnPrimitiveType == null || sortInfo == null) {
            return null;
        }
        if (sortType != DataType.DATETIME && sortType != DataType.DATE_NANOS) {
            return null;
        }
        DateFormatter formatter = sortInfo.dateFormatter();
        return ParquetColumnDecoding.rawDecodeRelation(sortColumnPrimitiveType, sortType, formatter == null ? null : formatter.pattern());
    }

    private static Set<String> buildProjectedColumnPaths(ColumnInfo[] columnInfos) {
        Set<String> paths = new HashSet<>();
        for (ColumnInfo info : columnInfos) {
            // The synthetic row-position slot has no Parquet descriptor — skip it: column-path
            // sets feed the prefetcher and column-reader-store wiring, both of which only deal
            // with real on-disk columns. {@link #buildRowPositionBlock} fills its slot directly.
            if (info != null && info.isRowPosition() == false) {
                paths.add(String.join(".", info.descriptor().getPath()));
            }
        }
        return paths;
    }

    private static Set<ColumnPath> buildProjectedColumnIndexPaths(ColumnInfo[] columnInfos) {
        Set<ColumnPath> paths = new HashSet<>();
        for (ColumnInfo info : columnInfos) {
            if (info != null && info.isRowPosition() == false) {
                paths.add(ColumnPath.get(info.descriptor().getPath()));
            }
        }
        return paths;
    }

    private static Set<ColumnPath> buildListColumnIndexPaths(ColumnInfo[] columnInfos) {
        Set<ColumnPath> paths = new HashSet<>();
        for (ColumnInfo info : columnInfos) {
            if (info != null && info.isRowPosition() == false && info.maxRepLevel() > 0) {
                paths.add(ColumnPath.get(info.descriptor().getPath()));
            }
        }
        return paths;
    }

    /**
     * Builds an immutable subset of {@link #projectedColumnPaths}: when {@code wantPredicate} is
     * {@code true} the result contains the dotted paths of predicate columns, otherwise it
     * contains the projection-only columns (i.e., projected columns that are not predicate
     * columns).
     */
    private static Set<String> buildColumnPaths(ColumnInfo[] columnInfos, boolean[] isPredicateColumn, boolean wantPredicate) {
        Set<String> paths = new HashSet<>();
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] != null && columnInfos[i].isRowPosition() == false && isPredicateColumn[i] == wantPredicate) {
                paths.add(String.join(".", columnInfos[i].descriptor().getPath()));
            }
        }
        return paths;
    }

    private static Set<ColumnPath> buildColumnIndexPaths(ColumnInfo[] columnInfos, boolean[] isPredicateColumn, boolean wantPredicate) {
        Set<ColumnPath> paths = new HashSet<>();
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] != null && columnInfos[i].isRowPosition() == false && isPredicateColumn[i] == wantPredicate) {
                paths.add(ColumnPath.get(columnInfos[i].descriptor().getPath()));
            }
        }
        return paths;
    }

    /**
     * Predicate-byte ratio threshold above which two-phase I/O is disabled because the projection
     * columns are not large enough relative to predicate columns to justify the extra round trip.
     * The single-phase late-mat path remains in effect in that case — late-mat itself has no
     * byte-ratio gate (it is enabled whenever the iterator has projection-only columns to defer
     * decode for); only the more expensive two-phase prefetch is gated here. The threshold is
     * deliberately conservative: two-phase amortizes a sequential predicate-then-projection
     * dependency and only wins when the projection columns clearly dominate the byte footprint.
     */
    static final double TWO_PHASE_PREDICATE_BYTE_RATIO_THRESHOLD = 0.4;

    /**
     * Returns {@code true} when the iterator should run with two-phase I/O for the lifetime of
     * this scan. The decision is fixed at construction time so the prefetch pipeline and the
     * decode loop can specialize accordingly without per-row-group branching.
     *
     * <p>Two-phase requires (a) late materialization to be active, (b) at least one
     * projection-only column (otherwise Phase 2 has nothing to fetch), (c) a storage object that
     * benefits from skipping bytes (i.e., remote — proxied here via
     * {@link StorageObject#supportsNativeAsync()}; today this is the de-facto remote signal,
     * overridden by every cloud-backed {@code StorageObject} in the codebase — {@code S3StorageObject},
     * {@code GcsStorageObject}, {@code AzureStorageObject}, and {@code HttpStorageObject} — and not
     * by any local-only implementation. If a future {@code StorageObject} returns {@code true}
     * without remote-like fetch cost, this gate may activate two-phase where it isn't profitable;
     * the fallback is the single-phase late-mat path, so the worst case is wasted CPU on the
     * unnecessary survivor-mask plumbing rather than incorrect results.), (d) no list columns
     * (their decode path needs a unified {@code ColumnReadStoreImpl} that we don't split between
     * predicate and projection stores), and (e) the projected bytes must be dominated by
     * projection-only columns rather than predicate columns.
     */
    private Set<ColumnPath> exactPathsFor(Set<String> columns) {
        if (columns == projectedColumnPaths) {
            return projectedColumnIndexPaths;
        }
        if (columns == predicateColumnPaths) {
            return predicateColumnIndexPaths;
        }
        if (columns == projectionOnlyColumnPaths) {
            return projectionOnlyColumnIndexPaths;
        }
        throw new IllegalArgumentException("Unexpected column path set: " + columns);
    }

    private static boolean shouldUseTwoPhase(
        boolean lateMaterialization,
        StorageObject storageObject,
        ColumnInfo[] columnInfos,
        List<BlockMetaData> rowGroups,
        Set<ColumnPath> projectedColumnPaths,
        Set<ColumnPath> predicateColumnPaths,
        Set<ColumnPath> projectionOnlyColumnPaths,
        String fileLocation
    ) {
        if (lateMaterialization == false) {
            return false;
        }
        if (projectionOnlyColumnPaths.isEmpty() || predicateColumnPaths.isEmpty()) {
            return false;
        }
        if (storageObject == null || storageObject.supportsNativeAsync() == false) {
            return false;
        }
        for (ColumnInfo info : columnInfos) {
            if (info != null && info.maxRepLevel() > 0) {
                // List columns need a single ColumnReadStoreImpl across all columns of a row
                // group; we'd have to either build that store from a merged page-read store or
                // teach two-phase about list decoding. Defer to follow-up work and stay on the
                // single-phase path when any list column appears.
                return false;
            }
        }
        long predicateBytes = 0;
        long totalBytes = 0;
        for (BlockMetaData block : rowGroups) {
            for (ColumnChunkMetaData col : block.getColumns()) {
                ColumnPath path = col.getPath();
                if (projectedColumnPaths.contains(path) == false) {
                    continue;
                }
                long size = col.getTotalSize();
                totalBytes += size;
                if (predicateColumnPaths.contains(path)) {
                    predicateBytes += size;
                }
            }
        }
        if (totalBytes <= 0) {
            return false;
        }
        double ratio = (double) predicateBytes / totalBytes;
        if (ratio >= TWO_PHASE_PREDICATE_BYTE_RATIO_THRESHOLD) {
            logger.debug(
                "Two-phase I/O disabled for [{}]: predicate columns occupy [{}%] of projected bytes (>= threshold [{}%])",
                fileLocation,
                (long) (ratio * 100),
                (long) (TWO_PHASE_PREDICATE_BYTE_RATIO_THRESHOLD * 100)
            );
            return false;
        }
        logger.debug(
            "Two-phase I/O enabled for [{}]: predicate columns occupy [{}%] of projected bytes, projection-only columns [{}]",
            fileLocation,
            (long) (ratio * 100),
            projectionOnlyColumnPaths.size()
        );
        return true;
    }

    static boolean[] classifyPredicateColumns(List<DatasetField> attributes, ColumnInfo[] columnInfos, ParquetPushedExpressions pushed) {
        return classifyPredicateColumns(attributes, columnInfos, pushed, false);
    }

    /**
     * Under {@code skip_row} with a pushed filter, every column whose read can report a failed row
     * ({@link ParquetColumnDecoding#decodeCanDropRow}) is also decoded in phase 1, over the whole batch. Failed
     * positions are then in source coordinates and can be cleared from the survivor mask before anything is
     * compacted; a failure reported later, over survivors only, could not be mapped back, and in two-phase the
     * {@code LIMIT} would already have been applied.
     */
    static boolean[] classifyPredicateColumns(
        List<DatasetField> attributes,
        ColumnInfo[] columnInfos,
        ParquetPushedExpressions pushed,
        boolean dropsRows
    ) {
        boolean[] marked = markColumns(attributes, columnInfos, pushed == null ? Set.of() : pushed.lateMaterializationColumnNames());
        if (dropsRows && pushed != null) {
            for (int i = 0; i < columnInfos.length; i++) {
                ColumnInfo info = columnInfos[i];
                if (info != null && info.isRowPosition() == false && ParquetColumnDecoding.decodeCanDropRow(info)) {
                    marked[i] = true;
                }
            }
        }
        return marked;
    }

    private static boolean[] markColumns(List<DatasetField> attributes, ColumnInfo[] columnInfos, Set<String> names) {
        boolean[] marked = new boolean[columnInfos.length];
        for (int i = 0; i < columnInfos.length; i++) {
            marked[i] = columnInfos[i] != null && names.contains(attributes.get(i).name());
        }
        return marked;
    }

    record EvalStage(List<Expression> expressions, int[] newColumns, int[] requiredColumns) {}

    private record StagedPredicateResult(int[] finalPositions, int finalCount) {}

    private record ExprCols(Expression expr, int[] cols) {}

    private static final int[] EMPTY_INT_ARRAY = new int[0];

    static boolean needsCastOrWarn(ColumnInfo info) {
        return ParquetColumnDecoding.needsBlockCast(info.fileEsqlType(), info.esqlType(), info.dateFormatter() != null)
            || ParquetColumnDecoding.decodeCanFailOrWarn(info);
    }

    /**
     * Partitions pushed conjuncts into a two-phase evaluation schedule:
     * <ol>
     *   <li>Phase 1 reproduces the exact parent ({@code canConvertWithoutIp}) schedule over
     *       {@code P}, keeping every {@code LIST} column referenced by {@code P} in the eager
     *       decode set before the first mask so parent expressions preserve their stage placement.</li>
     *   <li>Phase 2 appends newly admitted expressions ({@code N}) strictly after all parent stages
     *       so no cast or warning column introduced only by {@code N} (scalar or {@code LIST},
     *       {@code IP} or non-{@code IP}) is decoded before any rejecting parent stage.</li>
     * </ol>
     *
     * <p>Note on standalone mixed {@code OR} (e.g. {@code (keep == 1 AND src_ip == ...) OR tag == "ok"}):
     * {@code ParquetFilterPushdownSupport} pushes the whole {@code OR} as one top-level conjunct,
     * and {@link ParquetPushedExpressions#columnNamesOf} collects every arm, so such standalone
     * {@code OR}s are already evaluated in a single cast stage as on {@code main}; do not alter
     * {@code columnNamesOf} without preserving that contract.
     */
    static List<EvalStage> buildEvalStages(
        List<DatasetField> attributes,
        ColumnInfo[] columnInfos,
        boolean[] isPredicateColumn,
        ParquetPushedExpressions pushed
    ) {
        Map<String, Integer> predNameToCol = new HashMap<>();
        for (int col = 0; col < columnInfos.length; col++) {
            if (isPredicateColumn[col]) {
                predNameToCol.put(attributes.get(col).name(), col);
            }
        }

        List<ExprCols> parentExprs = new ArrayList<>();
        List<ExprCols> newExprs = new ArrayList<>();
        boolean[] eagerCol = new boolean[columnInfos.length];
        for (Expression expr : pushed.expressions()) {
            Set<String> names = ParquetPushedExpressions.columnNamesOf(expr);
            int[] cols = new int[names.size()];
            int count = 0;
            for (String name : names) {
                Integer col = predNameToCol.get(name);
                if (col != null) {
                    cols[count++] = col;
                }
            }
            if (count < cols.length) {
                cols = Arrays.copyOf(cols, count);
            }
            ExprCols entry = new ExprCols(expr, cols);
            if (ParquetFilterPushdownSupport.canConvertWithoutIp(expr)) {
                parentExprs.add(entry);
                for (int col : cols) {
                    if (columnInfos[col] != null && columnInfos[col].maxRepLevel() > 0) {
                        eagerCol[col] = true;
                    }
                }
            } else {
                newExprs.add(entry);
            }
        }

        boolean[] deferredCastCol = new boolean[columnInfos.length];
        boolean anyDeferredCast = false;
        for (int col = 0; col < columnInfos.length; col++) {
            ColumnInfo info = columnInfos[col];
            if (isPredicateColumn[col] && info != null && eagerCol[col] == false && needsCastOrWarn(info)) {
                deferredCastCol[col] = true;
                anyDeferredCast = true;
            }
        }
        if (anyDeferredCast == false) {
            return List.of();
        }

        List<Expression> stage0Exprs = new ArrayList<>();
        List<Integer> stage0ReqCols = new ArrayList<>();
        List<ExprCols> parentNonIpCast = new ArrayList<>();
        List<ExprCols> parentIpCast = new ArrayList<>();
        for (ExprCols entry : parentExprs) {
            boolean touchesDeferredCast = false;
            boolean touchesIp = false;
            for (int col : entry.cols()) {
                if (deferredCastCol[col]) {
                    touchesDeferredCast = true;
                    if (columnInfos[col].esqlType() == DataType.IP) {
                        touchesIp = true;
                    }
                }
            }
            if (touchesDeferredCast == false) {
                stage0Exprs.add(entry.expr());
                for (int col : entry.cols()) {
                    eagerCol[col] = true;
                    stage0ReqCols.add(col);
                }
            } else if (touchesIp == false) {
                parentNonIpCast.add(entry);
            } else {
                parentIpCast.add(entry);
            }
        }

        boolean[] decoded = new boolean[columnInfos.length];
        List<Integer> eagerCols = new ArrayList<>();
        for (int col = 0; col < eagerCol.length; col++) {
            if (eagerCol[col]) {
                decoded[col] = true;
                eagerCols.add(col);
            }
        }

        List<EvalStage> stages = new ArrayList<>();
        if (stage0Exprs.isEmpty() == false) {
            stages.add(new EvalStage(List.copyOf(stage0Exprs), toSortedUniqueIntArray(eagerCols), toSortedUniqueIntArray(stage0ReqCols)));
            eagerCols.clear();
        }
        List<ExprCols> parentOrdered = new ArrayList<>(parentNonIpCast.size() + parentIpCast.size());
        parentOrdered.addAll(parentNonIpCast);
        parentOrdered.addAll(parentIpCast);
        appendCastStages(parentOrdered, decoded, eagerCols, stages);

        if (newExprs.isEmpty() == false) {
            List<ExprCols> newNoNewCast = new ArrayList<>();
            List<ExprCols> newNonIpCast = new ArrayList<>();
            List<ExprCols> newIpCast = new ArrayList<>();
            List<ExprCols> newCidrCast = new ArrayList<>();
            for (ExprCols entry : newExprs) {
                boolean introducesCast = false;
                boolean introducesIp = false;
                for (int col : entry.cols()) {
                    if (deferredCastCol[col] && decoded[col] == false) {
                        introducesCast = true;
                        if (columnInfos[col].esqlType() == DataType.IP) {
                            introducesIp = true;
                        }
                    }
                }
                if (introducesCast == false) {
                    newNoNewCast.add(entry);
                } else if (introducesIp == false) {
                    newNonIpCast.add(entry);
                } else if (ParquetFilterPushdownSupport.isRootCidrStructure(entry.expr())) {
                    newCidrCast.add(entry);
                } else {
                    newIpCast.add(entry);
                }
            }
            List<ExprCols> newOrdered = new ArrayList<>(newExprs.size());
            newOrdered.addAll(newNoNewCast);
            newOrdered.addAll(newNonIpCast);
            newOrdered.addAll(newIpCast);
            newOrdered.addAll(newCidrCast);
            appendCastStages(newOrdered, decoded, eagerCols, stages);
        }
        return stages;
    }

    private static void appendCastStages(List<ExprCols> orderedCast, boolean[] decoded, List<Integer> eagerCols, List<EvalStage> stages) {
        boolean[] assigned = new boolean[orderedCast.size()];
        for (int i = 0; i < orderedCast.size(); i++) {
            if (assigned[i]) {
                continue;
            }
            assigned[i] = true;
            ExprCols entry = orderedCast.get(i);
            List<Expression> stageExprs = new ArrayList<>();
            stageExprs.add(entry.expr());
            List<Integer> newCols = new ArrayList<>(eagerCols);
            eagerCols.clear();
            List<Integer> reqCols = new ArrayList<>();
            for (int col : entry.cols()) {
                reqCols.add(col);
                if (decoded[col] == false) {
                    decoded[col] = true;
                    newCols.add(col);
                }
            }
            for (int j = i + 1; j < orderedCast.size(); j++) {
                if (assigned[j] == false && allColsDecoded(orderedCast.get(j).cols(), decoded)) {
                    assigned[j] = true;
                    stageExprs.add(orderedCast.get(j).expr());
                    for (int col : orderedCast.get(j).cols()) {
                        reqCols.add(col);
                    }
                }
            }
            stages.add(new EvalStage(List.copyOf(stageExprs), toSortedUniqueIntArray(newCols), toSortedUniqueIntArray(reqCols)));
        }
    }

    private static boolean allColsDecoded(int[] cols, boolean[] decoded) {
        for (int col : cols) {
            if (decoded[col] == false) {
                return false;
            }
        }
        return true;
    }

    private static int[] toSortedUniqueIntArray(List<Integer> cols) {
        if (cols.isEmpty()) {
            return EMPTY_INT_ARRAY;
        }
        int[] arr = new int[cols.size()];
        for (int i = 0; i < cols.size(); i++) {
            arr[i] = cols.get(i);
        }
        Arrays.sort(arr);
        int unique = 1;
        for (int i = 1; i < arr.length; i++) {
            if (arr[i] != arr[unique - 1]) {
                arr[unique++] = arr[i];
            }
        }
        return unique == arr.length ? arr : Arrays.copyOf(arr, unique);
    }

    private static boolean hasProjectionOnlyColumns(boolean[] isPredicateColumn, ColumnInfo[] columnInfos) {
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] != null && isPredicateColumn[i] == false) {
                return true;
            }
        }
        return false;
    }

    @Override
    public boolean hasNext() {
        throwIfFailed();
        if (closed.get() || exhausted) {
            consumeGrantedIo();
            return false;
        }
        if (budgetExhausted()) {
            endScan();
            return false;
        }
        // Serve rows already materialized for the current row group before consulting the
        // early-termination side channel. dynamicThreshold.noFurtherCandidates() is a volatile flag
        // that a concurrent TopN worker can flip at any moment (e.g. once a NULLS FIRST top-K
        // saturates with nulls). Checking it first would let a flip land between a caller's hasNext()
        // and its next() and turn an already-available batch into a NoSuchElementException — the race
        // behind the intermittent "Unexpected failure reading external source" surfaced from next().
        // Early termination still takes effect below, where it stops us from advancing to (and
        // prefetching) any further row groups; the only extra work is draining the already-decoded,
        // in-memory current group, which the TopN simply discards.
        if (hasBufferedRows()) {
            return true;
        }
        if (dynamicThreshold != null && dynamicThreshold.noFurtherCandidates()) {
            endScan();
            return false;
        }
        try {
            while (true) {
                awaitReady();
                throwIfFailed();
                consumeGrantedIo();
                if (closed.get() || exhausted) {
                    return false;
                }
                if (hasBufferedRows()) {
                    return true;
                }
                if (advanceRowGroup()) {
                    return true;
                }
                if (exhausted || closed.get()) {
                    return false;
                }
                int needed = neededRowGroupOrdinal();
                if (pendingTicket != null
                    || grantedIo != null
                    || currentPrefetchInFlight(needed)
                    || queuedPrefetchFor(needed)
                    || phase2Pending != null) {
                    continue;
                }
                return false;
            }
        } catch (IOException | IllegalArgumentException e) {
            throw ParquetReadFailures.wrap(
                e,
                "Failed to read Parquet row group [" + (rowGroupOrdinal + 1) + "] in file [" + fileLocation + "]"
            );
        }
    }

    /**
     * Whether the current row group already has an emit-ready batch. Drains leading fully-filtered
     * two-phase batches and zeros {@link #rowsRemainingInGroup} when no batches remain, so a leftover
     * source-row count (LIMIT-truncated two-phase) cannot look like data. Mutates the two-phase
     * cursor. Must not read {@link DynamicThreshold#noFurtherCandidates()}: that volatile flag can
     * flip between a caller's {@link #hasNext()} and {@link #next()}, and buffered rows must still
     * be served. A row that is being expanded counts until its last element is emitted.
     */
    private boolean hasBufferedRows() {
        if (exhausted) {
            return false;
        }
        if (twoPhase != null) {
            drainEmptyTwoPhaseBatches();
            if (twoPhase != null && twoPhase.hasMoreBatches() == false) {
                rowsRemainingInGroup = 0;
            }
        }
        return rowsRemainingInGroup > 0 || groupRows.owesRows();
    }

    /**
     * Skips past any leading fully-filtered batches in the current two-phase row group, advancing
     * the projection {@link PageColumnReader}s by the same number of source rows so subsequent
     * survivor-bearing batches stay aligned with their internal row cursor.
     */
    private void drainEmptyTwoPhaseBatches() {
        TwoPhaseRowGroup state = twoPhase;
        while (state.hasMoreBatches() && state.currentSurvivorCount() == 0) {
            int skippedSource = state.currentSourceRows();
            advanceProjectionReadersBy(skippedSource);
            Block[] empty = state.takeCurrentPredicateBlocks();
            Releasables.closeExpectNoException(empty);
            pageBatchIndexInRowGroup++;
            rowsRemainingInGroup -= skippedSource;
        }
    }

    /**
     * Returns the per-row-group dictionary bitmap memo for the current {@link #rowGroupOrdinal},
     * resetting it on a row-group transition. The memo is owned by the iterator and shared
     * with {@link ParquetPushedExpressions#evaluateFilter}; the caller writes new bitmaps to
     * it as predicates are evaluated and reads them on subsequent batches within the same
     * row group. Returns {@code null} when late materialization is off.
     */
    private IntegerDictionaryIds.RowGroupMemo dictionaryBitmapsForCurrentRowGroup() {
        if (dictionaryBitmaps == null) {
            return null;
        }
        if (dictionaryBitmapsRowGroup != rowGroupOrdinal) {
            dictionaryBitmaps.clear();
            dictionaryBitmapsRowGroup = rowGroupOrdinal;
        }
        return dictionaryBitmaps;
    }

    /**
     * Advances to the next surviving row group: applies the row-group statistics filter to skip
     * dropped row groups, then builds a {@link PrefetchedPageReadStore} from the prefetched
     * or breaker-accounted sync-fetched bytes for the surviving row group. Triggers prefetch for
     * the row group after that.
     */
    private boolean advanceRowGroup() throws IOException {
        consumeGrantedIo();
        closeTwoPhaseState();
        if (rowGroup != null) {
            rowsBeforeCurrentGroup += currentGroupRowsForBudget;
            currentGroupRowsForBudget = 0;
            // Before the pages it reads from, as the next row group may not be ready for a while.
            closeGroupRows();
            rowGroup.close();
            rowGroup = null;
        }

        // Loop is for the two-phase "all rows filtered out" case, where the current row group
        // contributes zero rows and we must immediately attempt the next surviving ordinal.
        // Single-phase always returns within the first iteration via the standard return below.
        // No cache wipe needed here: dictionaryBitmapsForCurrentRowGroup() self-invalidates on
        // a row-group ordinal mismatch, so any retry through this loop with a different
        // rowGroupOrdinal will see a fresh map at the next evaluateFilter call.
        while (true) {
            if (phase2Pending != null) {
                if (pendingTicket != null || grantedIo != null || phase2Future == null || phase2Future.isDone() == false) {
                    return false;
                }
                if (completePhase2() == false) {
                    if (phase2Pending != null) {
                        return false;
                    }
                    triggerNextRowGroupPrefetch();
                    continue;
                }
                triggerNextRowGroupPrefetch();
                return true;
            }
            int nextOrdinal = neededRowGroupOrdinal();
            if (nextOrdinal >= reader.getRowGroups().size()) {
                exhausted = true;
                setPhase(ReadinessPhase.DONE);
                releaseHeldIo();
                logIteratorDiagnostics();
                return false;
            }
            if (rowGroupOrdinal != nextOrdinal) {
                groupPrefetchRetried = false;
                phase2Retried = false;
            }
            rowGroupOrdinal = nextOrdinal;
            pageBatchIndexInRowGroup = 0;
            if (currentPrefetchInFlight(rowGroupOrdinal)) {
                // Look-ahead I/O started as optional; this group is now the required head.
                setPhase(ReadinessPhase.GROUP_IO_PENDING);
                return false;
            }
            if (pendingTicket != null || grantedIo != null) {
                return false;
            }

            BlockMetaData block = reader.getRowGroups().get(rowGroupOrdinal);
            if (rowGroupDominatedByThreshold(block)) {
                continue;
            }
            // Per-row-group trivially-passes check: when stats prove every row matches the
            // filter, the late-materialization machinery (decode predicate columns → evaluate
            // filter → compact survivors) is pure overhead. Switching to the standard path
            // eliminates filter evaluation. Note: when the trivially-passes case applies we
            // also force the single-phase code path even if useTwoPhase is enabled, since
            // there are no survivors-only pages to skip in Phase 2.
            currentRowGroupTriviallyPasses = triviallyPasses(rowGroupOrdinal);
            if (currentRowGroupTriviallyPasses) {
                rowGroupsWithTrivialFilter++;
            }
            try (PendingPrefetchSelection prefetch = takePendingPrefetch(rowGroupOrdinal)) {
                NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> chunks = prefetch.chunks();
                boolean syncFallback = chunks == null;
                if (syncFallback == false) {
                    // The expected result is usable, so skipped entries no longer need to be
                    // held for a possible fallback barrier.
                    prefetch.close();
                } else if (useTwoPhase) {
                    switch (retryOrFailRequiredGroupMiss(prefetch)) {
                        case WORK -> {
                            return false;
                        }
                        case SKIP -> {
                            continue;
                        }
                        case FAIL -> {
                            // Sync fallback below.
                        }
                    }
                    // Local / non-async storage still uses breaker-accounted sync I/O.
                    prefetch.drainForFallback(detachPendingPrefetches(), rowGroupOrdinal);
                    Set<String> syncColumns = currentRowGroupTriviallyPasses ? projectedColumnPaths : predicateColumnPaths;
                    Set<ColumnPath> syncExactColumns = exactPathsFor(syncColumns);
                    long syncBytes = ColumnChunkPrefetcher.computePrefetchBytesForPaths(block, syncExactColumns);
                    RequiredSyncAdmit syncAdmit = admitRequiredSync(block, syncColumns, null, syncBytes);
                    if (syncAdmit.park()) {
                        return false;
                    }
                    RowGroupIo lease = leaseFor(rowGroupOrdinal);
                    ColumnChunkPrefetcher.PrefetchedChunks fetched;
                    boolean keepDecode = false;
                    try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, false)) {
                        fetched = ColumnChunkPrefetcher.fetchSyncForPaths(
                            storageObjectForFallback(),
                            block,
                            syncExactColumns,
                            breaker,
                            formatReader.ioWatermark(),
                            formatReader.footerBytes(),
                            syncAdmit.gate(),
                            syncAdmit.hold()
                        );
                        keepDecode = true;
                    } finally {
                        settleSyncAdmit(syncAdmit, block, syncColumns, keepDecode);
                    }
                    currentChunksReleasable = fetched.release();
                    heldLease = lease;
                    chunks = fetched.chunks();
                }
                if (useTwoPhase) {
                    if (currentRowGroupTriviallyPasses && prefetch.fullProjection() == false && syncFallback == false) {
                        // Queue-time and consume-time ask the same triviallyPasses helper, so
                        // this path should be unreachable. Keep P1+P2 forced growth if the assert
                        // is wrong so the scan does not hang.
                        trivialFallbackForced++;
                        logger.debug("trivially-passes fallback forced P1+P2 in [{}]", fileLocation);
                        assert false : "trivially-passes fallback is unreachable";
                        if (prepareTwoPhaseTriviallyPassesRowGroup(block, chunks) == false) {
                            return false;
                        }
                        triggerNextRowGroupPrefetch();
                        setPhase(ReadinessPhase.DECODING);
                        return rowsRemainingInGroup > 0;
                    }
                    if (currentRowGroupTriviallyPasses) {
                        // Full-projection ticket already holds P1+P2 until rollover, or the
                        // two-phase sync fallback already fetched projected columns. Clear
                        // syncFallback so we do not fetchSync again and orphan the first
                        // releasable. Decode through the standard path.
                        syncFallback = false;
                    } else {
                        // Two-phase decode: pre-decode predicate columns from chunks, accumulate the
                        // global survivor mask, fetch projection columns for surviving pages only, and
                        // emit per-batch results in nextTwoPhaseBatch. When all rows are filtered out
                        // we drop the row group entirely and continue with the next survivor.
                        Boolean prepared = prepareTwoPhaseRowGroup(block, chunks);
                        if (prepared == null) {
                            return false;
                        }
                        if (prepared == false) {
                            // All rows filtered out; loop and try the next surviving row group.
                            triggerNextRowGroupPrefetch();
                            continue;
                        }
                        triggerNextRowGroupPrefetch();
                        setPhase(ReadinessPhase.DECODING);
                        return rowsRemainingInGroup > 0;
                    }
                }

                RowRanges currentRowRanges = resolveCurrentRowRanges(block);
                if (currentRowRanges != null && currentRowRanges.isEmpty()) {
                    // Close before refilling: try-with-resources would otherwise keep skipped
                    // reservations live while triggerNextRowGroupPrefetch allocates replacements.
                    prefetch.close();
                    releaseHeldGroup();
                    triggerNextRowGroupPrefetch();
                    continue;
                }
                // When late materialization is active, skip ColumnIndex page filtering — late-mat
                // handles row-level filtering itself via the survivor mask. Applying both
                // ColumnIndex RowRanges AND late-mat evaluation causes double-filtering that
                // drops rows incorrectly. The trivially-passes case is handled the same way:
                // we already know all rows match, so leaving page filtering off is consistent and
                // safe (RowRanges would be all() anyway).
                RowRanges buildRowRanges = lateMaterialization || expandsWholeRowGroups() ? null : currentRowRanges;
                if (buildRowRanges != null && canSynchronizeListRows(rowGroupOrdinal) == false) {
                    buildRowRanges = null;
                }
                if (syncFallback) {
                    switch (retryOrFailRequiredGroupMiss(prefetch)) {
                        case WORK -> {
                            return false;
                        }
                        case SKIP -> {
                            continue;
                        }
                        case FAIL -> {
                            // Sync fallback below.
                        }
                    }
                    // Delay the barrier until after the empty-range branch above. An empty
                    // row group needs no fallback and later queued prefetches remain useful.
                    prefetch.drainForFallback(detachPendingPrefetches(), rowGroupOrdinal);
                    long syncBytes = buildRowRanges != null
                        ? ColumnChunkPrefetcher.computePrefetchBytes(
                            ColumnChunkPrefetcher.computeFilteredPageRangesForPaths(
                                block,
                                buildRowRanges,
                                preloadedMetadata,
                                rowGroupOrdinal,
                                projectedColumnIndexPaths,
                                block.getRowCount()
                            )
                        )
                        : ColumnChunkPrefetcher.computePrefetchBytesForPaths(block, projectedColumnIndexPaths);
                    RequiredSyncAdmit syncAdmit = admitRequiredSync(block, projectedColumnPaths, buildRowRanges, syncBytes);
                    if (syncAdmit.park()) {
                        return false;
                    }
                    RowGroupIo lease = leaseFor(rowGroupOrdinal);
                    ColumnChunkPrefetcher.PrefetchedChunks fetched;
                    boolean keepDecode = false;
                    try (StorageIoAffinity.Scope ignored = StorageIoAffinity.open(lease, false)) {
                        fetched = ColumnChunkPrefetcher.fetchSyncForPaths(
                            storageObjectForFallback(),
                            block,
                            projectedColumnIndexPaths,
                            buildRowRanges,
                            preloadedMetadata,
                            rowGroupOrdinal,
                            block.getRowCount(),
                            breaker,
                            formatReader.ioWatermark(),
                            formatReader.footerBytes(),
                            syncAdmit.gate(),
                            syncAdmit.hold()
                        );
                        keepDecode = true;
                    } finally {
                        settleSyncAdmit(syncAdmit, block, projectedColumnPaths, keepDecode);
                    }
                    currentChunksReleasable = fetched.release();
                    heldLease = lease;
                    chunks = fetched.chunks();
                }
                rowGroup = PrefetchedRowGroupBuilder.buildForPaths(
                    block,
                    rowGroupOrdinal,
                    projectedSchema,
                    projectedColumnIndexPaths,
                    buildRowRanges,
                    preloadedMetadata,
                    chunks,
                    codecFactory,
                    breaker,
                    decodeBudgetOrNoop()
                );
                rowsRemainingInGroup = buildRowRanges != null ? buildRowRanges.selectedRowCount() : rowGroup.getRowCount();
                currentGroupRowsForBudget = rowsRemainingInGroup;
                triggerNextRowGroupPrefetch();
                initColumnReaders(buildRowRanges);
                if (rowsRemainingInGroup == 0 && validateListExhaustion) {
                    validateListColumnsExhausted();
                }
                setPhase(ReadinessPhase.DECODING);
                return rowsRemainingInGroup > 0;
            } catch (Throwable e) {
                closePhase2Pending();
                dropGrantedIo();
                releaseHeldGroup();
                throw e;
            }
        }
    }

    /** Projection columns whose two-phase batches took the bulk decode. */
    int bulkDecodedColumns() {
        return bulkDecodedColumns;
    }

    /** Row groups rejected completely by two-phase Phase 1 (all rows filtered). */
    long twoPhaseRowGroupsAllFiltered() {
        return twoPhaseRowGroupsAllFiltered;
    }

    /** Row groups for which row-group statistics proved every row satisfies the pushed filter. */
    long rowGroupsWithTrivialFilter() {
        return rowGroupsWithTrivialFilter;
    }

    /** Row groups where two-phase fetched full projection chunks instead of page-filtering. */
    long twoPhaseRowGroupsFullProjectionFetch() {
        return twoPhaseRowGroupsFullProjectionFetch;
    }

    /** Row groups where two-phase enabled Phase-2 page filtering. */
    long twoPhaseRowGroupsWithPageSkipping() {
        return twoPhaseRowGroupsWithPageSkipping;
    }

    boolean usesTwoPhaseForTesting() {
        return useTwoPhase;
    }

    boolean usesStagedPredicateEvalForTesting() {
        return stagedPredicateEval;
    }

    private void logIteratorDiagnostics() {
        if (rowsEliminatedByLateMaterialization > 0) {
            logger.debug("Late materialization eliminated [{}] rows in [{}]", rowsEliminatedByLateMaterialization, fileLocation);
        }
        if (rowGroupsWithTrivialFilter > 0) {
            logger.debug(
                "Trivially-passes guard skipped late-materialization for [{}] row groups in [{}]",
                rowGroupsWithTrivialFilter,
                fileLocation
            );
        }
        if (twoPhaseRowGroupsWithPageSkipping > 0
            || twoPhaseRowGroupsFullProjectionFetch > 0
            || twoPhaseRowGroupsAllFiltered > 0
            || phase2TrimGrowths > 0
            || trivialFallbackForced > 0) {
            logger.debug(
                "Two-phase I/O for [{}]: page-skipping [{}], full-projection-fetch [{}], all-filtered [{}], "
                    + "phase-2 trim growths [{}], trivial fallback [{}]",
                fileLocation,
                twoPhaseRowGroupsWithPageSkipping,
                twoPhaseRowGroupsFullProjectionFetch,
                twoPhaseRowGroupsAllFiltered,
                phase2TrimGrowths,
                trivialFallbackForced
            );
        }
    }

    /**
     * Returns the smallest row group ordinal {@code >= from} that survives the pre-computed
     * row-group level filter. When no filter is set, {@code from} is returned unchanged.
     * O(1) thanks to the {@link #nextSurvivor} lookup built in the constructor.
     */
    private int nextSurvivingRowGroupOrdinal(int from) {
        if (nextSurvivor == null) {
            return from;
        }
        if (from >= nextSurvivor.length) {
            return nextSurvivor.length;
        }
        return nextSurvivor[from];
    }

    private static int[] buildNextSurvivorLookup(boolean[] survivingRowGroups) {
        if (survivingRowGroups == null) {
            return null;
        }
        int[] next = UninitializedArrays.newIntArray(survivingRowGroups.length);
        int last = survivingRowGroups.length;
        for (int i = survivingRowGroups.length - 1; i >= 0; i--) {
            next[i] = survivingRowGroups[i] ? i : last;
            if (survivingRowGroups[i]) {
                last = i;
            }
        }
        return next;
    }

    /**
     * Locates the index of the synthetic {@link ColumnExtractor#ROW_POSITION_COLUMN} slot in the
     * column-info array, or returns {@code -1} when the projection does not include it. Identity
     * comparison against {@link ColumnInfo#rowPosition()} is what makes this unambiguous: a real
     * user column also typed {@code LONG} would have its own descriptor-bound {@link ColumnInfo},
     * never the shared sentinel.
     */
    private static int findRowPositionSlot(ColumnInfo[] columnInfos) {
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] != null && columnInfos[i].isRowPosition()) {
                return i;
            }
        }
        return -1;
    }

    /**
     * Builds a per-row-group prefix sum of {@link BlockMetaData#getRowCount()} entries in footer
     * iteration order. Index {@code i} holds the file-global row index of the first row in row
     * group {@code i}; index {@code length} holds the total file row count. This is the address
     * space the deferred extraction path uses to look rows up later — building it once at
     * iterator construction guarantees all emit paths share the same view of file-global
     * row identities, regardless of which row groups are skipped at scan time.
     */
    private static long[] buildRowGroupFirstRowGlobal(List<BlockMetaData> rowGroups) {
        long[] offsets = new long[rowGroups.size() + 1];
        long sum = 0L;
        for (int i = 0; i < rowGroups.size(); i++) {
            offsets[i] = sum;
            sum += rowGroups.get(i).getRowCount();
        }
        offsets[rowGroups.size()] = sum;
        return offsets;
    }

    /**
     * Returns the pre-computed {@link RowRanges} for the current row group. {@code rowGroupOrdinal}
     * is the physical block index in the file (we walk row groups ourselves now), so it directly
     * indexes {@code allRowRanges}. Slots for row groups dropped by the row-group level filter are
     * left {@code null} on purpose by {@code ParquetFormatReader} - those ordinals are skipped via
     * {@link #nextSurvivingRowGroupOrdinal} so this method never sees them, but we guard against a
     * stray {@code null} just in case.
     */
    private RowRanges resolveCurrentRowRanges(BlockMetaData block) {
        RowRanges ranges = null;
        if (allRowRanges != null && rowGroupOrdinal < allRowRanges.length) {
            ranges = allRowRanges[rowGroupOrdinal];
        }
        RowRanges thresholdRanges = thresholdRowRanges(rowGroupOrdinal, block);
        if (thresholdRanges != null) {
            ranges = ranges == null ? thresholdRanges : ranges.intersect(thresholdRanges);
        }
        RowRanges limitRanges = limitPrefixRowRanges(rowGroupOrdinal, block, rowBudget);
        if (limitRanges != null) {
            ranges = ranges == null ? limitRanges : ranges.intersect(limitRanges);
        }
        if (ranges == null) {
            return null;
        }
        assert ranges.totalRows() == block.getRowCount()
            : "RowRanges total rows ["
                + ranges.totalRows()
                + "] != row group row count ["
                + block.getRowCount()
                + "] at ordinal ["
                + rowGroupOrdinal
                + "]";
        return ranges;
    }

    /**
     * Phase 1 of the two-phase decode pipeline: decodes predicate columns, accumulates a
     * row-group-wide survivor mask, then issues a synchronous Phase-2 prefetch for the
     * projection columns and stitches the decoded predicate blocks together with projection
     * {@link PageColumnReader}s ready to emit per-batch.
     *
     * @param block metadata for the row group being prepared
     * @param phase1Chunks Phase-1 prefetched chunks (predicate columns only)
     * @return {@code true} if the row group has at least one surviving row and is ready to emit;
     *         {@code false} when every row was filtered out and the iterator should advance to
     *         the next surviving row group ordinal; {@code null} when Phase 2 I/O was started
     *         and {@link #waitForReady()} should park
     */
    @Nullable
    private Boolean prepareTwoPhaseRowGroup(BlockMetaData block, NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> phase1Chunks) {
        long rowGroupRowCount = block.getRowCount();
        if (rowGroupRowCount > Integer.MAX_VALUE) {
            throw new IllegalStateException(
                "Two-phase decode does not support row groups with more than Integer.MAX_VALUE rows; row group ["
                    + rowGroupOrdinal
                    + "] in ["
                    + fileLocation
                    + "] has ["
                    + rowGroupRowCount
                    + "] rows"
            );
        }
        // Build predicate-only PageReadStore. We pass predicateColumnPaths so PrefetchedRowGroupBuilder
        // skips projection columns entirely; phase1Chunks were fetched for the same subset.
        PrefetchedPageReadStore predicateStore = PrefetchedRowGroupBuilder.buildForPaths(
            block,
            rowGroupOrdinal,
            projectedSchema,
            predicateColumnIndexPaths,
            null,
            preloadedMetadata,
            phase1Chunks,
            codecFactory,
            breaker,
            decodeBudgetOrNoop()
        );
        rowGroup = predicateStore;
        initPredicateColumnReaders();

        // Pre-decode all predicate batches for this row group, accumulating the global survivor
        // mask. Predicate compacted blocks stay live in TwoPhaseRowGroup; we re-emit them
        // alongside fresh projection blocks during nextWithTwoPhase.
        WordMask globalSurvivors = new WordMask();
        globalSurvivors.reset((int) rowGroupRowCount);
        List<Block[]> predicateBatches = new ArrayList<>();
        List<int[]> survivorPositionsPerBatch = new ArrayList<>();
        List<Integer> sourceRowsPerBatch = new ArrayList<>();
        List<Integer> survivorCountsPerBatch = new ArrayList<>();
        long totalSurvivors = 0;
        long rowsConsumed = 0;
        try {
            while (rowsConsumed < rowGroupRowCount) {
                if (rowBudget != FormatReader.NO_LIMIT && totalSurvivors >= rowBudget) {
                    // LIMIT can stop Phase-1 without decoding the tail. sourceRowsPerBatch then
                    // sums to less than rowGroupRowCount; rowsRemainingInGroup is still set to the
                    // full group below so per-batch bookkeeping stays in source-row units.
                    // hasBufferedRows() zeroes it when hasMoreBatches() is false after the last emitted batch.
                    break;
                }
                int rowsToRead = (int) Math.min(batchSize, rowGroupRowCount - rowsConsumed);
                BatchPredicateResult batch = decodePredicateBatch(rowsToRead, (int) rowsConsumed, globalSurvivors);
                predicateBatches.add(batch.compactedPredicateBlocks);
                survivorPositionsPerBatch.add(batch.survivorPositions);
                survivorCountsPerBatch.add(batch.survivorCount);
                sourceRowsPerBatch.add(rowsToRead);
                totalSurvivors += batch.survivorCount;
                rowsConsumed += rowsToRead;
                if (rowDropHelper != null) {
                    // The two-phase emit path never reaches emitReadyPage's accounting, so each phase-1 batch is
                    // charged here, once. A budget failure propagates to the catch below, which owns the batches.
                    listCorruptionHandler.completeBatch(rowsToRead, rowDropHelper.failedCount());
                }
            }
            // Predicate readers are exhausted; their per-column dictionary caches are still useful
            // only if we kept reading predicates, which we don't. Releasing them now frees the
            // cached dict-vector refs before we hand the projection store to the same field.
            closePageColumnReaders();
            dropCurrentDecodeBudget();
            PrefetchedPageReadStore predicateRowGroup = rowGroup;
            rowGroup = null;
            predicateRowGroup.close();
        } catch (Exception | Error e) {
            // Mirror the success path's cleanup so a partially-decoded row group doesn't leak the
            // predicate PageReadStore / PageColumnReaders even if the caller forgets to close()
            // the iterator. close() itself is still defensive against this state, so doing the
            // teardown here just narrows the leak window to "exception propagated and iterator
            // immediately discarded".
            for (Block[] arr : predicateBatches) {
                ParquetReadFailures.closePreservingCause(e, arr);
            }
            if (pageColumnReaders != null) {
                PageColumnReader[] readers = pageColumnReaders;
                pageColumnReaders = null;
                clearDictionaryIds();
                ParquetReadFailures.closePreservingCause(e, readers);
            }
            if (rowGroup != null) {
                try {
                    rowGroup.close();
                } catch (Exception | Error closeEx) {
                    if (closeEx != e) {
                        e.addSuppressed(closeEx);
                    }
                }
                rowGroup = null;
            }
            throw e;
        }

        if (totalSurvivors == 0) {
            twoPhaseRowGroupsAllFiltered++;
            rowsEliminatedByLateMaterialization += rowGroupRowCount;
            for (Block[] arr : predicateBatches) {
                Releasables.closeExpectNoException(arr);
            }
            releaseHeldGroup();
            return false;
        }
        try {
            // Phase 1 chunks are no longer referenced by any reader. Retarget to the phase-2
            // footer bound before releasing those buffers: growth is ≤ the bytes released next
            // because P2 ≤ R (#161464 folded decode into both phase inputs).
            retargetGroupHold(phaseAdmitBytes(block, projectionOnlyColumnPaths));
            releaseCurrentReservation();
            rowsEliminatedByLateMaterialization += (rowsConsumed - totalSurvivors);

            RowRanges survivorRanges = WordMaskRowRangesConverter.fromWordMask(globalSurvivors, rowGroupRowCount);
            // Clip excess survivor bits from the final Phase-1 batch before building Phase-2 ranges
            // so payload pages covered only by post-LIMIT survivors are not fetched. Skip clipping
            // when no projection page would be excluded or when coalesced reads/admission would not
            // decrease, preserving full-chunk bulk decode if dense.
            if (rowBudget != FormatReader.NO_LIMIT && totalSurvivors > rowBudget) {
                int lastIdx = survivorCountsPerBatch.size() - 1;
                int lastSourceRows = sourceRowsPerBatch.get(lastIdx);
                int lastSurvivorCount = survivorCountsPerBatch.get(lastIdx);
                int[] lastPositions = survivorPositionsPerBatch.get(lastIdx);
                int lastBatchStart = (int) (rowsConsumed - lastSourceRows);
                int keep = (int) (lastSurvivorCount - (totalSurvivors - rowBudget));
                assert keep >= 1 && keep < lastSurvivorCount
                    : "expected 1 <= keep < lastSurvivorCount, got keep=" + keep + ", lastSurvivorCount=" + lastSurvivorCount;
                int cut = lastBatchStart + (lastPositions == null ? keep : lastPositions[keep - 1] + 1);
                if (canClipExcludeAnyProjectionPage(globalSurvivors, cut, (int) rowsConsumed, rowGroupRowCount)) {
                    for (int pos = cut; pos < (int) rowsConsumed; pos++) {
                        globalSurvivors.clear(pos);
                    }
                    RowRanges clippedRanges = WordMaskRowRangesConverter.fromWordMask(globalSurvivors, rowGroupRowCount);
                    if (clipReducesActualProjectionReads(block, survivorRanges, clippedRanges, rowGroupRowCount)) {
                        survivorRanges = clippedRanges;
                    }
                }
            }

            // Phase-2 fetch path:
            // - If projection-only columns is empty (shouldn't happen because the gate excludes that
            // case, but defend against it): no fetch needed, projection store is empty.
            // - If survivorRanges.shouldDiscard(): the survivors are too dense or fragmented to
            // benefit from page skipping; fetch full projection chunks instead.
            // - Otherwise: fetch only pages that overlap survivor ranges.
            boolean usePageFiltering = survivorRanges.shouldDiscard() == false;
            phase2Pending = new Phase2Pending(
                block,
                predicateBatches,
                survivorPositionsPerBatch,
                toIntArray(survivorCountsPerBatch),
                toIntArray(sourceRowsPerBatch),
                totalSurvivors,
                survivorRanges,
                usePageFiltering,
                rowGroupRowCount,
                false
            );
        } catch (Exception | Error e) {
            for (Block[] arr : predicateBatches) {
                ParquetReadFailures.closePreservingCause(e, arr);
            }
            throw e;
        }
        if (startPhase2Fetch(block, phase2Pending.usePageFiltering ? phase2Pending.survivorRanges : null) == false) {
            if (completePhase2()) {
                return true;
            }
            return phase2Pending == null ? false : null;
        }
        return null;
    }

    private boolean canClipExcludeAnyProjectionPage(WordMask globalSurvivors, int cut, int rowsConsumed, long rowGroupRowCount) {
        if (preloadedMetadata == null || projectionOnlyColumnIndexPaths.isEmpty()) {
            return false;
        }
        boolean excludesAny = false;
        for (ColumnPath path : projectionOnlyColumnIndexPaths) {
            OffsetIndex oi = preloadedMetadata.getOffsetIndex(rowGroupOrdinal, path);
            if (oi == null) {
                continue;
            }
            if (isValidOffsetIndex(oi, rowGroupRowCount) == false) {
                return false;
            }
            int pageCount = oi.getPageCount();
            if (pageCount <= 1 || excludesAny) {
                continue;
            }
            for (int p = 0; p < pageCount; p++) {
                long pageStart = oi.getFirstRowIndex(p);
                if (pageStart >= rowsConsumed) {
                    break;
                }
                long pageEnd = (p + 1 < pageCount) ? oi.getFirstRowIndex(p + 1) : rowGroupRowCount;
                if (pageEnd <= cut) {
                    continue;
                }
                if (globalSurvivors.hasAnySetBit((int) pageStart, (int) Math.min(pageEnd, cut)) == false
                    && globalSurvivors.hasAnySetBit((int) Math.max(pageStart, cut), (int) Math.min(pageEnd, rowsConsumed))) {
                    excludesAny = true;
                    break;
                }
            }
        }
        return excludesAny;
    }

    static boolean isValidOffsetIndex(OffsetIndex oi, long rowGroupRowCount) {
        int pageCount = oi.getPageCount();
        if (pageCount <= 0 || rowGroupRowCount <= 0 || oi.getFirstRowIndex(0) != 0) {
            return false;
        }
        long prevStart = 0L;
        for (int p = 1; p < pageCount; p++) {
            long pageStart = oi.getFirstRowIndex(p);
            if (pageStart <= prevStart || pageStart >= rowGroupRowCount) {
                return false;
            }
            prevStart = pageStart;
        }
        return true;
    }

    private boolean clipReducesActualProjectionReads(BlockMetaData block, RowRanges unclipped, RowRanges clipped, long rowGroupRowCount) {
        if (clipped.shouldDiscard()) {
            return false;
        }
        List<CoalescedRangeReader.ByteRange> clippedPageRanges = ColumnChunkPrefetcher.computeFilteredPageRangesForPaths(
            block,
            clipped,
            preloadedMetadata,
            rowGroupOrdinal,
            projectionOnlyColumnIndexPaths,
            rowGroupRowCount
        );
        long decodeBytes = 0L;
        if (currentGroupHold != null) {
            decodeBytes = ParquetDecodeWorkingSet.estimateBytesForPaths(block, projectionOnlyColumnIndexPaths);
            long clippedPrefetchBytes = ColumnChunkPrefetcher.computePrefetchBytes(clippedPageRanges);
            long clippedAdmitBytes = ParquetDecodeWorkingSet.admitTotal(clippedPrefetchBytes, decodeBytes);
            if (phase2FetchRanges(clipped, clippedAdmitBytes, currentGroupHold.remaining()) == null) {
                return false;
            }
        }
        List<CoalescedRangeReader.ByteRange> baselineRanges;
        if (unclipped.shouldDiscard()) {
            baselineRanges = ColumnChunkPrefetcher.computeColumnChunkRangesForPaths(block, projectionOnlyColumnIndexPaths);
        } else {
            baselineRanges = ColumnChunkPrefetcher.computeFilteredPageRangesForPaths(
                block,
                unclipped,
                preloadedMetadata,
                rowGroupOrdinal,
                projectionOnlyColumnIndexPaths,
                rowGroupRowCount
            );
            if (currentGroupHold != null) {
                long unclippedPrefetchBytes = ColumnChunkPrefetcher.computePrefetchBytes(baselineRanges);
                long unclippedAdmitBytes = ParquetDecodeWorkingSet.admitTotal(unclippedPrefetchBytes, decodeBytes);
                if (phase2FetchRanges(unclipped, unclippedAdmitBytes, currentGroupHold.remaining()) == null) {
                    return false;
                }
            }
        }
        return ColumnChunkPrefetcher.computeMergedRangeBytes(clippedPageRanges) < ColumnChunkPrefetcher.computeMergedRangeBytes(
            baselineRanges
        );
    }

    /**
     * Decodes one batch of predicate columns and updates {@code globalSurvivors} for the rows
     * that survived. Returns the compacted predicate {@link Block}s for the batch alongside the
     * per-batch survivor positions used to align projection column decoding.
     *
     * <p>The per-batch survivor mask is materialized inside {@code pushedExpressions.evaluateFilter}
     * which reuses {@link #survivorMask}; we then OR-set the corresponding bits into
     * {@code globalSurvivors} at offset {@code rowsConsumedSoFar}.
     */
    private BatchPredicateResult decodePredicateBatch(int rowsToRead, int rowsConsumedSoFar, WordMask globalSurvivors) {
        Block[] predicateBlocks = new Block[attributes.size()];
        if (rowDropHelper != null) {
            rowDropHelper.beginBatch(rowsToRead);
        }
        try {
            if (stagedPredicateEval) {
                StagedPredicateResult result = evaluateStagedPredicates(predicateBlocks, rowsToRead, dictionaryBitmapsForCurrentRowGroup());
                int survivorCount = result.finalCount();
                int[] positions = result.finalPositions();
                if (survivorCount == rowsToRead) {
                    globalSurvivors.setRange(rowsConsumedSoFar, rowsConsumedSoFar + rowsToRead);
                } else if (survivorCount > 0) {
                    for (int j = 0; j < survivorCount; j++) {
                        globalSurvivors.set(rowsConsumedSoFar + positions[j]);
                    }
                }
                return new BatchPredicateResult(predicateBlocks, positions, survivorCount);
            }
            Map<String, Block> predicateBlockMap = new HashMap<>();
            for (int col = 0; col < columnInfos.length; col++) {
                if (isPredicateColumn[col] == false) {
                    continue;
                }
                ColumnInfo info = columnInfos[col];
                if (info == null) {
                    predicateBlocks[col] = blockFactory.newConstantNullBlock(rowsToRead);
                } else {
                    predicateBlocks[col] = readColumnBlockNoCleanup(col, info, rowsToRead);
                }
                predicateBlockMap.put(attributes.get(col).name(), predicateBlocks[col]);
            }
            WordMask mask = excludeFailedRows(
                pushedExpressions.evaluateFilter(
                    predicateBlockMap,
                    rowsToRead,
                    survivorMask,
                    dictionaryBitmapsForCurrentRowGroup(),
                    pushedPredicateWarningSink
                ),
                rowsToRead
            );
            int survivorCount;
            int[] positions;
            if (mask == null) {
                // All rows survive in this batch.
                survivorCount = rowsToRead;
                positions = null;
                // Mark all rowsToRead bits in the global mask.
                globalSurvivors.setRange(rowsConsumedSoFar, rowsConsumedSoFar + rowsToRead);
            } else {
                survivorCount = mask.popCount();
                positions = survivorCount == 0 || survivorCount == rowsToRead ? null : mask.survivingPositions();
                if (survivorCount == rowsToRead) {
                    globalSurvivors.setRange(rowsConsumedSoFar, rowsConsumedSoFar + rowsToRead);
                } else if (survivorCount > 0) {
                    int[] toMark = positions != null ? positions : mask.survivingPositions();
                    for (int p : toMark) {
                        globalSurvivors.set(rowsConsumedSoFar + p);
                    }
                }
            }
            // Compact predicate blocks to surviving rows. When all rows survive (positions==null
            // and survivorCount==rowsToRead) we keep the full-size blocks as-is.
            if (positions != null) {
                for (int col = 0; col < columnInfos.length; col++) {
                    Block source = predicateBlocks[col];
                    if (isPredicateColumn[col] && source != null) {
                        Block filtered = PageColumnReader.filterBlockKeepSource(source, positions, survivorCount, blockFactory);
                        if (filtered != source) {
                            predicateBlocks[col] = filtered;
                            source.close();
                        }
                    }
                }
            } else if (survivorCount == 0) {
                // Nothing survives: drop the predicate blocks; the batch contributes 0 rows.
                for (int col = 0; col < columnInfos.length; col++) {
                    Block block = predicateBlocks[col];
                    if (block != null) {
                        predicateBlocks[col] = null;
                        block.close();
                    }
                }
            }
            return new BatchPredicateResult(predicateBlocks, positions, survivorCount);
        } catch (RuntimeException | Error e) {
            ParquetReadFailures.closePreservingCause(e, predicateBlocks);
            throw e;
        }
    }

    /**
     * Evaluates {@link #evalStages} in order so non-cast predicates (and eager LIST columns) run
     * before deferred scalar cast predicate columns and each cast stage narrows survivors before
     * the next cast column is decoded. Compacts previously decoded blocks lazily when a later
     * stage reads them or once after the final stage, keeping block copies linear across
     * independent stages. Shared by both single-phase ({@link #nextWithLateMaterialization}) and
     * two-phase ({@link #decodePredicateBatch}) paths.
     */
    private StagedPredicateResult evaluateStagedPredicates(Block[] blocks, int rowsToRead, Map<Expression, boolean[]> dictCache) {
        int survivorCount = rowsToRead;
        int[] positions = null;
        int[][] blockSourcePositions = new int[blocks.length][];
        Map<String, Block> stageBlockMap = new HashMap<>();
        for (EvalStage stage : evalStages) {
            if (survivorCount == 0) {
                for (int col : stage.newColumns()) {
                    if (pageColumnReaders != null && pageColumnReaders[col] != null) {
                        pageColumnReaders[col].skipRows(rowsToRead);
                    } else if (listColumnReaders != null && listColumnReaders[col] != null) {
                        ParquetColumnDecoding.skipListValues(listColumnReaders[col], rowsToRead);
                    }
                }
                continue;
            }
            for (int col : stage.newColumns()) {
                ColumnInfo info = columnInfos[col];
                if (info == null) {
                    blocks[col] = blockFactory.newConstantNullBlock(survivorCount);
                } else if (positions == null) {
                    blocks[col] = readColumnBlockNoCleanup(col, info, rowsToRead);
                } else if (pageColumnReaders != null && pageColumnReaders[col] != null) {
                    blocks[col] = pageColumnReaders[col].readSurvivors(rowsToRead, blockFactory, positions, survivorCount);
                } else if (listColumnReaders != null && listColumnReaders[col] != null) {
                    blocks[col] = readListColumnSurvivorsNoCleanup(col, info, rowsToRead, positions, survivorCount);
                } else {
                    Block fullBlock = readColumnBlockNoCleanup(col, info, rowsToRead);
                    blocks[col] = filterBlockClosingOnFailure(fullBlock, positions, survivorCount);
                }
                blockSourcePositions[col] = positions;
            }
            stageBlockMap.clear();
            for (int col : stage.requiredColumns()) {
                Block b = blocks[col];
                if (b.getPositionCount() > survivorCount) {
                    int[] localPos = localPositions(blockSourcePositions[col], positions, survivorCount);
                    Block filtered = PageColumnReader.filterBlockKeepSource(b, localPos, survivorCount, blockFactory);
                    if (filtered != b) {
                        blocks[col] = filtered;
                        b.close();
                        b = filtered;
                    }
                    blockSourcePositions[col] = positions;
                }
                stageBlockMap.put(attributes.get(col).name(), b);
            }
            WordMask stageMask = excludeDeferredCastFailures(
                pushedExpressions.evaluateExpressions(
                    stage.expressions(),
                    stageBlockMap,
                    survivorCount,
                    survivorMask,
                    dictCache,
                    pushedPredicateWarningSink
                ),
                positions,
                survivorCount
            );
            if (stageMask != null) {
                int nextCount = stageMask.popCount();
                if (nextCount < survivorCount) {
                    if (nextCount == 0) {
                        for (int col = 0; col < blocks.length; col++) {
                            if (blocks[col] != null) {
                                Block b = blocks[col];
                                blocks[col] = null;
                                blockSourcePositions[col] = null;
                                b.close();
                            }
                        }
                        survivorCount = 0;
                        positions = null;
                    } else {
                        int[] stagePositions = stageMask.survivingPositions();
                        if (positions == null) {
                            positions = stagePositions;
                        } else {
                            int[] composed = UninitializedArrays.newIntArray(nextCount);
                            for (int j = 0; j < nextCount; j++) {
                                composed[j] = positions[stagePositions[j]];
                            }
                            positions = composed;
                        }
                        survivorCount = nextCount;
                    }
                }
            }
        }
        if (survivorCount > 0 && positions != null) {
            for (int col = 0; col < blocks.length; col++) {
                Block b = blocks[col];
                if (b != null && b.getPositionCount() > survivorCount) {
                    int[] localPos = localPositions(blockSourcePositions[col], positions, survivorCount);
                    Block filtered = PageColumnReader.filterBlockKeepSource(b, localPos, survivorCount, blockFactory);
                    if (filtered != b) {
                        blocks[col] = filtered;
                        b.close();
                    }
                }
            }
        }
        return new StagedPredicateResult(positions, survivorCount);
    }

    private static int[] localPositions(@Nullable int[] blockSourcePositions, int[] targetPositions, int targetCount) {
        if (blockSourcePositions == null) {
            return targetPositions;
        }
        int[] local = UninitializedArrays.newIntArray(targetCount);
        int srcIdx = 0;
        int srcLen = blockSourcePositions.length;
        for (int i = 0; i < targetCount; i++) {
            int target = targetPositions[i];
            while (srcIdx < srcLen && blockSourcePositions[srcIdx] < target) {
                srcIdx++;
            }
            assert srcIdx < srcLen && blockSourcePositions[srcIdx] == target
                : "target position [" + target + "] missing from block source positions";
            local[i] = srcIdx;
            srcIdx++;
        }
        return local;
    }

    /** Result of decoding and filtering a single predicate-column batch under two-phase. */
    private record BatchPredicateResult(Block[] compactedPredicateBlocks, int[] survivorPositions, int survivorCount) {}

    /**
     * Predicate-decode output held while Phase-2 I/O is in flight on the group reservation.
     * {@code triviallyPasses} merges Phase-1 chunks with Phase-2 instead of building
     * {@link TwoPhaseRowGroup}.
     */
    private static final class Phase2Pending {
        private final BlockMetaData block;
        private final List<Block[]> predicateBatches;
        private final List<int[]> survivorPositionsPerBatch;
        private final int[] survivorCountsPerBatch;
        private final int[] sourceRowsPerBatch;
        private final long totalSurvivors;
        @Nullable
        private final RowRanges survivorRanges;
        private final boolean usePageFiltering;
        private final long rowGroupRowCount;
        private final boolean triviallyPasses;
        @Nullable
        private NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> phase1Chunks;

        private Phase2Pending(
            BlockMetaData block,
            List<Block[]> predicateBatches,
            List<int[]> survivorPositionsPerBatch,
            int[] survivorCountsPerBatch,
            int[] sourceRowsPerBatch,
            long totalSurvivors,
            @Nullable RowRanges survivorRanges,
            boolean usePageFiltering,
            long rowGroupRowCount,
            boolean triviallyPasses
        ) {
            this.block = block;
            this.predicateBatches = predicateBatches;
            this.survivorPositionsPerBatch = survivorPositionsPerBatch;
            this.survivorCountsPerBatch = survivorCountsPerBatch;
            this.sourceRowsPerBatch = sourceRowsPerBatch;
            this.totalSurvivors = totalSurvivors;
            this.survivorRanges = survivorRanges;
            this.usePageFiltering = usePageFiltering;
            this.rowGroupRowCount = rowGroupRowCount;
            this.triviallyPasses = triviallyPasses;
        }
    }

    /**
     * Variant of {@link #prepareTwoPhaseRowGroup} for the trivially-passes case: every row matches
     * the filter, so late-materialization is bypassed and the standard read path is used. The
     * Phase-1 chunks already include the predicate columns; we fetch the projection columns and
     * merge them into a unified row-group store so {@link #nextStandard} can read all columns from
     * a single store.
     */
    private boolean prepareTwoPhaseTriviallyPassesRowGroup(
        BlockMetaData block,
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> phase1Chunks
    ) {
        phase2Pending = new Phase2Pending(block, List.of(), List.of(), new int[0], new int[0], 0L, null, false, block.getRowCount(), true);
        phase2Pending.phase1Chunks = phase1Chunks;
        if (startPhase2Fetch(block, null)) {
            return false;
        }
        return completePhase2();
    }

    /**
     * Starts Phase-2 I/O without joining. Returns {@code true} when {@link #waitForReady()} should
     * park (GET still in flight). Uses the group reservation already held; never {@code admitAsync}.
     * Filtered phase 2 that would exceed leftover reservation fetches full chunks instead — they
     * fit {@code max(P1, P2 full)}, and the filtered page store can slice survivor pages from a
     * covering chunk. A retry whose leftover was already dropped by a failed alloc may still
     * launch over {@code remaining}; that shortfall is bounded by the original reservation.
     * Retarget and the GET launch run on this thread with no park between them.
     */
    private boolean startPhase2Fetch(BlockMetaData block, @Nullable RowRanges rowRanges) {
        ParquetIoWatermark watermark = formatReader.ioWatermark();
        long prefetchBytes = phaseIoBytes(block, projectionOnlyColumnPaths, rowRanges);
        Set<String> decodeColumns = currentRowGroupTriviallyPasses ? projectedColumnPaths : projectionOnlyColumnPaths;
        long decodeBytes = ParquetDecodeWorkingSet.estimateBytesForPaths(block, exactPathsFor(decodeColumns));
        long phase2Bytes = ParquetDecodeWorkingSet.admitTotal(prefetchBytes, decodeBytes);
        RowGroupIo lease = leaseFor(rowGroupOrdinal);
        ParquetIoWatermark.AdmitHold hold = currentGroupHold;
        RowRanges fetchRanges = rowRanges;
        if (hold != null) {
            if (rowRanges == null) {
                assert phase2Bytes <= hold.bytes()
                    : "phase-2 full fetch " + phase2Bytes + " exceeds reservation " + hold.bytes() + " in " + fileLocation;
            }
            long remaining = hold.remaining();
            fetchRanges = phase2FetchRanges(rowRanges, phase2Bytes, remaining);
            if (fetchRanges == null && rowRanges != null) {
                prefetchBytes = phaseIoBytes(block, projectionOnlyColumnPaths, null);
                phase2Bytes = ParquetDecodeWorkingSet.admitTotal(prefetchBytes, decodeBytes);
            }
            if (phase2Bytes > remaining) {
                assert phase2Bytes <= hold.bytes()
                    : "phase-2 shortfall "
                        + (phase2Bytes - remaining)
                        + " exceeds first-attempt bytes "
                        + (hold.bytes() - remaining)
                        + " in "
                        + fileLocation;
                warnPhase2Shortfall(phase2Bytes, remaining, hold.bytes());
                phase2TrimGrowths++;
                logger.debug("phase-2 fetch [{}] exceeds remaining reservation [{}] in [{}]", phase2Bytes, remaining, fileLocation);
            } else {
                retargetGroupHold(phase2Bytes);
            }
        }
        launchPhase2Io(block, fetchRanges, lease, watermark, hold, decodeBytes);
        return phase2Future != null && phase2Future.isDone() == false;
    }

    /**
     * Phase-2 GET ranges. Null means full chunks. Filtered ranges that do not fit leftover
     * reservation fall back to full chunks: G1 rounding of many mid-size pages can exceed the
     * one-region charge admission used for the merged chunk.
     */
    @Nullable
    static RowRanges phase2FetchRanges(@Nullable RowRanges requested, long requestedBytes, long remaining) {
        if (requested != null && requestedBytes > remaining) {
            return null;
        }
        return requested;
    }

    private void warnPhase2Shortfall(long phase2Bytes, long remaining, long reservation) {
        if (PHASE2_SHORTFALL_WARNED.compareAndSet(false, true) == false) {
            return;
        }
        logger.warn(
            "phase-2 fetch [{}] exceeds remaining reservation [{}] (shortfall [{}], original [{}]) for row group [{}] in [{}]",
            phase2Bytes,
            remaining,
            phase2Bytes - remaining,
            reservation,
            rowGroupOrdinal,
            fileLocation
        );
    }

    long phase2TrimGrowths() {
        return phase2TrimGrowths;
    }

    private void launchPhase2Io(
        BlockMetaData block,
        @Nullable RowRanges rowRanges,
        RowGroupIo lease,
        @Nullable ParquetIoWatermark watermark,
        @Nullable ParquetIoWatermark.AdmitHold hold,
        long decodeBytes
    ) {
        ParquetIoWatermark.ByteGate gate = hold != null ? ParquetIoWatermark.ByteGate.GROUP_HOLD : ParquetIoWatermark.ByteGate.UNGATED;
        boolean reserved = hold != null;
        try {
            CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = startPrefetchIo(
                rowGroupOrdinal,
                block,
                projectionOnlyColumnPaths,
                rowRanges,
                lease,
                watermark,
                hold,
                gate
            );
            if (hold != null) {
                attachHoldToFuture(future, hold, decodeBytes, false);
                reserved = false;
                adoptDecodeBudget(watermark, decodeBytes);
            }
            phase2Future = future;
            watchPrefetch(future);
            if (future.isDone() == false) {
                setPhase(ReadinessPhase.PHASE2_IO_PENDING);
            }
        } finally {
            if (reserved) {
                hold.drop();
            }
        }
    }

    private boolean completePhase2() {
        Phase2Pending pending = phase2Pending;
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future = phase2Future;
        if (pending == null || future == null) {
            throw new IllegalStateException("Phase 2 completion without a pending fetch in [" + fileLocation + "]");
        }
        ColumnChunkPrefetcher.PrefetchedChunks result;
        try {
            result = future.getNow(null);
        } catch (CompletionException | CancellationException e) {
            Throwable unwrapped = unwrapPrefetchFailure(e);
            if (unwrapped instanceof Error error) {
                phase2Future = null;
                closePhase2Pending();
                releaseHeldGroup();
                throw error;
            }
            phase2Future = null;
            String failureContext = "Phase 2 prefetch failed for row group [" + rowGroupOrdinal + "] in [" + fileLocation + "]";
            RuntimeException asyncFailure = ParquetReadFailures.wrap(e, failureContext);
            if (isCredentialsExpired(asyncFailure)) {
                closePhase2Pending();
                releaseHeldGroup();
                abortPrefetchOnExpiredCredentials(asyncFailure, null, failureContext);
            }
            if (storageObject != null && storageObject.supportsNativeAsync() && isCredentialsExpired(asyncFailure) == false) {
                if (phase2Retried) {
                    closePhase2Pending();
                    releaseHeldGroup();
                    throw asyncFailure;
                }
                phase2Retried = true;
                prefetchFailed();
                logger.debug(() -> Strings.format("%s; retrying Phase 2", failureContext), asyncFailure);
                startPhase2Fetch(pending.block, pending.usePageFiltering ? pending.survivorRanges : null);
                return false;
            }
            closePhase2Pending();
            releaseHeldGroup();
            throw asyncFailure;
        }
        phase2Future = null;
        if (result == null) {
            closePhase2Pending();
            releaseHeldGroup();
            throw new IllegalStateException("Phase 2 future completed without chunks in [" + fileLocation + "]");
        }
        try {
            if (pending.triviallyPasses) {
                finishTrivialPhase2(pending, result);
            } else {
                finishFilteredPhase2(pending, result);
            }
        } catch (Throwable t) {
            closePhase2Pending();
            releaseHeldGroup();
            throw t;
        }
        phase2Pending = null;
        setPhase(ReadinessPhase.DECODING);
        return rowsRemainingInGroup > 0;
    }

    private void finishTrivialPhase2(Phase2Pending pending, ColumnChunkPrefetcher.PrefetchedChunks phase2Result) {
        Releasable phase2Releasable = phase2Result.release();
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> merged;
        try {
            merged = new TreeMap<>();
            merged.putAll(pending.phase1Chunks);
            merged.putAll(phase2Result.chunks());
            Releasable phase1Releasable = currentChunksReleasable;
            assert phase1Releasable != null : "trivially-passes Phase 1 must remain owned while Phase 2 is fetched";
            currentChunksReleasable = () -> Releasables.close(phase1Releasable, phase2Releasable);
        } catch (Throwable t) {
            closeAndSuppress(phase2Releasable, t);
            throw t;
        }
        rowGroup = PrefetchedRowGroupBuilder.buildForPaths(
            pending.block,
            rowGroupOrdinal,
            projectedSchema,
            projectedColumnIndexPaths,
            null,
            preloadedMetadata,
            merged,
            codecFactory,
            breaker,
            decodeBudgetOrNoop()
        );
        rowsRemainingInGroup = rowGroup.getRowCount();
        initColumnReaders(null);
    }

    private void finishFilteredPhase2(Phase2Pending pending, ColumnChunkPrefetcher.PrefetchedChunks result) {
        Releasable phase2Releasable = result.release();
        NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> chunks;
        try {
            chunks = result.chunks();
            assert currentChunksReleasable == null : "Phase-1 releasable must be closed before Phase 2 overwrites it";
            currentChunksReleasable = phase2Releasable;
        } catch (Throwable t) {
            closeAndSuppress(phase2Releasable, t);
            throw t;
        }
        if (pending.usePageFiltering) {
            twoPhaseRowGroupsWithPageSkipping++;
        } else {
            twoPhaseRowGroupsFullProjectionFetch++;
        }
        PrefetchedPageReadStore projectionStore = PrefetchedRowGroupBuilder.buildForPaths(
            pending.block,
            rowGroupOrdinal,
            projectedSchema,
            projectionOnlyColumnIndexPaths,
            pending.usePageFiltering ? pending.survivorRanges : null,
            preloadedMetadata,
            chunks,
            codecFactory,
            breaker,
            decodeBudgetOrNoop()
        );
        TwoPhaseRowGroup state = new TwoPhaseRowGroup(
            pending.predicateBatches,
            pending.survivorPositionsPerBatch,
            pending.survivorCountsPerBatch,
            pending.sourceRowsPerBatch,
            pending.totalSurvivors,
            projectionStore,
            pending.usePageFiltering ? pending.survivorRanges : null
        );
        this.twoPhase = state;
        rowsRemainingInGroup = pending.rowGroupRowCount;
        rowGroup = projectionStore;
        initProjectionColumnReaders(state.survivorRowRanges());
    }

    /**
     * Local/fallback sync GET. Keep a successful {@link ParquetIoWatermark#tryAdmit} through the
     * GET as {@code GROUP_HOLD} so two local scans cannot stack past the cap. Refuse starts a
     * ticket and parks; do not fetch ungated after dropping the probe hold.
     */
    private RequiredSyncAdmit admitRequiredSync(
        BlockMetaData block,
        Set<String> columns,
        @Nullable RowRanges rowRanges,
        long prefetchBytes
    ) {
        ParquetIoWatermark watermark = formatReader.ioWatermark();
        long decodeBytes = ParquetDecodeWorkingSet.estimateBytesForPaths(block, exactPathsFor(columns));
        boolean twoPhasePred = useTwoPhase && currentRowGroupTriviallyPasses == false;
        GroupAdmitBytes sizes = groupAdmitBytes(prefetchBytes, decodeBytes, block, twoPhasePred);
        if (watermark == null || sizes.reservation() <= 0L) {
            return RequiredSyncAdmit.proceed(null);
        }
        ParquetIoWatermark.AdmitHold hold = watermark.tryAdmit(sizes.reservation());
        if (hold != null) {
            return RequiredSyncAdmit.proceed(hold);
        }
        startRequiredGroupTicket(
            rowGroupOrdinal,
            block,
            columns,
            rowRanges,
            decodeBytes,
            sizes.reservation(),
            sizes.queueBytes(),
            twoPhasePred
        );
        return RequiredSyncAdmit.PARK;
    }

    /**
     * After a local-disk {@code fetchSync}, keep the decode slice on the hold until group
     * release. A failed GET drops the whole ticket so leftover I/O does not stick.
     */
    private void settleSyncAdmit(RequiredSyncAdmit syncAdmit, BlockMetaData block, Set<String> columns, boolean keepDecode) {
        if (keepDecode == false || syncAdmit.hold() == null) {
            syncAdmit.drop();
            return;
        }
        long decodeBytes = ParquetDecodeWorkingSet.estimateBytesForPaths(block, exactPathsFor(columns));
        if (useTwoPhase && currentRowGroupTriviallyPasses == false) {
            adoptGroupHold(syncAdmit.hold(), formatReader.ioWatermark(), decodeBytes);
            return;
        }
        syncAdmit.hold().dropIoRemainder(decodeBytes);
        adoptGroupHold(syncAdmit.hold(), formatReader.ioWatermark(), decodeBytes);
    }

    private record RequiredSyncAdmit(@Nullable ParquetIoWatermark.AdmitHold hold, boolean park) {
        private static final RequiredSyncAdmit PARK = new RequiredSyncAdmit(null, true);

        private static RequiredSyncAdmit proceed(@Nullable ParquetIoWatermark.AdmitHold hold) {
            return new RequiredSyncAdmit(hold, false);
        }

        private ParquetIoWatermark.ByteGate gate() {
            return hold == null ? ParquetIoWatermark.ByteGate.UNGATED : ParquetIoWatermark.ByteGate.GROUP_HOLD;
        }

        private void drop() {
            if (hold != null) {
                hold.drop();
            }
        }
    }

    /**
     * One re-ticket on a transient GET miss for async storage. A second miss fails like Phase 2
     * instead of joining look-ahead and {@code fetchSync} on {@code esql_worker}. Local disk
     * still falls through to {@code drainForFallback} + {@code fetchSync}. An empty queue after
     * {@link #revokeOvershootOnPark} is not a GET miss — re-issue without spending the retry.
     * A dominated discard, {@code noFurtherCandidates}, or {@code budgetExhausted} is
     * {@link ReticketOutcome#SKIP} so the caller continues instead of treating a successful
     * skip as a GET miss.
     */
    private ReticketOutcome retryOrFailRequiredGroupMiss(PendingPrefetchSelection prefetch) {
        if (storageObject == null || storageObject.supportsNativeAsync() == false) {
            return ReticketOutcome.FAIL;
        }
        boolean consumeRetry = prefetch.isTransientMiss();
        ReticketOutcome outcome = reticketCurrentGroup(prefetch, consumeRetry);
        if (outcome != ReticketOutcome.FAIL) {
            return outcome;
        }
        if (consumeRetry) {
            RuntimeException failure = prefetch.takeTransientFailure();
            if (failure != null) {
                throw failure;
            }
        }
        throw new ElasticsearchException(
            "async storage I/O failed for required row group [" + rowGroupOrdinal + "] in [" + fileLocation + "]"
        );
    }

    /**
     * Re-issues the current group's ticket/GET. Outstanding work is {@link ReticketOutcome#WORK}.
     * Empty after fill is {@link ReticketOutcome#SKIP} when the group is no longer required
     * (dominated, no further candidates, or the row budget is spent) so a real GET miss stays
     * {@link ReticketOutcome#FAIL}. A second transient miss returns {@code FAIL} without a skip
     * re-check — that bookkeeping must not hide a failed GET.
     */
    private ReticketOutcome reticketCurrentGroup(PendingPrefetchSelection prefetch, boolean consumeRetry) {
        if (storageObject == null || storageObject.supportsNativeAsync() == false) {
            return ReticketOutcome.FAIL;
        }
        if (consumeRetry) {
            if (groupPrefetchRetried) {
                return ReticketOutcome.FAIL;
            }
            groupPrefetchRetried = true;
        }
        cancelPendingPrefetch();
        // Cancel/release staged skips without joining in-flight GETs on esql_worker.
        // close() is idempotent: the caller's try-with-resources is then a no-op.
        prefetch.close();
        fillPrefetchQueue(rowGroupOrdinal, true);
        consumeGrantedIo();
        if (pendingTicket != null || grantedIo != null || queuedPrefetchFor(rowGroupOrdinal)) {
            return ReticketOutcome.WORK;
        }
        if (currentGroupNoLongerRequired()) {
            return ReticketOutcome.SKIP;
        }
        return ReticketOutcome.FAIL;
    }

    private boolean currentGroupNoLongerRequired() {
        if (budgetExhausted()) {
            return true;
        }
        if (dynamicThreshold != null && dynamicThreshold.noFurtherCandidates()) {
            return true;
        }
        List<BlockMetaData> rowGroups = reader.getRowGroups();
        return rowGroupOrdinal >= 0 && rowGroupOrdinal < rowGroups.size() && rowGroupDominatedByThreshold(rowGroups.get(rowGroupOrdinal));
    }

    private void closePhase2Pending() {
        Phase2Pending pending = phase2Pending;
        phase2Pending = null;
        if (pending == null) {
            return;
        }
        for (Block[] arr : pending.predicateBatches) {
            Releasables.closeExpectNoException(arr);
        }
    }

    private void releasePhase2Future(CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future) {
        if (future == null) {
            return;
        }
        FutureUtils.cancel(future);
        try {
            ColumnChunkPrefetcher.PrefetchedChunks chunks = future.getNow(null);
            if (chunks != null) {
                chunks.release().close();
            }
        } catch (CompletionException | CancellationException ignored) {
            // Cancelled or failed GET produced no chunks. prefetchCoalesced releases buffers
            // when complete() loses to cancel.
        }
    }

    private boolean currentPrefetchInFlight(int ordinal) {
        PendingPrefetch head = pendingPrefetches.peekFirst();
        return head != null && head.ordinal() == ordinal && head.future().isDone() == false;
    }

    private boolean queuedPrefetchFor(int ordinal) {
        for (PendingPrefetch pending : pendingPrefetches) {
            if (pending.ordinal() == ordinal) {
                return true;
            }
        }
        return false;
    }

    /**
     * Row group {@link #advanceRowGroup()} will open next. A failed or in-flight current group
     * must be retried before {@link #rowGroupOrdinal} advances; {@link #isReadyNow()} uses the
     * same ordinal so a completed re-ticket GET cannot be missed. Threshold-dominated groups are
     * skipped even when their prefetch is still queued: pinning to them spins in
     * {@link #advanceRowGroup()} ({@code continue} after {@link #rowGroupDominatedByThreshold})
     * while {@link #isReadyNow()} stays true on the completed stale future.
     */
    private int neededRowGroupOrdinal() {
        int ordinal;
        if (rowGroup == null
            && rowGroupOrdinal >= 0
            && (pendingTicket != null
                || grantedIo != null
                || currentPrefetchInFlight(rowGroupOrdinal)
                || queuedPrefetchFor(rowGroupOrdinal))) {
            ordinal = rowGroupOrdinal;
        } else {
            ordinal = nextSurvivingRowGroupOrdinal(rowGroupOrdinal + 1);
        }
        return skipThresholdDominated(ordinal);
    }

    private int skipThresholdDominated(int ordinal) {
        List<BlockMetaData> rowGroups = reader.getRowGroups();
        while (ordinal < rowGroups.size() && rowGroupDominatedByThreshold(rowGroups.get(ordinal))) {
            ordinal = nextSurvivingRowGroupOrdinal(ordinal + 1);
        }
        return ordinal;
    }

    private static void closeAndSuppress(Releasable releasable, Throwable failure) {
        try {
            releasable.close();
        } catch (Throwable closeFailure) {
            if (closeFailure != failure) {
                failure.addSuppressed(closeFailure);
            }
        }
    }

    /**
     * Initializes {@link #pageColumnReaders} for predicate columns only. Projection-only columns
     * are intentionally left {@code null}; the iterator routes their decode through
     * {@link #initProjectionColumnReaders} once Phase 2 has materialized.
     * <p>
     * Under {@code skip_row} the {@link #rowDropHelper} sink is armed here: {@link #decodePredicateBatch} opens
     * each batch with {@link ColumnarRowDropHelper#beginBatch} and removes the failed rows from the survivor mask,
     * and {@link #classifyPredicateColumns} makes every column that can fail a predicate column.
     */
    private void initPredicateColumnReaders() {
        closePageColumnReaders();
        pageColumnReaders = new PageColumnReader[columnInfos.length];
        columnReaders = null;
        listColumnReaders = null;
        validateListExhaustion = false;
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] != null
                && columnInfos[i].isRowPosition() == false
                && isPredicateColumn[i]
                && columnInfos[i].maxRepLevel() == 0) {
                ColumnDescriptor desc = columnInfos[i].descriptor();
                PageReader pr = rowGroup.getPageReader(desc);
                pageColumnReaders[i] = new PageColumnReader(pr, desc, columnInfos[i], null, coercionWarnings(), warningSink);
                if (recordsDictionaryIds[i]) {
                    pageColumnReaders[i].recordDictionaryIds();
                }
            }
        }
        applyDropHelperSinks(true);
    }

    /**
     * Initializes {@link #pageColumnReaders} for projection-only columns under the projection
     * {@link PrefetchedPageReadStore}. Predicate columns stay {@code null} because their decoded
     * blocks are already cached inside {@link #twoPhase}.
     * <p>
     * The {@link #rowDropHelper} sink is intentionally <em>not</em> armed here: the two-phase
     * emission path ({@link #nextTwoPhaseBatch}) does not call
     * {@link ColumnarRowDropHelper#filterBlocks}, and these columns are infallible (see
     * {@link #classifyPredicateColumns}), so there is nothing to report.
     */
    private void initProjectionColumnReaders(RowRanges survivorRowRanges) {
        closePageColumnReaders();
        pageColumnReaders = new PageColumnReader[columnInfos.length];
        columnReaders = null;
        listColumnReaders = null;
        validateListExhaustion = false;
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] != null
                && columnInfos[i].isRowPosition() == false
                && isPredicateColumn[i] == false
                && columnInfos[i].maxRepLevel() == 0) {
                ColumnDescriptor desc = columnInfos[i].descriptor();
                PageReader pr = rowGroup.getPageReader(desc);
                RowRanges readerRanges = allProjectionPagesPresent(ColumnPath.get(desc.getPath()), survivorRowRanges)
                    ? null
                    : survivorRowRanges;
                pageColumnReaders[i] = new PageColumnReader(pr, desc, columnInfos[i], readerRanges, coercionWarnings(), warningSink);
            }
        }
        // Sink intentionally not armed: see Javadoc above.
    }

    private boolean allProjectionPagesPresent(ColumnPath path, @Nullable RowRanges survivorRowRanges) {
        if (survivorRowRanges == null || survivorRowRanges.isAll() || preloadedMetadata == null) {
            return true;
        }
        OffsetIndex oi = preloadedMetadata.getOffsetIndex(rowGroupOrdinal, path);
        if (oi == null) {
            return true;
        }
        int pageCount = oi.getPageCount();
        long rowGroupRowCount = rowGroup.getRowCount();
        if (isValidOffsetIndex(oi, rowGroupRowCount) == false) {
            return false;
        }
        for (int p = 0; p < pageCount; p++) {
            long pageStart = oi.getFirstRowIndex(p);
            long pageEnd = (p + 1 < pageCount) ? oi.getFirstRowIndex(p + 1) : rowGroupRowCount;
            if (survivorRowRanges.overlaps(pageStart, pageEnd) == false) {
                return false;
            }
        }
        return true;
    }

    /**
     * Propagates the {@link #rowDropHelper} sink to every non-null {@link #pageColumnReaders} entry and to
     * {@link #listColumnSink}.
     * <p>
     * Must be called by any method that rebuilds {@link #columnReaders}, because {@link #listColumnSink} is a field
     * rather than a per-call argument and would otherwise carry over from the previous row group. Today that is
     * {@link #initColumnReaders} and {@link #initPredicateColumnReaders}. The other builder,
     * {@link #initProjectionColumnReaders}, deliberately does <em>not</em> call it and is safe without it on both
     * counts: a freshly constructed {@link PageColumnReader} defaults to a {@code null} sink, and it nulls
     * {@code columnReaders}, so the {@link #listColumnSink} branch of {@link #readColumnBlock} cannot be reached
     * from it regardless of what the field holds.
     *
     * @param predicateOnly arm only the phase-1 (predicate) readers, as on the late-materialization paths:
     *            there {@code filterBlocks} is never called, the failed positions are read back by
     *            {@link #excludeFailedRows} while the batch is still whole, and every other reader is
     *            infallible by {@link #classifyPredicateColumns} and decodes survivors only, whose positions
     *            the helper could not map back.
     */
    private void applyDropHelperSinks(boolean predicateOnly) {
        IntConsumer sink = rowDropHelper != null ? rowDropHelper::markFailed : null;
        listColumnSink = sink;
        if (pageColumnReaders == null) {
            return;
        }
        for (int i = 0; i < pageColumnReaders.length; i++) {
            PageColumnReader r = pageColumnReaders[i];
            if (r != null) {
                r.setFailedPositionSink(predicateOnly && isPredicateColumn[i] == false ? null : sink);
                r.setDeferredStrictErrors(deferredStrictErrors);
            }
        }
    }

    @Nullable
    private WordMask excludeDeferredCastFailures(@Nullable WordMask mask, @Nullable int[] currentPositions, int count) {
        if (deferredStrictErrors == null || deferredStrictErrors.hasFailure() == false) {
            return mask;
        }
        WordMask result = mask;
        for (int i = 0; i < count; i++) {
            int srcPos = currentPositions == null ? i : currentPositions[i];
            if (deferredStrictErrors.isFailed(srcPos)) {
                if (result == null) {
                    result = survivorMask;
                    result.setAll(count);
                }
                result.clear(i);
            }
        }
        return result;
    }

    private static int failedCountUpTo(ColumnarRowDropHelper helper, int boundarySourceRow) {
        int count = 0;
        for (int i = 0; i <= boundarySourceRow; i++) {
            if (helper.isFailed(i)) {
                count++;
            }
        }
        return count;
    }

    private static boolean hasStrictListCast(ColumnInfo[] columnInfos, @Nullable ExpansionPlan expansionPlan) {
        for (ColumnInfo info : columnInfos) {
            if (info != null && info.maxRepLevel() > 0 && ParquetColumnDecoding.decodeCanDropRow(info)) {
                return true;
            }
        }
        if (expansionPlan != null) {
            for (ExpansionPlan.Field field : expansionPlan.fields()) {
                ColumnInfo info = field.info();
                if (info != null && ParquetColumnDecoding.decodeCanDropRow(info)) {
                    return true;
                }
            }
        }
        return false;
    }

    static final class DeferredStrictErrors {
        private final BitSet failed = new BitSet();
        private final SkipWarnings swallowWarnings = new SkipWarnings("deferred", ignored -> {});
        private int minFailedSourcePos = Integer.MAX_VALUE;
        @Nullable
        private InvalidArgumentException firstError;

        void beginBatch(int rowsToRead) {
            if (firstError != null || failed.isEmpty() == false) {
                failed.clear();
                minFailedSourcePos = Integer.MAX_VALUE;
                firstError = null;
            }
        }

        boolean hasFailure() {
            return firstError != null;
        }

        int minFailedSourcePos() {
            return minFailedSourcePos;
        }

        InvalidArgumentException firstError() {
            return firstError;
        }

        boolean isFailed(int sourcePos) {
            return failed.get(sourcePos);
        }

        Block recordAndCastValid(
            Block physical,
            DataType fileType,
            DataType declared,
            @Nullable DateFormatter dateFormatter,
            BlockFactory blockFactory,
            String name,
            @Nullable int[] sourcePositions,
            int sourceOffset,
            InvalidArgumentException original
        ) {
            boolean[] recordedAny = new boolean[1];
            Block result = DeclaredTypeCoercions.castBlock(
                physical,
                fileType,
                declared,
                dateFormatter,
                blockFactory,
                name,
                swallowWarnings,
                localPos -> {
                    recordedAny[0] = true;
                    int srcPos = sourcePositions == null ? localPos : sourcePositions[sourceOffset + localPos];
                    failed.set(srcPos);
                    if (srcPos < minFailedSourcePos) {
                        minFailedSourcePos = srcPos;
                        firstError = captureExactError(physical, localPos, fileType, declared, dateFormatter, blockFactory, name, original);
                    }
                }
            );
            if (recordedAny[0] == false) {
                result.close();
                throw original;
            }
            return result;
        }

        Block recordAndParseDatetimeValid(
            Block bytes,
            @Nullable DateFormatter dateFormatter,
            BlockFactory blockFactory,
            String name,
            @Nullable int[] sourcePositions,
            int sourceOffset,
            InvalidArgumentException original
        ) {
            boolean[] recordedAny = new boolean[1];
            Block result = ParquetColumnDecoding.bytesBlockToDatetimeMillis(
                bytes,
                dateFormatter,
                blockFactory,
                name,
                swallowWarnings,
                localPos -> {
                    recordedAny[0] = true;
                    int srcPos = sourcePositions == null ? localPos : sourcePositions[sourceOffset + localPos];
                    failed.set(srcPos);
                    if (srcPos < minFailedSourcePos) {
                        minFailedSourcePos = srcPos;
                        firstError = captureExactDatetimeError(bytes, localPos, dateFormatter, blockFactory, name, original);
                    }
                }
            );
            if (recordedAny[0] == false) {
                result.close();
                throw original;
            }
            return result;
        }

        private static InvalidArgumentException captureExactError(
            Block physical,
            int localPos,
            DataType fileType,
            DataType declared,
            @Nullable DateFormatter dateFormatter,
            BlockFactory blockFactory,
            String name,
            InvalidArgumentException original
        ) {
            Block singleRow = PageColumnReader.filterBlockKeepSource(physical, new int[] { localPos }, 1, blockFactory);
            try {
                DeclaredTypeCoercions.castBlock(singleRow, fileType, declared, dateFormatter, blockFactory, name, null, null).close();
                return original;
            } catch (InvalidArgumentException exact) {
                return exact;
            } finally {
                if (singleRow != physical) {
                    singleRow.close();
                }
            }
        }

        private static InvalidArgumentException captureExactDatetimeError(
            Block bytes,
            int localPos,
            @Nullable DateFormatter dateFormatter,
            BlockFactory blockFactory,
            String name,
            InvalidArgumentException original
        ) {
            Block singleRow = PageColumnReader.filterBlockKeepSource(bytes, new int[] { localPos }, 1, blockFactory);
            try {
                ParquetColumnDecoding.bytesBlockToDatetimeMillis(singleRow, dateFormatter, blockFactory, name, null, null).close();
                return original;
            } catch (InvalidArgumentException exact) {
                return exact;
            } finally {
                if (singleRow != bytes) {
                    singleRow.close();
                }
            }
        }
    }

    /**
     * Removes the rows that failed declared-type coercion in the current batch from the survivor {@code mask}
     * and returns the mask to continue with: {@code mask} itself, or, when it was {@code null} ("every row
     * survives") and a row failed, {@link #survivorMask}, which a {@code null} result leaves all-ones. Callers
     * must have called {@link ColumnarRowDropHelper#beginBatch} for this batch, whether or not any column is armed,
     * since the helper's failed count is charged afterwards.
     */
    @Nullable
    private WordMask excludeFailedRows(@Nullable WordMask mask, int rowsToRead) {
        if (rowDropHelper == null || rowDropHelper.hasFailures() == false) {
            return mask;
        }
        WordMask result = mask != null ? mask : survivorMask;
        for (int i = 0; i < rowsToRead; i++) {
            if (rowDropHelper.isFailed(i)) {
                result.clear(i);
            }
        }
        return result;
    }

    private void initColumnReaders(RowRanges currentRowRanges) {
        // Close any readers from the previous row group before discarding the array — each reader
        // holds a ref-counted BytesRefVector (the cached dictionary) that must be released here.
        // Pages already emitted are unaffected: they keep the vector alive via their own refs.
        closePageColumnReaders();
        sparseRows = currentRowRanges == null || currentRowRanges.isAll() || emitter != RowEmitter.AS_READ ? null : currentRowRanges;
        sparseCursor = 0;
        pageColumnReaders = new PageColumnReader[columnInfos.length];
        columnReaders = null;
        listColumnReaders = null;
        validateListExhaustion = currentRowRanges == null || currentRowRanges.isAll();
        groupRows = emitter.startRowGroup(
            rowGroup,
            rowGroupOrdinal,
            emitter.namesFileRows() ? rowGroupFirstRowGlobal[rowGroupOrdinal] : 0,
            validateListExhaustion
        );
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] != null && columnInfos[i].isRowPosition() == false && columnInfos[i].maxRepLevel() == 0) {
                ColumnDescriptor desc = columnInfos[i].descriptor();
                PageReader pr = rowGroup.getPageReader(desc);
                pageColumnReaders[i] = new PageColumnReader(pr, desc, columnInfos[i], currentRowRanges, coercionWarnings(), warningSink);
                if (recordsDictionaryIds[i]) {
                    pageColumnReaders[i].recordDictionaryIds();
                }
            }
        }
        // nextStandard calls filterBlocks, so every reader reports into the helper. On the late-materialization
        // path (lateMaterialization && !currentRowGroupTriviallyPasses) only the phase-1 readers do: failures
        // are read back by excludeFailedRows, and the survivors-only readers must not report at all.
        applyDropHelperSinks(lateMaterialization && currentRowGroupTriviallyPasses == false);
        boolean hasListColumns = false;
        for (int i = 0; i < columnInfos.length; i++) {
            if (columnInfos[i] != null && columnInfos[i].isRowPosition() == false && columnInfos[i].maxRepLevel() > 0) {
                hasListColumns = true;
                break;
            }
        }
        if (hasListColumns) {
            ColumnReadStoreImpl store = new ColumnReadStoreImpl(
                rowGroup,
                new ParquetColumnDecoding.NoOpGroupConverter(projectedSchema),
                projectedSchema,
                createdBy
            );
            columnReaders = new ColumnReader[columnInfos.length];
            listColumnReaders = new ParquetColumnDecoding.ListColumnReader[columnInfos.length];
            for (int i = 0; i < columnInfos.length; i++) {
                if (columnInfos[i] != null && columnInfos[i].isRowPosition() == false && columnInfos[i].maxRepLevel() > 0) {
                    columnReaders[i] = store.getColumnReader(columnInfos[i].descriptor());
                    listColumnReaders[i] = ParquetColumnDecoding.ListColumnReader.bind(
                        columnReaders[i],
                        columnInfos[i],
                        listCorruptionHandler,
                        attributes.get(i).name(),
                        fileLocation,
                        rowGroupOrdinal,
                        rowsBeforeCurrentGroup
                    );
                }
            }
        }
    }

    /**
     * Stages entries preceding {@code expectedOrdinal}, then dequeues and joins the expected
     * entry when present. Staging deliberately retains ownership of skipped entries until the
     * caller knows whether synchronous fallback is necessary: cancellation is sufficient when
     * useful current or later work can be preserved, while fallback requires a release barrier
     * over both the staged entries and the remaining queue.
     *
     * <p>Every normally completed expected result, including an empty chunk map, transfers its
     * {@link Releasable} to {@link #currentChunksReleasable}; the returned guard then owns only
     * the skipped entries. An absent or failed expected result remains staged in the guard.
     * Closing the guard cancels and releases everything still staged. If this method fails before
     * returning, it performs that same cleanup and suppresses any cleanup failure onto the
     * original throwable.
     */
    private PendingPrefetchSelection takePendingPrefetch(int expectedOrdinal) {
        releaseHeldGroup();
        PendingPrefetchSelection selection = new PendingPrefetchSelection();
        try {
            while (pendingPrefetches.isEmpty() == false) {
                PendingPrefetch head = pendingPrefetches.peekFirst();
                if (head.ordinal() == expectedOrdinal) {
                    break;
                }
                if (head.ordinal() > expectedOrdinal) {
                    // Current group was not queued (zero-byte filtered ranges). Keep later work.
                    return selection;
                }
                selection.stage(dequeuePending());
            }

            if (pendingPrefetches.isEmpty()) {
                return selection;
            }

            PendingPrefetch head = pendingPrefetches.peekFirst();
            if (head.future().isDone() == false) {
                return selection;
            }
            head = dequeuePending();
            selection.stage(head);
            ColumnChunkPrefetcher.PrefetchedChunks result;
            try {
                result = head.future().getNow(null);
            } catch (CompletionException | CancellationException e) {
                Throwable failure = unwrapPrefetchFailure(e);
                if (failure instanceof Error error) {
                    throw error;
                }
                if (failure instanceof TaskCancelledException cancelled) {
                    throw cancelled;
                }
                Exception ex = failure instanceof Exception exception ? exception : e;
                String failureContext = "Prefetch failed for row group [" + expectedOrdinal + "] in [" + fileLocation + "]";
                if (isCredentialsExpired(ex)) {
                    RuntimeException asyncFailure = ParquetReadFailures.wrap(ex, failureContext);
                    abortPrefetchOnExpiredCredentials(asyncFailure, selection, failureContext);
                }
                if (e instanceof CancellationException || failure instanceof CancellationException) {
                    // Revoke/close cancelled this GET. Not a storage miss — re-issue without
                    // spending the group's one retry.
                    prefetchFailed();
                    return selection;
                }
                if (isTransientPrefetchFailure(ex instanceof CompletionException || ex instanceof CancellationException ? ex : e)) {
                    RuntimeException asyncFailure = ParquetReadFailures.wrap(ex, failureContext);
                    logger.debug(() -> Strings.format("%s; re-ticketing", failureContext), asyncFailure);
                    prefetchFailed();
                    selection.markTransientMiss(asyncFailure);
                    return selection;
                }
                throw ex instanceof RuntimeException re ? re : new CompletionException(ex);
            }
            prefetchSucceeded();
            NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> data = result.chunks();
            logger.trace("Took [{}] prefetched column chunks for row group [{}] in [{}]", data.size(), expectedOrdinal, fileLocation);
            selection.unstage(head);
            currentChunksReleasable = result.release();
            heldLease = head.lease() != null ? head.lease() : leaseFor(expectedOrdinal);
            adoptGroupHold(head.hold(), head.watermark(), head.decodeBytes());
            selection.select(data, head.fullProjection());
            return selection;
        } catch (Throwable t) {
            try {
                selection.close();
            } catch (Throwable cleanupFailure) {
                if (cleanupFailure != t) {
                    t.addSuppressed(cleanupFailure);
                }
            }
            throw t;
        }
    }

    static boolean isCredentialsExpired(Throwable t) {
        return ExceptionsHelper.unwrap(t, ExternalCredentialsExpiredException.class) != null;
    }

    private static Throwable unwrapPrefetchFailure(Throwable t) {
        Throwable failure = t;
        while (failure instanceof CompletionException completionException && completionException.getCause() != null) {
            failure = completionException.getCause();
        }
        return failure;
    }

    // CompletionException-wrapped I/O can fall back; a bare/wrapped expiry cannot.
    static boolean isTransientPrefetchFailure(Exception e) {
        return (e instanceof CompletionException || e instanceof CancellationException) && isCredentialsExpired(e) == false;
    }

    private void abortPrefetchOnExpiredCredentials(
        RuntimeException asyncFailure,
        @Nullable PendingPrefetchSelection selection,
        String failureContext
    ) {
        logger.debug(
            () -> Strings.format("%s; session credentials expired, not falling back to synchronous I/O", failureContext),
            asyncFailure
        );
        if (selection != null) {
            selection.close();
        }
        abortExpiredPrefetches(asyncFailure, detachPendingPrefetches());
    }

    static void abortExpiredPrefetches(RuntimeException asyncFailure, ArrayDeque<PendingPrefetch> remaining) {
        try {
            cancelPendingPrefetches(remaining);
        } catch (RuntimeException | AssertionError cleanupFailure) {
            if (cleanupFailure != asyncFailure) {
                asyncFailure.addSuppressed(cleanupFailure);
            }
        }
        throw asyncFailure;
    }

    private void prefetchFailed() {
        consecutiveNoStalls = 0;
        probing = true;
        prefetchDepth = 1;
    }

    private void prefetchSucceeded() {
        if (probing) {
            probing = false;
            prefetchDepth = Math.max(prefetchDepth, prefetchDepthFloor);
            ioParked = false;
            return;
        }
        boolean wasReady = ioParked == false;
        ioParked = false;
        adaptPrefetchDepth(wasReady);
    }

    /**
     * Adjusts {@link #prefetchDepth} based on whether {@link #waitForReady()} parked for this
     * group. A stall ({@code wasReady == false}) means the consumer outpaced the producer —
     * grow depth by {@link #PREFETCH_DEPTH_GROWTH} unless the circuit breaker is under pressure.
     * LIMIT still grows: {@link #limitPrefetchCovered} is what stops extra groups once the
     * remaining budget is queued. Sustained no-stalls mean the queue is deep enough —
     * shrink by 1 after {@link #SHRINK_AFTER_NO_STALLS} consecutive hits.
     */
    // Package-private for testing
    void adaptPrefetchDepth(boolean wasReady) {
        if (wasReady) {
            if (++consecutiveNoStalls >= SHRINK_AFTER_NO_STALLS) {
                prefetchDepth = Math.max(prefetchDepthFloor, prefetchDepth - 1);
                consecutiveNoStalls = 0;
            }
        } else {
            if (breakerPressure() < BREAKER_GROWTH_THRESHOLD) {
                prefetchDepth = Math.min(prefetchDepth + PREFETCH_DEPTH_GROWTH, MAX_PREFETCH_DEPTH);
            }
            consecutiveNoStalls = 0;
        }
    }

    /**
     * Returns the node-level circuit breaker utilization (0.0–1.0). Intentionally node-level:
     * a lightweight query should still back off when the node is under global memory pressure,
     * since deeper prefetch would compete with other concurrent queries for the same heap.
     */
    private double breakerPressure() {
        long limit = breaker.getLimit();
        return limit <= 0 ? 0.0 : (double) breaker.getUsed() / limit;
    }

    private StorageObject storageObjectForFallback() {
        if (storageObject == null) {
            throw new IllegalStateException(
                "No prefetched data and no storage object available for row group [" + rowGroupOrdinal + "] in [" + fileLocation + "]"
            );
        }
        return storageObject;
    }

    // Visible for testing
    int prefetchDepth() {
        return prefetchDepth;
    }

    // Visible for testing
    List<Integer> pendingPrefetchOrdinals() {
        List<Integer> ordinals = new ArrayList<>(pendingPrefetches.size());
        for (PendingPrefetch pendingPrefetch : pendingPrefetches) {
            ordinals.add(pendingPrefetch.ordinal());
        }
        return ordinals;
    }

    // Visible for testing
    RowRanges rowRanges(int ordinal) {
        return allRowRanges == null ? null : allRowRanges[ordinal];
    }

    // Visible for testing
    boolean probingPrefetch() {
        return probing;
    }

    // Visible for testing
    int pendingPrefetchCount() {
        return pendingPrefetches.size();
    }

    // Visible for testing
    long queuedPrefetchBytes() {
        return queuedPrefetchBytes;
    }

    /**
     * Test-only: replace the queued-byte cap. The next {@link #fillPrefetchQueue} (typically via
     * {@link #refillPrefetchQueue()}) honors the new value; in-flight entries are unchanged until
     * cancelled.
     */
    void setPrefetchByteBudget(long prefetchByteBudget) {
        this.prefetchByteBudget = prefetchByteBudget;
    }

    /** Test-only: raise the count wish so {@link #fillLookaheadPrefetches} actually attempts a second group. */
    void setPrefetchDepth(int depth) {
        this.prefetchDepth = depth;
    }

    /**
     * Test-only: cancel in-flight prefetches and refill from the next surviving ordinal after
     * the current row group. After construction that is the first group, so tests can inject a
     * budget and re-admit without 32MB fixtures.
     */
    void refillPrefetchQueue() {
        cancelPendingPrefetch();
        fillPrefetchQueue(nextSurvivingRowGroupOrdinal(rowGroupOrdinal + 1));
    }

    /**
     * Test-only: attempt more look-ahead without cancelling in-flight groups. Used to assert the
     * node watermark refuses extra groups while the current overshoot is still held.
     */
    void fillLookaheadPrefetches() {
        int fromOrdinal = pendingPrefetches.isEmpty()
            ? nextSurvivingRowGroupOrdinal(rowGroupOrdinal + 1)
            : nextSurvivingRowGroupOrdinal(pendingPrefetches.peekLast().ordinal() + 1);
        fillPrefetchQueue(fromOrdinal);
    }

    private PendingPrefetch dequeuePending() {
        PendingPrefetch pending = pendingPrefetches.pollFirst();
        assert pending != null : "dequeue from empty prefetch queue";
        queuedPrefetchBytes -= pending.bytes();
        assert queuedPrefetchBytes >= 0 : "queuedPrefetchBytes went negative: " + queuedPrefetchBytes;
        return pending;
    }

    private ArrayDeque<PendingPrefetch> detachPendingPrefetches() {
        ArrayDeque<PendingPrefetch> detached = new ArrayDeque<>(pendingPrefetches.size());
        while (pendingPrefetches.isEmpty() == false) {
            detached.addLast(dequeuePending());
        }
        assert queuedPrefetchBytes == 0 : "queuedPrefetchBytes leaked after detach: " + queuedPrefetchBytes;
        return detached;
    }

    /**
     * Refills the prefetch queue after consuming an entry in {@link #advanceRowGroup()}.
     * Starts from the ordinal after the last queued entry (or after the current row group
     * if the queue is empty). Skips row groups dropped by the statistics filter.
     */
    private void triggerNextRowGroupPrefetch() {
        if (storageObject == null) {
            return;
        }
        int startOrdinal;
        if (pendingPrefetches.isEmpty()) {
            startOrdinal = nextSurvivingRowGroupOrdinal(rowGroupOrdinal + 1);
        } else {
            startOrdinal = nextSurvivingRowGroupOrdinal(pendingPrefetches.peekLast().ordinal() + 1);
        }
        fillPrefetchQueue(startOrdinal);
    }

    /**
     * Cancels every queued prefetch and releases any result already produced. All entries receive
     * a cancellation and release attempt even if an earlier cleanup fails; the first failure is
     * rethrown after the queue is empty with later failures suppressed.
     */
    private void cancelPendingPrefetch() {
        cancelPendingPrefetches(detachPendingPrefetches());
    }

    /**
     * Cancels and non-blockingly releases every owned prefetch. Future cancellation/fetch failures
     * do not prevent later entries from being cleaned; cleanup failures are collected and rethrown.
     */
    // Package-private for direct cleanup-contract tests.
    static void cancelPendingPrefetches(ArrayDeque<PendingPrefetch> pendingPrefetches) {
        Throwable firstCleanupFailure = cancelPendingPrefetches(pendingPrefetches, null);
        rethrowCleanupFailure(firstCleanupFailure);
    }

    private static Throwable cancelPendingPrefetches(ArrayDeque<PendingPrefetch> pendingPrefetches, Throwable firstCleanupFailure) {
        while (pendingPrefetches.isEmpty() == false) {
            PendingPrefetch entry = pendingPrefetches.pollFirst();
            try {
                FutureUtils.cancel(entry.future());
            } catch (Throwable t) {
                firstCleanupFailure = collectCleanupFailure(firstCleanupFailure, t);
            }
            try {
                entry.release();
            } catch (Throwable t) {
                firstCleanupFailure = collectCleanupFailure(firstCleanupFailure, t);
            }
        }
        return firstCleanupFailure;
    }

    /**
     * Waits for every pending speculative prefetch and releases any chunks it produced. Prefetch
     * exceptions are absorbed because the caller is already falling back; prefetched {@link Error}s
     * and release failures are collected so later entries are still drained before the first
     * failure is rethrown. This is the synchronous-fallback release barrier.
     */
    // Package-private for direct cleanup-contract tests.
    static void drainPendingPrefetches(ArrayDeque<PendingPrefetch> pendingPrefetches) {
        drainPendingPrefetches(pendingPrefetches, Integer.MIN_VALUE);
    }

    static void drainPendingPrefetches(ArrayDeque<PendingPrefetch> pendingPrefetches, int keepOrdinal) {
        Throwable firstReleaseFailure = drainPendingPrefetchQueue(pendingPrefetches, null, keepOrdinal);
        rethrowCleanupFailure(firstReleaseFailure);
    }

    private static void drainPendingPrefetches(
        ArrayDeque<PendingPrefetch> stagedPrefetches,
        ArrayDeque<PendingPrefetch> remainingPrefetches,
        int keepOrdinal
    ) {
        Throwable firstReleaseFailure = drainPendingPrefetchQueue(stagedPrefetches, null, keepOrdinal);
        firstReleaseFailure = drainPendingPrefetchQueue(remainingPrefetches, firstReleaseFailure, keepOrdinal);
        rethrowCleanupFailure(firstReleaseFailure);
    }

    private static Throwable drainPendingPrefetchQueue(
        ArrayDeque<PendingPrefetch> pendingPrefetches,
        Throwable firstReleaseFailure,
        int keepOrdinal
    ) {
        while (pendingPrefetches.isEmpty() == false) {
            PendingPrefetch entry = pendingPrefetches.pollFirst();
            ColumnChunkPrefetcher.PrefetchedChunks chunks;
            try {
                chunks = entry.future().join();
            } catch (CompletionException e) {
                Throwable failure = e.getCause() == null ? e : e.getCause();
                logger.debug(
                    () -> Strings.format("Speculative prefetch for row group [%d] failed while draining", entry.ordinal()),
                    failure
                );
                if (failure instanceof Error) {
                    firstReleaseFailure = collectCleanupFailure(firstReleaseFailure, failure);
                }
                entry.dropHold();
                entry.finishLeaseUnless(keepOrdinal);
                continue;
            } catch (CancellationException e) {
                logger.debug(
                    () -> Strings.format("Speculative prefetch for row group [%d] was cancelled while draining", entry.ordinal()),
                    e
                );
                entry.dropHold();
                entry.finishLeaseUnless(keepOrdinal);
                continue;
            }
            try {
                chunks.release().close();
            } catch (Throwable t) {
                firstReleaseFailure = collectCleanupFailure(firstReleaseFailure, t);
            } finally {
                entry.dropHold();
                entry.finishLeaseUnless(keepOrdinal);
            }
        }
        return firstReleaseFailure;
    }

    private static Throwable collectCleanupFailure(Throwable firstCleanupFailure, Throwable cleanupFailure) {
        if (firstCleanupFailure == null) {
            return cleanupFailure;
        }
        if (firstCleanupFailure != cleanupFailure) {
            firstCleanupFailure.addSuppressed(cleanupFailure);
        }
        return firstCleanupFailure;
    }

    private static void rethrowCleanupFailure(Throwable cleanupFailure) {
        if (cleanupFailure instanceof Error error) {
            throw error;
        }
        if (cleanupFailure instanceof RuntimeException runtimeException) {
            throw runtimeException;
        }
        if (cleanupFailure != null) {
            throw new ElasticsearchException(cleanupFailure);
        }
    }

    /**
     * Frees the breaker-accounted heap buffers holding the chunks currently in use by the row
     * group. Called when those chunks are about to be replaced (next advance) or dropped (close).
     * Closing the releasable releases the {@code DirectReadBuffer} charge. Idempotent.
     * Does not finish {@link #heldLease}: phase 2 reuses the same lease after a mid-group
     * phase-1 release.
     */
    private void releaseCurrentReservation() {
        if (currentChunksReleasable != null) {
            Releasable r = currentChunksReleasable;
            currentChunksReleasable = null;
            try {
                r.close();
            } catch (RuntimeException e) {
                logger.warn("Failed to release prefetched chunks for row group [{}] in [{}]", rowGroupOrdinal, fileLocation, e);
            }
        }
    }

    /**
     * Drops the current group's buffers and finishes the lease that actually ended. Used when
     * rolling to the next group or releasing held I/O, not when phase-1 bytes are freed mid-group.
     */
    private void finishRemainingLeases() {
        if (rowGroupLeases == null) {
            return;
        }
        ParquetIoWatermark watermark = formatReader.ioWatermark();
        for (RowGroupIo lease : rowGroupLeases) {
            if (lease != null && lease.isFinished() == false) {
                lease.finish();
                if (watermark != null) {
                    watermark.clearOwner(lease);
                }
            }
        }
    }

    private void releaseHeldGroup() {
        RowGroupIo done = heldLease;
        heldLease = null;
        releaseCurrentReservation();
        dropCurrentGroupHold();
        if (done != null) {
            done.finish();
            ParquetIoWatermark watermark = formatReader.ioWatermark();
            if (watermark != null) {
                watermark.clearOwner(done);
            }
        }
    }

    private void adoptGroupHold(@Nullable ParquetIoWatermark.AdmitHold hold, @Nullable ParquetIoWatermark watermark, long decodeBytes) {
        dropCurrentGroupHold();
        currentGroupHold = hold;
        currentGroupReservation = hold == null ? 0L : hold.bytes();
        currentDecodeBudget = ParquetDecodeBudget.tracking(watermark, decodeBytes);
    }

    private void adoptDecodeBudget(@Nullable ParquetIoWatermark watermark, long decodeBytes) {
        dropCurrentDecodeBudget();
        currentDecodeBudget = ParquetDecodeBudget.tracking(watermark, decodeBytes);
    }

    private void retargetGroupHold(long target) {
        assert currentGroupReservation <= 0L || target <= currentGroupReservation
            : "phase-2 retarget " + target + " exceeds admitted reservation " + currentGroupReservation;
        if (currentGroupHold != null) {
            currentGroupHold.retarget(target);
        }
    }

    private void dropCurrentDecodeBudget() {
        ParquetDecodeBudget budget = currentDecodeBudget;
        currentDecodeBudget = null;
        if (budget != null) {
            budget.close();
        }
    }

    private void dropCurrentGroupHold() {
        dropCurrentDecodeBudget();
        ParquetIoWatermark.AdmitHold hold = currentGroupHold;
        currentGroupHold = null;
        currentGroupReservation = 0L;
        if (hold != null) {
            hold.drop();
        }
    }

    /**
     * Ticket sizes for one row group. {@code reservation} is {@code max(phase1, phase2)} so
     * phase 2 never takes a second ticket. Decode is folded into each phase input (#161464).
     * {@code queueBytes} is I/O-only ({@code max} of the two phase I/O sizes) for the
     * per-iterator look-ahead cap.
     */
    private record GroupAdmitBytes(long reservation, long queueBytes) {
        static GroupAdmitBytes of(long phase1, long phase2, long queueBytes) {
            return new GroupAdmitBytes(Math.max(phase1, phase2), queueBytes);
        }
    }

    private GroupAdmitBytes groupAdmitBytes(long phase1Io, long phase1Decode, BlockMetaData block, boolean twoPhase) {
        long phase1 = ParquetDecodeWorkingSet.admitTotal(phase1Io, phase1Decode);
        if (twoPhase == false) {
            return GroupAdmitBytes.of(phase1, 0L, phase1Io);
        }
        long phase2Io = phaseIoBytes(block, projectionOnlyColumnPaths, null);
        return GroupAdmitBytes.of(phase1, phaseAdmitBytes(block, projectionOnlyColumnPaths), Math.max(phase1Io, phase2Io));
    }

    private long phaseAdmitBytes(BlockMetaData block, Set<String> columns) {
        return ParquetDecodeWorkingSet.admitTotal(
            phaseIoBytes(block, columns, null),
            ParquetDecodeWorkingSet.estimateBytesForPaths(block, exactPathsFor(columns))
        );
    }

    private long phaseIoBytes(BlockMetaData block, Set<String> columns, @Nullable RowRanges rowRanges) {
        Set<ColumnPath> exactColumns = exactPathsFor(columns);
        return rowRanges != null
            ? ColumnChunkPrefetcher.computePrefetchBytes(
                ColumnChunkPrefetcher.computeFilteredPageRangesForPaths(
                    block,
                    rowRanges,
                    preloadedMetadata,
                    rowGroupOrdinal,
                    exactColumns,
                    block.getRowCount()
                )
            )
            : ColumnChunkPrefetcher.computePrefetchBytesForPaths(block, exactColumns);
    }

    private ParquetDecodeBudget decodeBudgetOrNoop() {
        return currentDecodeBudget == null ? ParquetDecodeBudget.NOOP : currentDecodeBudget;
    }

    private RowGroupIo leaseFor(int ordinal) {
        if (rowGroupLeases == null) {
            rowGroupLeases = new RowGroupIo[reader.getRowGroups().size()];
        }
        RowGroupIo lease = rowGroupLeases[ordinal];
        if (lease == null || lease.isFinished()) {
            lease = new RowGroupIo();
            rowGroupLeases[ordinal] = lease;
            if (storageObject != null) {
                storageObject.bindRowGroup(lease);
            }
            adapter.bindRowGroup(lease);
        }
        return lease;
    }

    @Override
    public Page next() {
        // Drain any already-decoded batch without re-reading noFurtherCandidates. After
        // advanceRowGroup() a new two-phase group may still have leading empty batches, so a true
        // hasNext() is not enough to emit: loop until hasBufferedRows() or the iterator is done.
        while (hasBufferedRows() == false) {
            if (hasNext() == false) {
                throw new NoSuchElementException("Parquet iterator exhausted");
            }
        }
        return emitReadyPage();
    }

    /** The read block of each output slot, {@code null} when they are the same. */
    @Nullable
    private int[] outputBlocks;

    void setOutputBlocks(int[] outputBlocks) {
        this.outputBlocks = outputBlocks;
    }

    private Page emitReadyPage() {
        Page page = emitReadyPageUnprojected();
        return outputBlocks == null ? page : ParquetFormatReader.projectPage(page, outputBlocks);
    }

    private Page emitReadyPageUnprojected() {
        if (twoPhase != null) {
            // Captured before nextTwoPhaseBatch decrements rowsRemainingInGroup: the in-block index
            // of the first source row this batch is about to emit. Same shape as the standard /
            // late-mat paths, just computed in the two-phase branch where the source-row delta is
            // queried from {@link TwoPhaseRowGroup#currentSourceRows} rather than {@link #batchSize}.
            int firstRowOfBatchInRG = (int) (reader.getRowGroups().get(rowGroupOrdinal).getRowCount() - rowsRemainingInGroup);
            return nextTwoPhaseBatch(firstRowOfBatchInRG);
        }
        boolean useLateMaterialization = lateMaterialization && currentRowGroupTriviallyPasses == false;
        // rowBudget bounds OUTPUT rows, not input rows. Only cap the input batch when input maps
        // strictly 1:1 to output (unfiltered, non-expanding AS_READ without skip_row). Filtered,
        // staged, fallible-cast, skip_row, and list-expanding scans decode full batchSize batches
        // and enforce the LIMIT error boundary by source row position after the batch.
        boolean exactInputOutput = useLateMaterialization == false && rowDropHelper == null && emitter == RowEmitter.AS_READ;
        boolean capInput = exactInputOutput || capInputForStrictListCast;
        int effectiveBatch = capInput && rowBudget != FormatReader.NO_LIMIT ? Math.min(batchSize, rowBudget) : batchSize;
        int rowsToRead = groupRows.nextBatch(effectiveBatch, rowsRemainingInGroup);
        // Captured before the row counts are subtracted: the in-block index of the first row this
        // batch is about to emit. The row-position injector uses it to compute file-global ids.
        // A row group whose every page is needed is read from its first row, but a limit can cut its end off.
        long rowsInGroup = emitter.needsEveryPage() ? currentGroupRowsForBudget : reader.getRowGroups().get(rowGroupOrdinal).getRowCount();
        int firstRowOfBatchInRG = sparseRows != null ? (int) sparseCursor : (int) (rowsInGroup - rowsRemainingInGroup);

        lastBatchTruncatedProjection = false;
        if (deferredStrictErrors != null) {
            deferredStrictErrors.beginBatch(rowsToRead);
        }
        RowEmitter.Emitted emitted;
        if (groupRows.continuesLastRow()) {
            emitted = groupRows.restOfLastRow();
        } else if (useLateMaterialization) {
            emitted = nextWithLateMaterialization(rowsToRead, firstRowOfBatchInRG);
        } else {
            emitted = nextStandard(rowsToRead, firstRowOfBatchInRG);
        }
        Page result = emitted.page();
        if (deferredStrictErrors != null && deferredStrictErrors.hasFailure()) {
            int boundary = emitted.boundarySourceRow();
            if (boundary < 0 || deferredStrictErrors.minFailedSourcePos() <= boundary) {
                result.releaseBlocks();
                throw deferredStrictErrors.firstError();
            }
        }
        int chargeRows = emitted.rows();
        int chargeErrors = emitted.errors();
        if (emitted.boundarySourceRow() >= 0 && rowDropHelper != null) {
            int boundary = emitted.boundarySourceRow();
            chargeRows = boundary + 1;
            if (rowDropHelper.hasFailures()) {
                int droppedAfterBoundary = rowDropHelper.failedCount() - failedCountUpTo(rowDropHelper, boundary);
                chargeErrors = emitted.errors() - droppedAfterBoundary;
            }
        }
        try {
            listCorruptionHandler.completeBatch(chargeRows, chargeErrors);
        } catch (RuntimeException e) {
            result.releaseBlocks();
            throw e;
        }

        pageBatchIndexInRowGroup++;
        rowsRemainingInGroup -= rowsToRead;
        if (rowsRemainingInGroup == 0 && validateListExhaustion && lastBatchTruncatedProjection == false) {
            try {
                validateListColumnsExhausted();
            } catch (RuntimeException e) {
                result.releaseBlocks();
                throw e;
            }
        }
        if (rowBudget != FormatReader.NO_LIMIT) {
            int positionCount = result.getPositionCount();
            if (positionCount > rowBudget) {
                Page truncated;
                try {
                    truncated = result.slice(0, rowBudget);
                } finally {
                    result.releaseBlocks();
                }
                result = truncated;
                rowBudget = 0;
            } else {
                // Decrement by emitted (post-filter/post-drop) rows so eliminated rows don't eat
                // from the LIMIT budget — downstream sees only surviving rows.
                rowBudget -= positionCount;
            }
        }
        if (counters != null) {
            counters.addRowsEmitted(result.getPositionCount());
        }
        return result;
    }

    /** Both paths open the batch with beginBatch, so the count is this batch's. */
    private int failedRows() {
        return rowDropHelper != null ? rowDropHelper.failedCount() : 0;
    }

    /**
     * Emits the next batch under two-phase decoding. The predicate columns for the batch were
     * already decoded and compacted in {@link #prepareTwoPhaseRowGroup}; this method only has
     * to fetch the corresponding projection-column slice from the (already in-memory) projection
     * store and combine the two halves into a {@link Page}.
     *
     * <p>The row budget is enforced on emitted (post-filter) rows since downstream operators
     * see survivor counts and that's what {@code rowBudget} is meant to limit. We respect both
     * the budget and the survivor count of the current batch by emitting the smaller of the
     * two as the first row range; if a partial slice is needed, the remainder of this batch's
     * survivors is dropped (its predicate blocks are released so we don't leak).
     */
    private Page nextTwoPhaseBatch(int firstRowOfBatchInRG) {
        TwoPhaseRowGroup state = twoPhase;
        // hasBufferedRows() drains any leading fully-filtered batches before next() emits, so the
        // current cursor must point at a batch with at least one survivor by the time we get
        // here. An assertion guards against an unexpected entry from a buggy next/hasNext path.
        assert state.hasMoreBatches() && state.currentSurvivorCount() > 0
            : "nextTwoPhaseBatch invoked on empty/missing batch (hasBufferedRows should have advanced or next returned false)";
        int sourceRows = state.currentSourceRows();
        int survivorCount = state.currentSurvivorCount();
        int[] survivorPositions = state.currentSurvivorPositions();
        // Allocate the output array before detaching predicateBlocks from state so an OOM here
        // leaves the iterator state owning the batch for close().
        Block[] blocks = new Block[attributes.size()];
        Block[] predicateBlocks = state.takeCurrentPredicateBlocks();

        // Ownership invariant for the rest of this method: every predicate Block lives in EXACTLY
        // one of {predicateBlocks[col], blocks[col]} at any moment. We enforce this by nulling
        // predicateBlocks[col] the instant we hand the reference off to blocks[col], so the catch
        // below never double-closes a transferred Block. readColumnBlockNoCleanup leaves cleanup
        // entirely to the outer catch (the sole owner of both arrays).
        //
        // The earlier implementation copied the reference into blocks[col] and only nulled
        // predicateBlocks[col] after the loop completed successfully. A mid-loop exception (e.g.
        // CircuitBreakingException from a projection allocation) then triggered a double-release
        // when the catch closed both arrays — observed as the production crash on q23 with a
        // selective LIKE filter.
        int emitCount = survivorCount;
        boolean budgetExhaustsBatch = false;
        Page page;
        try {
            // Apply the row budget to survivor count: if the budget is smaller than the number of
            // surviving rows in this batch, truncate predicate and projection blocks to the first
            // {@code rowBudget} survivors and mark the iterator as exhausted after emission. We
            // re-slice predicate blocks via {@link #sliceBlockHead} (cheap because they're already
            // compacted) and pass {@code emitCount} to the projection read so it doesn't decode
            // beyond the budget either. This must run inside the try so that a mid-iteration
            // sliceBlockHead failure leaves cleanup to the catch rather than leaking the partially
            // re-sliced predicate array.
            if (rowBudget != FormatReader.NO_LIMIT && rowBudget < emitCount) {
                int newCount = rowBudget;
                int[] truncated;
                if (survivorPositions != null) {
                    truncated = Arrays.copyOf(survivorPositions, newCount);
                } else {
                    // All rows in this batch survived; the projection reader will read sourceRows
                    // and we'll filter to the first newCount via a synthesized positions array.
                    truncated = UninitializedArrays.newIntArray(newCount);
                    for (int i = 0; i < newCount; i++) {
                        truncated[i] = i;
                    }
                }
                survivorPositions = truncated;
                // sliceBlockHead now closes source on failure. Null the slot first so the outer
                // catch cannot double-close a block that sliceBlockHead already released.
                for (int col = 0; col < columnInfos.length; col++) {
                    if (isPredicateColumn[col] && predicateBlocks[col] != null) {
                        Block source = predicateBlocks[col];
                        predicateBlocks[col] = null;
                        predicateBlocks[col] = sliceBlockHead(source, newCount);
                    }
                }
                emitCount = newCount;
                budgetExhaustsBatch = true;
            }

            for (int col = 0; col < columnInfos.length; col++) {
                if (isPredicateColumn[col]) {
                    // Transfer ownership: hand the reference to blocks[] and clear the
                    // predicateBlocks[] slot so the catch closes each Block at most once.
                    blocks[col] = predicateBlocks[col];
                    predicateBlocks[col] = null;
                    continue;
                }
                ColumnInfo info = columnInfos[col];
                if (info != null && info.isRowPosition()) {
                    // survivorPositions is null when every source row survived (and the budget did
                    // not truncate); the contiguous run is already aligned with firstRowOfBatchInRG.
                    // Otherwise survivorPositions indexes into the source batch in survivor order
                    // and may have been head-truncated by the row budget — either form yields the
                    // emitCount file-global ids the projection blocks correspond to one-to-one.
                    blocks[col] = buildRowPositionBlock(firstRowOfBatchInRG, emitCount, survivorPositions);
                    continue;
                }
                if (info == null) {
                    blocks[col] = blockFactory.newConstantNullBlock(emitCount);
                    continue;
                }
                if (survivorCount == 0) {
                    // Should not happen — TwoPhaseRowGroup never queues a fully-empty batch
                    // (those are dropped before reaching here). Defensive null block.
                    blocks[col] = blockFactory.newConstantNullBlock(0);
                    continue;
                }
                if (survivorPositions == null) {
                    // All sourceRows survived this batch. Use the no-cleanup variant: our catch
                    // owns both blocks[] and predicateBlocks[], and letting the helper close
                    // blocks here would double-close every previously-assigned slot (including
                    // transferred predicate Blocks) — that's the production crash signature.
                    Block fullBlock = readColumnBlockNoCleanup(col, info, sourceRows);
                    if (budgetExhaustsBatch) {
                        blocks[col] = sliceBlockHead(fullBlock, emitCount);
                    } else {
                        blocks[col] = fullBlock;
                    }
                } else if (pageColumnReaders != null && pageColumnReaders[col] != null) {
                    blocks[col] = pageColumnReaders[col].readSurvivors(sourceRows, blockFactory, survivorPositions, emitCount);
                    if (pageColumnReaders[col].lastReadWasBulk()) {
                        bulkDecodedColumns++;
                    }
                } else if (listColumnReaders != null && listColumnReaders[col] != null) {
                    blocks[col] = readListColumnSurvivorsNoCleanup(col, info, sourceRows, survivorPositions, emitCount);
                } else {
                    Block fullBlock = readColumnBlockNoCleanup(col, info, sourceRows);
                    blocks[col] = filterBlockClosingOnFailure(fullBlock, survivorPositions, emitCount);
                }
            }
            page = new Page(blocks);
        } catch (CircuitBreakingException | Error e) {
            // Invariant: blocks[] and predicateBlocks[] hold disjoint references at every point
            // in the loop above (eager null-on-transfer for predicate slots; readColumnBlockNoCleanup
            // for projection slots leaves blocks[] alone on failure). Closing both arrays here
            // therefore releases each Block exactly once. Surface breaker exceptions and Errors
            // unwrapped so upstream handlers classify them correctly.
            ParquetReadFailures.closePreservingCause(e, blocks);
            ParquetReadFailures.closePreservingCause(e, predicateBlocks);
            throw e;
        } catch (RuntimeException e) {
            ParquetReadFailures.closePreservingCause(e, blocks);
            ParquetReadFailures.closePreservingCause(e, predicateBlocks);
            throw ParquetReadFailures.wrap(
                e,
                "Failed to emit two-phase Page at row group ["
                    + (rowGroupOrdinal + 1)
                    + "] batch ["
                    + state.nextBatchIndex()
                    + "] in file ["
                    + fileLocation
                    + "]"
            );
        }

        pageBatchIndexInRowGroup++;
        rowsRemainingInGroup -= sourceRows;
        if (rowBudget != FormatReader.NO_LIMIT) {
            rowBudget -= emitCount;
        }
        if (budgetExhaustsBatch) {
            // Drop any remaining batches in this row group; the budget will short-circuit hasNext.
            // Their predicate blocks will be closed via closeTwoPhaseState on next advanceRowGroup
            // or close().
            rowsRemainingInGroup = 0;
        }
        if (counters != null) {
            counters.addRowsEmitted(emitCount);
        }
        return page;
    }

    /**
     * Advances every active projection {@link PageColumnReader} by {@code rows} source positions
     * without producing blocks, so the readers stay aligned with the consumer's expected row
     * coordinate after we discarded a fully-filtered batch.
     */
    private void advanceProjectionReadersBy(int rows) {
        if (rows <= 0 || pageColumnReaders == null) {
            return;
        }
        for (int col = 0; col < columnInfos.length; col++) {
            if (isPredicateColumn[col]) {
                continue;
            }
            if (pageColumnReaders[col] != null) {
                pageColumnReaders[col].skipRows(rows);
            }
        }
    }

    private Block sliceBlockHead(Block source, int newCount) {
        if (newCount == source.getPositionCount()) {
            return source;
        }
        int[] head;
        try {
            head = UninitializedArrays.newIntArray(newCount);
        } catch (RuntimeException | Error e) {
            ParquetReadFailures.closePreservingCause(e, source);
            throw e;
        }
        for (int i = 0; i < newCount; i++) {
            head[i] = i;
        }
        return filterBlockClosingOnFailure(source, head, newCount);
    }

    /**
     * Calls {@link PageColumnReader#filterAndRelease} and, on any {@link RuntimeException} or
     * {@link Error} during filtering, closes {@code source} before rethrowing; on a failure while
     * closing {@code source}, releases any allocated replacement without double-closing
     * {@code source}. Use only when {@code source} is a local variable not yet stored in a
     * {@code blocks[]} array that an outer catch can clean up; leave in-array sources owned by
     * their array.
     */
    private Block filterBlockClosingOnFailure(Block source, int[] positions, int count) {
        return PageColumnReader.filterAndRelease(source, positions, count, blockFactory);
    }

    private void closeTwoPhaseState() {
        if (twoPhase != null) {
            twoPhase.close();
            twoPhase = null;
        }
    }

    private static int[] toIntArray(List<Integer> values) {
        int[] out = UninitializedArrays.newIntArray(values.size());
        for (int i = 0; i < values.size(); i++) {
            out[i] = values.get(i);
        }
        return out;
    }

    private RowEmitter.Emitted nextStandard(int rowsToRead, int firstRowOfBatchInRG) {
        Block[] blocks = new Block[attributes.size()];
        int producedRows = -1;
        if (rowDropHelper != null) {
            rowDropHelper.beginBatch(rowsToRead);
        }
        int[] positions = null;
        int sourceRows = rowsToRead;
        if (sparseRows != null && rowsToRead > 0) {
            assert deferredStrictErrors == null : "deferred strict errors take source rows, not batch positions";
            positions = sparseRows.positionsFrom(firstRowOfBatchInRG, rowsToRead);
            sourceRows = positions[rowsToRead - 1] + 1;
        }
        try {
            for (int col = 0; col < columnInfos.length; col++) {
                ColumnInfo info = columnInfos[col];
                if (info == null) {
                    continue;
                }
                if (info.isRowPosition()) {
                    // Standard path: every row read is emitted, at the selected positions under sparse rows.
                    blocks[col] = buildRowPositionBlock(firstRowOfBatchInRG, rowsToRead, positions);
                    if (producedRows < 0) {
                        producedRows = rowsToRead;
                    }
                    continue;
                }
                try {
                    if (positions != null && pageColumnReaders[col] != null) {
                        assert recordsDictionaryIds[col] == false : "a sparse read records no dictionary ids";
                        blocks[col] = pageColumnReaders[col].readSurvivors(sourceRows, blockFactory, positions, rowsToRead);
                    } else {
                        // List columns are synchronized on the store's row indexes: they read only the selected rows.
                        blocks[col] = readColumnBlock(col, info, rowsToRead);
                    }
                    if (producedRows < 0) {
                        producedRows = blocks[col].getPositionCount();
                    }
                } catch (CircuitBreakingException e) {
                    // Let breaker exceptions flow through unwrapped: callers (and tests) match
                    // on the exact type to distinguish memory-pressure failures from data errors.
                    throw e;
                } catch (Exception e) {
                    throw wrapColumnReadException(col, e);
                }
            }
            if (producedRows < 0) {
                producedRows = rowsToRead;
            }
            sparseCursor += sourceRows;
            int[] keptRows = null;
            if (rowDropHelper != null && rowDropHelper.hasFailures()) {
                // Compact all blocks to exclude failed rows. filterBlocks closes each original
                // block and replaces it with a filtered copy (or a 0-position constant-null
                // block when all rows fail). The _rowPosition block, if present, is filtered
                // together with the data blocks: failed rows disappear from all columns at once.
                // Derived from producedRows, not rowsToRead: the two agree today (rowsRemainingInGroup
                // already counts only the rows column-index RowRanges selected), but producedRows is
                // what the blocks above actually carry, and it is what the null-fill below must match.
                blocks = rowDropHelper.filterBlocks(blocks, blockFactory);
                producedRows -= rowDropHelper.failedCount();
                keptRows = emitter.needsKeptRows() ? rowDropHelper.survivorPositions() : null;
            }
            for (int col = 0; col < columnInfos.length; col++) {
                if (blocks[col] == null) {
                    blocks[col] = blockFactory.newConstantNullBlock(producedRows);
                }
            }
            RowEmitter.Emitted emitted = groupRows.emit(
                blocks,
                new RowEmitter.ReadRows(rowsToRead, keptRows, producedRows, failedRows()),
                rowBudget
            );
            if (rowDropHelper != null
                && rowDropHelper.hasFailures()
                && emitter == RowEmitter.AS_READ
                && rowBudget != FormatReader.NO_LIMIT
                && producedRows >= rowBudget) {
                int boundary = -1;
                int seen = 0;
                for (int i = 0; i < rowsToRead; i++) {
                    if (rowDropHelper.isFailed(i) == false && ++seen == rowBudget) {
                        boundary = i;
                        break;
                    }
                }
                return new RowEmitter.Emitted(emitted.page(), emitted.rows(), emitted.errors(), boundary);
            }
            return emitted;
        } catch (CircuitBreakingException | Error e) {
            ParquetReadFailures.closePreservingCause(e, blocks);
            throw e;
        } catch (Exception e) {
            ParquetReadFailures.closePreservingCause(e, blocks);
            throw ParquetReadFailures.wrap(
                e,
                "Failed to create Page batch at row group ["
                    + (rowGroupOrdinal + 1)
                    + "] page batch ["
                    + pageBatchIndexInRowGroup
                    + "] in file ["
                    + fileLocation
                    + "]"
            );
        }
    }

    private RowEmitter.Emitted nextWithLateMaterialization(int rowsToRead, int firstRowOfBatchInRG) {
        Block[] blocks = new Block[attributes.size()];
        if (rowDropHelper != null) {
            // Unconditional: emitReadyPage charges failedCount() for every batch, so a stale one must not survive.
            rowDropHelper.beginBatch(rowsToRead);
        }
        try {
            final int survivorCount;
            final int emitCount;
            final boolean capByBudget;
            final int[] positions;
            if (stagedPredicateEval) {
                // Phases 1 & 2 (staged): decode and evaluate per stage, narrowing survivors before
                // decoding deferred cast predicate columns.
                StagedPredicateResult result = evaluateStagedPredicates(blocks, rowsToRead, dictionaryBitmapsForCurrentRowGroup());
                survivorCount = result.finalCount();
                positions = result.finalPositions();
                rowsEliminatedByLateMaterialization += (rowsToRead - survivorCount);
                capByBudget = emitter == RowEmitter.AS_READ
                    && rowBudget != FormatReader.NO_LIMIT
                    && rowBudget > 0
                    && rowBudget <= survivorCount;
                emitCount = capByBudget ? rowBudget : survivorCount;
                if (capByBudget) {
                    for (int col = 0; col < columnInfos.length; col++) {
                        if (isPredicateColumn[col] && blocks[col] != null) {
                            Block source = blocks[col];
                            blocks[col] = null;
                            blocks[col] = sliceBlockHead(source, emitCount);
                        }
                    }
                }
            } else {
                // Phase 1: decode predicate columns
                Map<String, Block> predicateBlockMap = new HashMap<>();
                for (int col = 0; col < columnInfos.length; col++) {
                    if (isPredicateColumn[col]) {
                        ColumnInfo info = columnInfos[col];
                        if (info == null) {
                            blocks[col] = blockFactory.newConstantNullBlock(rowsToRead);
                        } else {
                            blocks[col] = readColumnBlockNoCleanup(col, info, rowsToRead);
                        }
                        predicateBlockMap.put(attributes.get(col).name(), blocks[col]);
                    }
                }
                // _rowPosition is never a predicate column (the optimizer never references it from a
                // pushed expression) so it's always handled below in Phase 3, where the survivor mask
                // is already known and the values can be filled in survivor order.

                // Phase 2: evaluate filter
                WordMask mask = excludeDeferredCastFailures(
                    excludeFailedRows(
                        pushedExpressions.evaluateFilter(
                            predicateBlockMap,
                            rowsToRead,
                            survivorMask,
                            dictionaryBitmapsForCurrentRowGroup(),
                            pushedPredicateWarningSink
                        ),
                        rowsToRead
                    ),
                    null,
                    rowsToRead
                );

                int count = rowsToRead;
                int[] pos = null;
                if (mask != null) {
                    count = mask.popCount();
                    rowsEliminatedByLateMaterialization += (rowsToRead - count);
                    if (count < rowsToRead) {
                        pos = mask.survivingPositions();
                    }
                }
                survivorCount = count;
                positions = pos;
                capByBudget = emitter == RowEmitter.AS_READ
                    && rowBudget != FormatReader.NO_LIMIT
                    && rowBudget > 0
                    && rowBudget <= survivorCount;
                emitCount = capByBudget ? rowBudget : survivorCount;
                if (pos != null) {
                    // Compact predicate blocks once directly to emitCount.
                    for (int col = 0; col < columnInfos.length; col++) {
                        Block source = blocks[col];
                        if (isPredicateColumn[col] && source != null) {
                            Block filtered = PageColumnReader.filterBlockKeepSource(source, pos, emitCount, blockFactory);
                            if (filtered != source) {
                                blocks[col] = filtered;
                                source.close();
                            }
                        }
                    }
                } else if (capByBudget) {
                    for (int col = 0; col < columnInfos.length; col++) {
                        if (isPredicateColumn[col] && blocks[col] != null) {
                            Block source = blocks[col];
                            blocks[col] = null;
                            blocks[col] = sliceBlockHead(source, emitCount);
                        }
                    }
                }
            }

            lastBatchTruncatedProjection = capByBudget;
            // When rowBudget caps a dense batch, projection readers only need to decode through
            // the last emitted survivor; rowBudget hits 0 immediately after this page, stopping the scan.
            final int projRows = capByBudget ? (positions == null ? emitCount : positions[emitCount - 1] + 1) : rowsToRead;

            // Phase 3: decode projection-only columns
            for (int col = 0; col < columnInfos.length; col++) {
                if (isPredicateColumn[col]) {
                    continue;
                }
                ColumnInfo info = columnInfos[col];
                if (info != null && info.isRowPosition()) {
                    // positions[] is null when every source row survives — the injector uses the
                    // contiguous run; otherwise it's the compacted survivor index list and the
                    // injector emits in survivor order (matching the other projection blocks).
                    blocks[col] = buildRowPositionBlock(firstRowOfBatchInRG, emitCount, positions);
                    continue;
                }
                if (info == null) {
                    blocks[col] = blockFactory.newConstantNullBlock(emitCount);
                } else if (emitCount == 0) {
                    if (pageColumnReaders != null && pageColumnReaders[col] != null) {
                        pageColumnReaders[col].skipRows(rowsToRead);
                    } else if (columnReaders != null && columnReaders[col] != null) {
                        if (listColumnReaders != null && listColumnReaders[col] != null) {
                            ParquetColumnDecoding.skipListValues(listColumnReaders[col], rowsToRead);
                        } else {
                            ParquetColumnDecoding.skipValues(columnReaders[col], rowsToRead);
                        }
                    }
                    blocks[col] = blockFactory.newConstantNullBlock(0);
                } else if (positions == null) {
                    blocks[col] = readColumnBlockNoCleanup(col, info, projRows);
                } else if (pageColumnReaders != null && pageColumnReaders[col] != null) {
                    blocks[col] = pageColumnReaders[col].readBatchFiltered(projRows, blockFactory, positions, emitCount);
                } else if (listColumnReaders != null && listColumnReaders[col] != null) {
                    blocks[col] = readListColumnSurvivorsNoCleanup(col, info, projRows, positions, emitCount);
                } else {
                    Block fullBlock = readColumnBlockNoCleanup(col, info, projRows);
                    blocks[col] = filterBlockClosingOnFailure(fullBlock, positions, emitCount);
                }
            }

            // Fill any remaining null slots
            for (int col = 0; col < columnInfos.length; col++) {
                if (blocks[col] == null) {
                    blocks[col] = blockFactory.newConstantNullBlock(emitCount);
                }
            }

            return groupRows.emit(blocks, new RowEmitter.ReadRows(rowsToRead, positions, emitCount, failedRows()), rowBudget);
        } catch (CircuitBreakingException | Error e) {
            ParquetReadFailures.closePreservingCause(e, blocks);
            throw e;
        } catch (Exception e) {
            ParquetReadFailures.closePreservingCause(e, blocks);
            throw ParquetReadFailures.wrap(
                e,
                "Failed to create late-materialized Page at row group ["
                    + (rowGroupOrdinal + 1)
                    + "] page batch ["
                    + pageBatchIndexInRowGroup
                    + "] in file ["
                    + fileLocation
                    + "]"
            );
        }
    }

    /**
     * Builds the {@code _rowPosition} block for a batch about to be emitted. When
     * {@code positions} is {@code null} the batch is contiguous: its rows start at
     * {@code firstRowOfBatchInRG} within the current row group and run for {@code count} entries.
     * Otherwise {@code positions[0..count)} indexes into the source batch (still based at
     * {@code firstRowOfBatchInRG}); the resulting file-global indexes follow whichever order the
     * caller arranged the survivors in.
     * <p>
     * Values are emitted pre-encoded with the registry-assigned extractor id installed via
     * {@link #setExtractorId(int)} — i.e. the returned block's values are
     * {@code (id << 48) | fileGlobalRowIndex}, ready for downstream operators to decode against
     * the matching {@code SourceExtractors} entry. Encoding here avoids the per-page
     * block-rebuild that a wrapping iterator would have to do; we already own the {@code long[]}
     * buffer and just OR the high bits in as we fill it. The returned block is a dense
     * {@link Block} backed by a {@link org.elasticsearch.compute.data.LongVector} — never null,
     * never with nulls.
     */
    private Block buildRowPositionBlock(int firstRowOfBatchInRG, int count, int[] positions) {
        assert rowPositionEncodingHighBits != -1L
            : "setExtractorId(int) must be called before _rowPosition is materialised — see ColumnExtractorProducer";
        long base = rowGroupFirstRowGlobal[rowGroupOrdinal] + firstRowOfBatchInRG;
        long encodingHighBits = rowPositionEncodingHighBits;
        long[] values = new long[count];
        if (positions == null) {
            for (int i = 0; i < count; i++) {
                values[i] = encodingHighBits | (base + i);
            }
        } else {
            for (int i = 0; i < count; i++) {
                values[i] = encodingHighBits | (base + positions[i]);
            }
        }
        return blockFactory.newLongArrayVector(values, count).asBlock();
    }

    /**
     * Reads one column block with exception attribution but without any cleanup of sibling blocks.
     * Every call site that builds a {@code blocks[]} (or {@code predicateBlocks[]}) array in a
     * loop must use this helper rather than closing the array on failure itself, because the outer
     * {@code catch} is the sole owner of that array: a helper that also closes it would
     * double-close every slot populated by previous loop iterations (including transferred predicate
     * slots), triggering {@code IllegalStateException: can't release already released object} that
     * masks the original circuit-breaker exception and leaks block memory.
     */
    private Block readColumnBlockNoCleanup(int colIndex, ColumnInfo info, int rowsToRead) {
        try {
            return readColumnBlock(colIndex, info, rowsToRead);
        } catch (CircuitBreakingException e) {
            throw e;
        } catch (Exception e) {
            throw wrapColumnReadException(colIndex, e);
        }
    }

    private RuntimeException wrapColumnReadException(int colIndex, Exception e) {
        DatasetField attr = attributes.get(colIndex);
        return ParquetReadFailures.wrap(
            e,
            "Failed to read Parquet column ["
                + attr.name()
                + "] (type "
                + attr.dataType()
                + ") at row group ["
                + (rowGroupOrdinal + 1)
                + "] page batch ["
                + pageBatchIndexInRowGroup
                + "] in file ["
                + fileLocation
                + "]"
        );
    }

    private Block readColumnBlock(int colIndex, ColumnInfo info, int rowsToRead) {
        if (pageColumnReaders != null && pageColumnReaders[colIndex] != null) {
            // PageColumnReader handles maxDefLevel > 1 for nested-flat STRUCT leaves (e.g.
            // `event.action`). maxRepLevel must stay 0 because LIST<STRUCT> is intentionally
            // unsupported. Enforce the invariant
            // with a hard throw rather than an assertion so it survives production builds where
            // assertions are disabled — a LIST<STRUCT> leaf reaching this branch would otherwise
            // silently emit wrong data.
            if (info.maxRepLevel() != 0) {
                throw new IllegalStateException("PageColumnReader path expects maxRepLevel == 0 for [" + info + "]");
            }
            Block block = pageColumnReaders[colIndex].readBatch(rowsToRead, blockFactory);
            if (recordsDictionaryIds[colIndex]) {
                dictionaryBitmapsForCurrentRowGroup().putIds(colIndex, pageColumnReaders[colIndex].dictionaryIds(block));
            }
            return block;
        }
        ColumnReader cr = columnReaders != null ? columnReaders[colIndex] : null;
        if (cr == null) {
            return blockFactory.newConstantNullBlock(rowsToRead);
        }
        if (info.maxRepLevel() > 0) {
            return ParquetColumnDecoding.readListColumn(
                listColumnReaders[colIndex],
                info,
                rowsToRead,
                blockFactory,
                attributes.get(colIndex).name(),
                coercionWarnings(),
                listColumnSink,
                warningSink,
                nullListElementWarnings()
            );
        }
        ParquetColumnDecoding.skipValues(cr, rowsToRead);
        return blockFactory.newConstantNullBlock(rowsToRead);
    }

    private Block readListColumnSurvivorsNoCleanup(
        int colIndex,
        ColumnInfo info,
        int rowsToRead,
        int[] survivorPositions,
        int survivorCount
    ) {
        try {
            return ParquetColumnDecoding.readListColumnSurvivors(
                listColumnReaders[colIndex],
                info,
                rowsToRead,
                blockFactory,
                attributes.get(colIndex).name(),
                coercionWarnings(),
                // Survivor coordinates: the helper could not map a failure back, and these columns are infallible.
                null,
                warningSink,
                nullListElementWarnings(),
                survivorPositions,
                survivorCount
            );
        } catch (CircuitBreakingException e) {
            throw e;
        } catch (Exception e) {
            throw wrapColumnReadException(colIndex, e);
        }
    }

    private void validateListColumnsExhausted() {
        if (listColumnReaders == null) {
            return;
        }
        for (ParquetColumnDecoding.ListColumnReader listReader : listColumnReaders) {
            if (listReader != null) {
                listReader.validateExhausted();
            }
        }
    }

    /**
     * Lazily-created sink for per-value declared-coercion failures (capped response Warning
     * headers + nulled cells); shared by every column and row group of this iterator so the cap
     * is per read, not per column chunk. Returns {@code null} under {@code fail_fast} — the
     * strict contract of {@code DeclaredTypeCoercions}, where a {@code null} sink means the
     * failure propagates and the read fails instead of warn+null.
     */
    @Nullable
    private SkipWarnings coercionWarnings() {
        if (errorPolicy.isStrict()) {
            return null;
        }
        if (coercionWarnings == null) {
            String outcome = errorPolicy.mode() == ErrorPolicy.Mode.SKIP_ROW ? "skipping their rows" : "returning null";
            String prefix = "Some values in [" + fileLocation + "] cannot be read as their declared type; ";
            coercionWarnings = new SkipWarnings(prefix + outcome, prefix + SkipWarnings.REMOVED_FROM_MULTI_VALUE_OUTCOME, warningSink);
        }
        return coercionWarnings;
    }

    /**
     * The sink for the notice that a LIST column returned fewer values than the file holds, because its lists carry
     * null elements an ES|QL multivalue cannot represent. Lazily created and shared by every column and row group of
     * this iterator, so {@link SkipWarnings#addOnce} deduplicates one column's notice across every batch of the read.
     * <p>
     * Deliberately NOT policy-gated like {@link #coercionWarnings()}: that gate is correct there because coercion
     * warn+null only <em>happens</em> under a lenient policy, whereas this drop is forced by the Block representation
     * and therefore happens under every {@code error_mode} — including the default {@code fail_fast}. A notice that
     * appeared only under a lenient policy would leave the default configuration silent, which is the bug.
     */
    private SkipWarnings nullListElementWarnings() {
        if (nullListElementWarnings == null) {
            nullListElementWarnings = new SkipWarnings(ParquetColumnDecoding.NULL_LIST_ELEMENTS_SUMMARY, warningSink);
        }
        return nullListElementWarnings;
    }

    @Override
    public ColumnExtractor createColumnExtractor(@Nullable Consumer<String> driverThreadWarningSink) {
        if (rowPositionColumnIndex < 0) {
            throw new IllegalStateException(
                "createColumnExtractor called on iterator without [" + ColumnExtractor.ROW_POSITION_COLUMN + "] in projection"
            );
        }
        // The iterator emits file-global identities, so the extractor sees the full footer
        // regardless of whether this iterator was opened on the full file or on a range. That's
        // the whole point of file-global addressing: any iterator that emits identities and any
        // extractor over the same file agree without coordination.
        // The extractor runs on the driver thread (the eager warningSink relays through the source
        // buffer, which the driver drains before the extractor runs), so it takes the caller's
        // driver-thread sink rather than this iterator's buffered one.
        return new ParquetColumnExtractor(storageObject, formatReader, fullFooter, errorPolicy, driverThreadWarningSink);
    }

    @Override
    public void setExtractorId(int id) {
        if (rowPositionColumnIndex < 0) {
            throw new IllegalStateException(
                "setExtractorId called on iterator without [" + ColumnExtractor.ROW_POSITION_COLUMN + "] in projection"
            );
        }
        if (id < 0) {
            throw new IllegalArgumentException("extractor id [" + id + "] must be non-negative");
        }
        if (rowPositionEncodingHighBits != -1L) {
            throw new IllegalStateException("setExtractorId already called on this iterator");
        }
        // Pre-shift once so the per-row hot loop in buildRowPositionBlock is a single OR. The
        // shift width comes from the SPI ({@link ColumnExtractor#LOCAL_POSITION_BITS}), so this
        // module's only contract with the host plugin is the SPI itself — not the registry impl.
        rowPositionEncodingHighBits = ((long) id) << ColumnExtractor.LOCAL_POSITION_BITS;
    }

    @Override
    public void close() throws IOException {
        closed.set(true);
        ticketAbandoned.set(true);
        pendingTicket = null;
        dropGrantedIo();
        ParquetIoWatermark watermark = formatReader.ioWatermark();
        if (watermark != null) {
            watermark.nodeByteBudget().wakeWaiters();
        }
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> inFlightPhase2 = phase2Future;
        phase2Future = null;
        readinessPhase = ReadinessPhase.DONE;
        signalReady();
        try {
            releasePhase2Future(inFlightPhase2);
        } finally {
            try {
                releaseHeldIo(true);
            } finally {
                dropCurrentGroupHold();
                finishRemainingLeases();
                reader.close();
            }
        }
    }

    /**
     * Drops the current row-group store, cancels queued prefetches, and releases breaker-accounted
     * chunk buffers. Used when the row budget is exhausted (before {@link #close()}), at EOF, and
     * from {@link #close()} itself. Idempotent.
     *
     * <p>A failing {@code rowGroup.close()} is logged and swallowed on the {@code hasNext} / EOF
     * path so LIMIT exhaust cannot fail the query. {@link #close()} rethrows it: a failed store
     * close usually means leaked breaker bytes.
     */
    private void releaseHeldIo() {
        try {
            releaseHeldIo(false);
        } catch (IOException e) {
            logger.warn("Failed to release held I/O for [{}] in [{}]", rowGroupOrdinal, fileLocation, e);
        }
    }

    private void releaseHeldIo(boolean propagateRowGroupClose) throws IOException {
        Exception rowGroupCloseException = null;
        try {
            closeTwoPhaseState();
            closePageColumnReaders();
            if (rowGroup != null) {
                try {
                    rowGroup.close();
                } catch (Exception e) {
                    if (propagateRowGroupClose) {
                        rowGroupCloseException = e;
                    } else {
                        logger.warn("Failed to close row-group store for [{}] in [{}]", rowGroupOrdinal, fileLocation, e);
                    }
                }
                rowGroup = null;
            }
        } finally {
            closePhase2Pending();
            cancelPendingPrefetch();
            releaseHeldGroup();
            if (preloadedMetadata != null) {
                // Drop OffsetIndex / ColumnIndex buffers once this iterator will not open another
                // row group (LIMIT exhaust, EOF, TopN early-stop, close).
                preloadedMetadata.close();
            }
        }
        if (rowGroupCloseException != null) {
            if (rowGroupCloseException instanceof IOException ioe) {
                throw ioe;
            }
            throw new IOException(rowGroupCloseException);
        }
    }

    /**
     * Closes any non-null entries in {@link #pageColumnReaders}, releasing each reader's cached
     * dictionary {@link org.elasticsearch.compute.data.BytesRefVector}, and has the {@link #groupRows} let go of the row group they
     * read. Idempotent — null entries and a null array are both fine. The array is then discarded by the caller.
     */
    private void closePageColumnReaders() {
        PageColumnReader[] readers = pageColumnReaders;
        if (readers == null) {
            return;
        }
        pageColumnReaders = null;
        clearDictionaryIds();
        Releasables.close(Releasables.wrap(readers), this::closeGroupRows);
    }

    private void closeGroupRows() {
        RowEmitter.Rows closing = groupRows;
        groupRows = RowEmitter.Rows.AS_READ;
        closing.close();
    }

    /** The memo's integer dictionary ids hold buffers charged to the readers, so they go when those readers close. */
    private void clearDictionaryIds() {
        if (dictionaryBitmaps != null) {
            dictionaryBitmaps.clearIds();
        }
    }

    /**
     * A ticket grant waiting for the consumer thread to start the GET. Written by the grant
     * callback; read and cleared by {@link #consumeGrantedIo()}.
     */
    private static final class GrantedIo {
        private final ParquetIoWatermark.AdmitHold hold;
        private final int ordinal;
        private final BlockMetaData block;
        private final Set<String> columns;
        @Nullable
        private final RowRanges rowRanges;
        private final RowGroupIo lease;
        private final ParquetIoWatermark watermark;
        private final long queueBytes;
        private final long decodeBytes;
        /** Two-phase phase-1: keep the group reservation until {@code retarget}, do not drop on GET settle. */
        private final boolean retainHold;

        private GrantedIo(
            ParquetIoWatermark.AdmitHold hold,
            int ordinal,
            BlockMetaData block,
            Set<String> columns,
            @Nullable RowRanges rowRanges,
            RowGroupIo lease,
            ParquetIoWatermark watermark,
            long queueBytes,
            long decodeBytes,
            boolean retainHold
        ) {
            this.hold = hold;
            this.ordinal = ordinal;
            this.block = block;
            this.columns = columns;
            this.rowRanges = rowRanges;
            this.lease = lease;
            this.watermark = watermark;
            this.queueBytes = queueBytes;
            this.decodeBytes = decodeBytes;
            this.retainHold = retainHold;
        }
    }

    /**
     * Owns entries removed from the main queue while the caller decides whether it needs a
     * synchronous fallback. Closing cancels staged work without touching useful later queue
     * entries. {@link #drainForFallback} instead joins and releases both sets of entries before
     * fallback reserves replacement buffers.
     */
    private static final class PendingPrefetchSelection implements Releasable {
        private final ArrayDeque<PendingPrefetch> stagedPrefetches = new ArrayDeque<>();
        private NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> chunks;
        private boolean fullProjection;
        private boolean closed;
        private RuntimeException transientFailure;

        private void stage(PendingPrefetch pendingPrefetch) {
            assert closed == false;
            stagedPrefetches.addLast(pendingPrefetch);
        }

        private void unstage(PendingPrefetch pendingPrefetch) {
            assert stagedPrefetches.peekLast() == pendingPrefetch;
            stagedPrefetches.removeLast();
        }

        private void select(NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> chunks, boolean fullProjection) {
            this.chunks = chunks;
            this.fullProjection = fullProjection;
        }

        private NavigableMap<Long, ColumnChunkPrefetcher.PrefetchedChunk> chunks() {
            return chunks;
        }

        private boolean fullProjection() {
            return fullProjection;
        }

        private void markTransientMiss(RuntimeException failure) {
            this.transientFailure = failure;
        }

        private boolean isTransientMiss() {
            return transientFailure != null;
        }

        private RuntimeException takeTransientFailure() {
            RuntimeException failure = transientFailure;
            transientFailure = null;
            return failure;
        }

        /**
         * Converts every entry still owned by this guard plus every later queued entry into one
         * release barrier. The queues are empty before a release failure is rethrown.
         */
        private void drainForFallback(ArrayDeque<PendingPrefetch> remainingPrefetches, int keepOrdinal) {
            if (closed) {
                return;
            }
            closed = true;
            drainPendingPrefetches(stagedPrefetches, remainingPrefetches, keepOrdinal);
        }

        /**
         * Default terminal path: cancel/release only staged stale or unusable-current entries.
         * Later entries remain queued for the next row group.
         */
        @Override
        public void close() {
            if (closed) {
                return;
            }
            closed = true;
            cancelPendingPrefetches(stagedPrefetches);
        }
    }

    /**
     * Wraps an in-flight prefetch future.
     *
     * <p>The {@link #future} resolves to a {@link ColumnChunkPrefetcher.PrefetchedChunks} whose
     * {@link ColumnChunkPrefetcher.PrefetchedChunks#release()} owns the underlying heap buffers
     * (and, transitively, the circuit-breaker charge via {@code DirectReadBuffer.close()}).
     * Queue removal first transfers the entry to {@link PendingPrefetchSelection}. A usable
     * current result then transfers its releasable to {@link #currentChunksReleasable}; otherwise
     * the guard either cancels this entry or includes it in the synchronous-fallback barrier.
     *
     * <p>{@link #bytes} is the I/O size used for queued-byte admission ({@code max} of the two
     * phase I/O sizes, or the single-phase I/O). The node-wide hold is the full reservation.
     */
    record PendingPrefetch(
        int ordinal,
        CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future,
        long bytes,
        RowGroupIo lease,
        ParquetIoWatermark watermark,
        boolean fullProjection,
        long decodeBytes,
        ParquetIoWatermark.AdmitHold hold
    ) {

        PendingPrefetch(int ordinal, CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future) {
            this(ordinal, future, 0, null, null, true, 0L, null);
        }

        PendingPrefetch(int ordinal, CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future, long bytes) {
            this(ordinal, future, bytes, null, null, true, 0L, null);
        }

        PendingPrefetch(int ordinal, CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future, long bytes, RowGroupIo lease) {
            this(ordinal, future, bytes, lease, null, true, 0L, null);
        }

        PendingPrefetch(
            int ordinal,
            CompletableFuture<ColumnChunkPrefetcher.PrefetchedChunks> future,
            long bytes,
            RowGroupIo lease,
            ParquetIoWatermark watermark,
            boolean fullProjection
        ) {
            this(ordinal, future, bytes, lease, watermark, fullProjection, 0L, null);
        }

        void release() {
            // Non-blocking cancellation cleanup: if I/O is still in flight, FutureUtils.cancel()
            // plus the prefetch wrapper's cancel hook abort the backend GET.
            try {
                ColumnChunkPrefetcher.PrefetchedChunks chunks;
                try {
                    chunks = future.getNow(null);
                } catch (CompletionException | CancellationException ignored) {
                    // Future completed exceptionally (or was cancelled) — no chunks were ever produced
                    // so there is nothing for us to release. Narrowing the catch keeps real bugs in
                    // release().close() visible to the caller.
                    return;
                }
                if (chunks != null) {
                    chunks.release().close();
                }
            } finally {
                if (hold != null) {
                    hold.drop();
                }
                finishLease();
            }
        }

        void dropHold() {
            if (hold != null) {
                hold.drop();
            }
        }

        void finishLease() {
            if (lease != null) {
                lease.finish();
                if (watermark != null) {
                    watermark.clearOwner(lease);
                }
            }
        }

        void finishLeaseUnless(int keepOrdinal) {
            if (ordinal != keepOrdinal) {
                finishLease();
            }
        }
    }

}
