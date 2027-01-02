/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.unit.MemorySizeValue;
import org.elasticsearch.compute.lucene.query.DataPartitioning;
import org.elasticsearch.compute.lucene.query.LuceneOperator;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.TimeSeriesAggregationOperator;
import org.elasticsearch.compute.operator.TsInfoOperator;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.mapper.BlockLoader;
import org.elasticsearch.monitor.jvm.JvmInfo;

import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.index.mapper.MappedFieldType.BlockLoaderContext.DEFAULT_ORDINALS_BYTE_SIZE;
import static org.elasticsearch.index.mapper.MappedFieldType.BlockLoaderContext.DEFAULT_SCRIPT_BYTE_SIZE;

/**
 * Values for cluster level settings used in physical planning.
 */
public class PlannerSettings {
    private static final ByteSizeValue INLINE_STATS_MAX_LOCAL_RELATION_SIZE = ByteSizeValue.ofMb(100);
    public static final Setting<DataPartitioning> DEFAULT_DATA_PARTITIONING = Setting.enumSetting(
        DataPartitioning.class,
        "esql.default_data_partitioning",
        DataPartitioning.AUTO,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The minimum number of documents in a shard before we select the {@link DataPartitioning.AutoStrategy} for
     * {@link DataPartitioning#AUTO} the default of {@link #DEFAULT_DATA_PARTITIONING}. For shards with documents below
     * the threshold the {@link DataPartitioning#SHARD} will be used for {@link DataPartitioning#AUTO}.
     */
    public static final Setting<Integer> DOC_THRESHOLD_AUTO_PARTITIONING = Setting.intSetting(
        "esql.docs_threshold_auto_partitioning",
        LuceneOperator.SMALL_INDEX_BOUNDARY,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<ByteSizeValue> VALUES_LOADING_JUMBO_SIZE = new Setting<>("esql.values_loading_jumbo_size", settings -> {
        long proportional = JvmInfo.jvmInfo().getMem().getHeapMax().getBytes() / 1024;
        return ByteSizeValue.ofBytes(Math.max(proportional, ByteSizeValue.ofMb(1).getBytes())).getStringRep();
    }, s -> MemorySizeValue.parseBytesSizeValueOrHeapRatio(s, "esql.values_loading_jumbo_size"), size -> {
        if (size.getBytes() <= 0) {
            throw new IllegalArgumentException("[esql.values_loading_jumbo_size] must be greater than zero");
        }
    }, Setting.Property.NodeScope, Setting.Property.Dynamic);

    public static final Setting<Integer> LUCENE_TOPN_LIMIT = Setting.intSetting(
        "esql.lucene_topn_limit",
        IndexSettings.MAX_RESULT_WINDOW_SETTING.getDefault(Settings.EMPTY),
        -1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<ByteSizeValue> INTERMEDIATE_LOCAL_RELATION_MAX_SIZE = Setting.memorySizeSetting(
        "esql.intermediate_local_relation_max_size",
        settings -> {
            long twoPercent = (long) (JvmInfo.jvmInfo().getMem().getHeapMax().getBytes() * 0.02);
            // Cap INLINE STATS local relation sizes to keep per-query memory use conservative.
            // We can revisit this ceiling after addressing concurrency and request buffering.
            long maxBytes = INLINE_STATS_MAX_LOCAL_RELATION_SIZE.getBytes();
            return ByteSizeValue.ofBytes(Math.min(twoPercent, maxBytes)).getStringRep();
        },
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<Boolean> REDUCTION_LATE_MATERIALIZATION = Setting.boolSetting(
        "esql.reduction_late_materialization",
        false,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Circuit breaker space reserved for each script {@link BlockLoader.Reader}. The default
     * is pretty poor estimate for the overhead of the script, but it'll do for now. We're
     * estimating 100kb for loading ordinals from doc values and 2kb for loading numbers from
     * doc values. This 300kb is sort of a shrug because we don't know what the script will do,
     * and we don't know how many doc values it'll load. And, we're not sure much memory the
     * script itself will actually use.
     */
    public static final Setting<ByteSizeValue> BLOCK_LOADER_SIZE_SCRIPT = Setting.byteSizeSetting(
        "esql.block_loader.size.script",
        DEFAULT_SCRIPT_BYTE_SIZE,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Circuit breaker space reserved for each ordinals {@link BlockLoader.Reader}.
     * Measured in heap dumps from 3.5kb to 65kb. This is an intentional overestimate.
     */
    public static final Setting<ByteSizeValue> BLOCK_LOADER_SIZE_ORDINALS = Setting.byteSizeSetting(
        "esql.block_loader.size.ordinals",
        DEFAULT_ORDINALS_BYTE_SIZE,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The threshold number of grouping keys for a partial aggregation to start emitting intermediate results early.
     * While emitting partial results can reduce memory pressure and allow for incremental downstream processing,
     * it might emit the same keys multiple times, incurring serialization and network overhead. This setting,
     * in conjunction with {@link #PARTIAL_AGGREGATION_EMIT_UNIQUENESS_THRESHOLD}, helps mitigate these costs by
     * only triggering early emission when a significant number of keys have been collected and most are unique,
     * thus lowering the probability of re-emitting the same keys.
     * <p>
     * NOTE that the defaults are chosen somewhat arbitrarily but are partially based on other systems.
     * Other systems sometimes default to a lower threshold (e.g., 10,000) without a uniqueness threshold.
     * We may lower these defaults after benchmarking more use cases.
     */
    public static final Setting<Integer> PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD = Setting.intSetting(
        "esql.partial_agg_emit_keys_threshold",
        HashAggregationOperator.DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The uniqueness threshold of grouping keys for partial aggregation to start emitting keys early.
     * This threshold controls the trade-off between the benefits of early emission and the costs of
     * repeated serialization and network transfer of the same keys. A higher uniqueness ratio ensures early emission
     * only if keys are not repeatedly seen in incoming data and are unlikely to appear again in future data.
     */
    public static final Setting<Double> PARTIAL_AGGREGATION_EMIT_UNIQUENESS_THRESHOLD = Setting.doubleSetting(
        "esql.partial_agg_emit_unique_threshold",
        HashAggregationOperator.DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD,
        0.0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The number of grouping keys threshold for an aggregation to switch to partitioning mode. The partitioning mode
     * has more overhead, but each hash table is small enough to stay cache-resident and leverages multiple cores.
     * So the threshold should be selected to be the largest that still has its hash table fitting in the last-level
     * CPU cache. This should also be controlled by a memory setting and decided by the block hash instead.
     */
    public static final Setting<Integer> AGG_PARTITIONING_COUNT_THRESHOLD = Setting.intSetting(
        "esql.agg.partitioning_count_threshold",
        HashAggregationOperator.DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD,
        1024,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The estimated memory used by grouping keys threshold for an aggregation to switch to partitioning mode.
     * This complements {@link #AGG_PARTITIONING_COUNT_THRESHOLD}: an aggregation switches to partitioning mode
     * when either the number of keys or the estimated bytes of the keys exceeds its threshold. The memory threshold
     * guards against large keys (e.g. long strings) blowing past the CPU cache long before the count threshold is hit.
     */
    public static final Setting<ByteSizeValue> AGG_PARTITIONING_MEMORY_THRESHOLD = Setting.byteSizeSetting(
        "esql.agg.partitioning_memory_threshold",
        ByteSizeValue.ofBytes(HashAggregationOperator.DEFAULT_PARTITIONING_MEMORY_THRESHOLD),
        ByteSizeValue.ofKb(64),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Target number of rows per output page when the time-series aggregation operator chunks its output. The same target
     * applies to partial/intermediate output sent to the coordinator and final output emitted by the coordinator.
     * Specific to the time-series operator and independent of the regular aggregation emit settings.
     */
    public static final Setting<Integer> TIME_SERIES_TARGET_CHUNK_ROWS = Setting.intSetting(
        "esql.time_series.target_chunk_rows",
        TimeSeriesAggregationOperator.DEFAULT_TARGET_CHUNK_ROWS,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * If we're loading more than this many fields at a time we discard column loaders after each
     * page regardless of whether we can reuse them. They have significant per-field memory overhead
     * so discarding them between pages allows some queries that would have OOMed to succeed. Usually
     * the paths that need very high performance don't load more than a handful of fields at a time,
     * so they <strong>do</strong> reuse fields.
     */
    public static final Setting<Integer> REUSE_COLUMN_LOADERS_THRESHOLD = Setting.intSetting(
        "esql.reuse_column_loaders_threshold",
        30,
        0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Rows per page for wide rows, while the estimated page size stays below
     * {@link #VALUES_LOADING_JUMBO_SIZE}. Applies only to Lucene source pages. Values of {@code 32} or less disable it.
     */
    public static final Setting<Integer> WIDE_ROW_PAGE_SIZE = Setting.intSetting(
        "esql.wide_row_page_size",
        256,
        0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Enables adjacent-row run combining inside {@code BlockHash} batch paths to avoid hashing and
     * probing consecutive duplicate grouping keys.
     */
    public static final Setting<Boolean> AGG_BLOCK_HASH_RUN_COMBINE_ENABLED = Setting.boolSetting(
        "esql.agg.block_hash_run_combine_enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Maximum number of keyword sort fields allowed when pushing TopN to Lucene.
     * Sorting on many keyword fields in Lucene can be expensive. When exceeded,
     * the sort falls back to the compute engine.
     */
    public static final Setting<Integer> MAX_KEYWORD_SORT_FIELDS = Setting.intSetting(
        "esql.max_keyword_sort_fields",
        10,
        0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Multiplier applied to {@code lastKnownSourceSize} to pre-reserve memory on the circuit breaker
     * before loading {@code _source}. The source loading path creates large untracked allocations:
     * scratch, SourceFilter.filterBytes() and JSON parsing creates, heap dump has shown about 8x
     * of the actual source size in untracked memory at peak. 10x is an overestimation to prevent crashes.
     */
    public static final Setting<Double> SOURCE_RESERVATION_FACTOR = Setting.doubleSetting(
        "esql.source_reservation_factor",
        10.0,
        0.0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * When a {@code BytesRefArrayVector}'s average value length exceeds this size, the RAM
     * estimate is multiplied by {@link #BYTES_REF_RAM_OVERESTIMATE_FACTOR} to account for
     * untracked overhead in large byte arrays. The untracked overhead may come from loading
     * large text fields from _source.
     */
    public static final Setting<ByteSizeValue> BYTES_REF_RAM_OVERESTIMATE_THRESHOLD = Setting.byteSizeSetting(
        "esql.bytes_ref_ram_overestimate_threshold",
        ByteSizeValue.ofMb(1),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Multiplier applied to the RAM estimate of a {@code BytesRefArrayVector} whose backing values
     * exceed {@link #BYTES_REF_RAM_OVERESTIMATE_THRESHOLD}.
     */
    public static final Setting<Double> BYTES_REF_RAM_OVERESTIMATE_FACTOR = Setting.doubleSetting(
        "esql.bytes_ref_ram_overestimate_factor",
        2.5,
        1.0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * When loading from a multi-leaf doc vector that maps to a single shard and segment,
     * the reader switches to a doc-sequential iteration order if the number of
     * {@link org.elasticsearch.compute.data.ElementType#BYTES_REF BYTES_REF} fields exceeds
     * this threshold. The doc-sequential path avoids the expensive backwards reorder and
     * supports partial-page splitting bounded by {@code jumboBytes}.
     */
    public static final Setting<Integer> DOC_SEQUENCE_BYTES_REF_FIELD_THRESHOLD = Setting.intSetting(
        "esql.doc_sequence_bytes_ref_field_threshold",
        500,
        0,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The number of rows a parallel-capable operator, such as
     * {@link org.elasticsearch.compute.operator.topn.TopNOperator}, must accumulate before it
     * promotes itself to a parallel operator backed by {@code esql_worker} threads. Lower values
     * promote sooner; {@code 0} promotes after the very first row, which is useful in tests to
     * force the parallel path.
     */
    public static final Setting<Long> PARALLEL_OPERATOR_PROMOTION_THRESHOLD_ROWS = Setting.longSetting(
        "esql.parallel_operator_promotion_threshold_rows",
        1_000_000L,
        0L,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Hard cap on the number of background worker threads a single parallel operator, such as
     * {@link org.elasticsearch.compute.operator.topn.ParallelTopNOperator}, may use. The actual
     * worker count is {@code max(1, min(this, esql_worker_pool_size / 2))}. Increase this to
     * exploit more parallelism on large nodes; lower it to bound per-query thread usage.
     */
    public static final Setting<Integer> PARALLEL_OPERATOR_MAX_WORKERS = Setting.intSetting(
        "esql.parallel_operator_max_workers",
        4,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Threshold for the number of values returned by an IN subquery above which a hash join is used
     * instead of an IN list filter. Below or equal to this threshold, the subquery result is inlined
     * as {@code WHERE field IN (v1, v2, ...)}. Above it, a LEFT hash join is used for better performance.
     * <p>
     * The default is {@code 100}. A value of {@code -1} picks by cost, as described on
     * {@code AbstractInSubqueryJoin#filterPathThreshold}. A value of {@code 0} or more is used for every query, except that a
     * single-column positive {@code IN} that the planner expects to push to local indices, such as one over a plain indexed key that is
     * not a date, is capped by a known {@code index.max_terms_count} below 100. A {@code NOT IN}, a date key or a remote index is not.
     * <p>
     * It also limits the keys on which an {@code INNER JOIN} on a subquery filters the index its left side reads (see
     * {@code InnerJoinKeyFilter}): when the subquery returns more distinct keys, the join reads the whole index. {@code 0} turns that
     * filter off, and {@code -1} lets it grow to the index's {@code index.max_terms_count}, when known. A value above {@code 0} is
     * capped by a known {@code index.max_terms_count}, whatever its value.
     */
    public static final Setting<Integer> IN_SUBQUERY_HASH_JOIN_THRESHOLD = Setting.intSetting(
        "esql.in_subquery_hash_join_threshold",
        100,
        -1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Enables Lucene min-competitive timestamp pruning for ES|QL TopN queries with a single
     * {@code @timestamp}-like sort key over {@code EsQueryExec}.
     */
    public static final Setting<Boolean> MIN_COMPETITIVE_TIMESTAMP_OPTIMIZATION_ENABLED = Setting.boolSetting(
        "esql.min_competitive.timestamp_optimization.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Enables cross-driver {@code SharedGlobalTopK} merging for generic TopN operators. When
     * {@code false}, per-driver {@code SharedMinCompetitive} publishing and pruning remain active.
     */
    public static final Setting<Boolean> MIN_COMPETITIVE_GLOBAL_MERGE_ENABLED = Setting.boolSetting(
        "esql.min_competitive.global_merge.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Enables relaying leading-key TopN competitive bounds across external workers over the
     * split broker pull RPC when {@code allow_partial_results} is {@code false}.
     */
    public static final Setting<Boolean> CROSS_NODE_TOPK_BOUND_ENABLED = Setting.boolSetting(
        "esql.query.cross_node_topk_bound.enabled",
        true,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static final Setting<Integer> MIN_COMPETITIVE_GLOBAL_MERGE_BATCH_PAGES = Setting.intSetting(
        "esql.min_competitive.global_merge.batch_pages",
        1,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * Maximum number of sort keys a driver may accumulate in its local pending-keys list before
     * flushing to the shared global heap mid-page. Bounding this caps both per-driver memory and
     * the number of heap insertions performed under the global lock per flush, regardless of page
     * size or {@link #MIN_COMPETITIVE_GLOBAL_MERGE_BATCH_PAGES}.
     */
    public static final Setting<Integer> MIN_COMPETITIVE_GLOBAL_MERGE_MAX_PENDING_KEYS = Setting.intSetting(
        "esql.min_competitive.global_merge.max_pending_keys",
        20000,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The minimum number of time series (rows in the later stages) {@code TS_INFO} samples when a {@code LIMIT} is pushed
     * down to it. A {@code LIMIT} of N should ideally return N complete rows, but that would mean reading everything to
     * order, deduplicate and merge them. Duplicates and rows that change as more series are read are rare, so an approximate
     * sample is acceptable. To make it unlikely to fall short the sample is the larger of this and the limit times
     * {@link #TS_INFO_SAMPLE_LIMIT_MULTIPLIER}. It is not a strict guarantee: the multi-valued columns may be missing values
     * from series that were not read.
     */
    public static final Setting<Integer> TS_INFO_SAMPLE_MIN_ROWS = Setting.intSetting(
        "esql.ts_info_sample_min_rows",
        10_000,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * How many times the {@code LIMIT} pushed down to {@code TS_INFO} to sample. A {@code LIMIT} of N should return N rows,
     * but series reported more than once, such as across backing indices, are merged away later and could leave fewer. The
     * extra rows are headroom so that this is unlikely, though it is not strictly guaranteed.
     */
    public static final Setting<Integer> TS_INFO_SAMPLE_LIMIT_MULTIPLIER = Setting.intSetting(
        "esql.ts_info_sample_limit_multiplier",
        10,
        1,
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    /**
     * The memory each data node driver of {@code TS_INFO} buffers before it sends its rows on early. Rows sent early are
     * merged again on the coordinator, so this does not change the result. A smaller value lowers data node memory. A larger
     * value merges more rows on the data node, so it sends fewer duplicate rows and serializes fewer pages.
     */
    public static final Setting<ByteSizeValue> TS_INFO_PARTIAL_EMIT_THRESHOLD = Setting.byteSizeSetting(
        "esql.ts_info_partial_emit_threshold",
        TsInfoOperator.DEFAULT_PARTIAL_EMIT_THRESHOLD,
        ByteSizeValue.ofBytes(1),
        ByteSizeValue.ofBytes(Long.MAX_VALUE),
        Setting.Property.NodeScope,
        Setting.Property.Dynamic
    );

    public static List<Setting<?>> settings() {
        return List.of(
            DEFAULT_DATA_PARTITIONING,
            DOC_THRESHOLD_AUTO_PARTITIONING,
            VALUES_LOADING_JUMBO_SIZE,
            LUCENE_TOPN_LIMIT,
            INTERMEDIATE_LOCAL_RELATION_MAX_SIZE,
            REDUCTION_LATE_MATERIALIZATION,
            PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD,
            PARTIAL_AGGREGATION_EMIT_UNIQUENESS_THRESHOLD,
            TIME_SERIES_TARGET_CHUNK_ROWS,
            REUSE_COLUMN_LOADERS_THRESHOLD,
            BLOCK_LOADER_SIZE_ORDINALS,
            BLOCK_LOADER_SIZE_SCRIPT,
            MAX_KEYWORD_SORT_FIELDS,
            SOURCE_RESERVATION_FACTOR,
            BYTES_REF_RAM_OVERESTIMATE_THRESHOLD,
            BYTES_REF_RAM_OVERESTIMATE_FACTOR,
            DOC_SEQUENCE_BYTES_REF_FIELD_THRESHOLD,
            PARALLEL_OPERATOR_PROMOTION_THRESHOLD_ROWS,
            PARALLEL_OPERATOR_MAX_WORKERS,
            IN_SUBQUERY_HASH_JOIN_THRESHOLD,
            MIN_COMPETITIVE_TIMESTAMP_OPTIMIZATION_ENABLED,
            MIN_COMPETITIVE_GLOBAL_MERGE_ENABLED,
            CROSS_NODE_TOPK_BOUND_ENABLED,
            MIN_COMPETITIVE_GLOBAL_MERGE_BATCH_PAGES,
            MIN_COMPETITIVE_GLOBAL_MERGE_MAX_PENDING_KEYS,
            AGG_PARTITIONING_COUNT_THRESHOLD,
            AGG_PARTITIONING_MEMORY_THRESHOLD,
            TS_INFO_SAMPLE_MIN_ROWS,
            TS_INFO_SAMPLE_LIMIT_MULTIPLIER,
            TS_INFO_PARTIAL_EMIT_THRESHOLD,
            WIDE_ROW_PAGE_SIZE,
            AGG_BLOCK_HASH_RUN_COMBINE_ENABLED
        );
    }

    public static class Holder {
        private final AtomicReference<PlannerSettings> settings = new AtomicReference<>(PlannerSettings.DEFAULTS);

        public Holder(ClusterService clusterService) {
            var clusterSettings = clusterService.getClusterSettings();
            clusterSettings.initializeAndWatch(DEFAULT_DATA_PARTITIONING, v -> settings.updateAndGet(s -> s.defaultDataPartitioning(v)));
            clusterSettings.initializeAndWatch(
                DOC_THRESHOLD_AUTO_PARTITIONING,
                v -> settings.updateAndGet(s -> s.docsThresholdForAutoPartitioning(v))
            );
            clusterSettings.initializeAndWatch(VALUES_LOADING_JUMBO_SIZE, v -> settings.updateAndGet(s -> s.valuesLoadingJumboSize(v)));
            clusterSettings.initializeAndWatch(LUCENE_TOPN_LIMIT, v -> settings.updateAndGet(s -> s.luceneTopNLimit(v)));
            clusterSettings.initializeAndWatch(
                INTERMEDIATE_LOCAL_RELATION_MAX_SIZE,
                v -> settings.updateAndGet(s -> s.intermediateLocalRelationMaxSize(v))
            );
            clusterSettings.initializeAndWatch(
                PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD,
                v -> settings.updateAndGet(s -> s.partialEmitKeysThreshold(v))
            );
            clusterSettings.initializeAndWatch(
                PARTIAL_AGGREGATION_EMIT_UNIQUENESS_THRESHOLD,
                v -> settings.updateAndGet(s -> s.partialEmitUniquenessThreshold(v))
            );
            clusterSettings.initializeAndWatch(
                TIME_SERIES_TARGET_CHUNK_ROWS,
                v -> settings.updateAndGet(s -> s.timeSeriesTargetChunkRows(v))
            );
            clusterSettings.initializeAndWatch(
                REUSE_COLUMN_LOADERS_THRESHOLD,
                v -> settings.updateAndGet(s -> s.reuseColumnLoadersThreshold(v))
            );
            clusterSettings.initializeAndWatch(BLOCK_LOADER_SIZE_ORDINALS, v -> settings.updateAndGet(s -> s.blockLoaderSizeOrdinals(v)));
            clusterSettings.initializeAndWatch(BLOCK_LOADER_SIZE_SCRIPT, v -> settings.updateAndGet(s -> s.blockLoaderSizeOrdinals(v)));
            clusterSettings.initializeAndWatch(MAX_KEYWORD_SORT_FIELDS, v -> settings.updateAndGet(s -> s.maxKeywordSortFields(v)));
            clusterSettings.initializeAndWatch(SOURCE_RESERVATION_FACTOR, v -> settings.updateAndGet(s -> s.sourceReservationFactor(v)));
            clusterSettings.initializeAndWatch(
                BYTES_REF_RAM_OVERESTIMATE_THRESHOLD,
                v -> settings.updateAndGet(s -> s.bytesRefRamOverestimateThreshold(v))
            );
            clusterSettings.initializeAndWatch(
                BYTES_REF_RAM_OVERESTIMATE_FACTOR,
                v -> settings.updateAndGet(s -> s.bytesRefRamOverestimateFactor(v))
            );
            clusterSettings.initializeAndWatch(
                DOC_SEQUENCE_BYTES_REF_FIELD_THRESHOLD,
                v -> settings.updateAndGet(s -> s.docSequenceBytesRefFieldThreshold(v))
            );
            clusterSettings.initializeAndWatch(
                PARALLEL_OPERATOR_PROMOTION_THRESHOLD_ROWS,
                v -> settings.updateAndGet(s -> s.parallelTopNPromotionThresholdRows(v))
            );
            clusterSettings.initializeAndWatch(PARALLEL_OPERATOR_MAX_WORKERS, v -> settings.updateAndGet(s -> s.parallelTopNMaxWorkers(v)));
            clusterSettings.initializeAndWatch(
                IN_SUBQUERY_HASH_JOIN_THRESHOLD,
                v -> settings.updateAndGet(s -> s.inSubqueryHashJoinThreshold(v))
            );
            clusterSettings.initializeAndWatch(
                MIN_COMPETITIVE_TIMESTAMP_OPTIMIZATION_ENABLED,
                v -> settings.updateAndGet(s -> s.minCompetitiveTimestampOptimizationEnabled(v))
            );
            clusterSettings.initializeAndWatch(
                MIN_COMPETITIVE_GLOBAL_MERGE_ENABLED,
                v -> settings.updateAndGet(s -> s.minCompetitiveGlobalMergeEnabled(v))
            );
            clusterSettings.initializeAndWatch(
                CROSS_NODE_TOPK_BOUND_ENABLED,
                v -> settings.updateAndGet(s -> s.crossNodeTopKBoundEnabled(v))
            );
            clusterSettings.initializeAndWatch(
                MIN_COMPETITIVE_GLOBAL_MERGE_BATCH_PAGES,
                v -> settings.updateAndGet(s -> s.minCompetitiveGlobalMergeBatchPages(v))
            );
            clusterSettings.initializeAndWatch(
                MIN_COMPETITIVE_GLOBAL_MERGE_MAX_PENDING_KEYS,
                v -> settings.updateAndGet(s -> s.minCompetitiveGlobalMergeMaxPendingKeys(v))
            );
            clusterSettings.initializeAndWatch(
                AGG_PARTITIONING_COUNT_THRESHOLD,
                v -> settings.updateAndGet(s -> s.aggregationPartitioningCountThreshold(v))
            );
            clusterSettings.initializeAndWatch(
                AGG_PARTITIONING_MEMORY_THRESHOLD,
                v -> settings.updateAndGet(s -> s.aggregationPartitioningMemoryThreshold(v))
            );
            clusterSettings.initializeAndWatch(TS_INFO_SAMPLE_MIN_ROWS, v -> settings.updateAndGet(s -> s.tsInfoSampleMinRows(v)));
            clusterSettings.initializeAndWatch(
                TS_INFO_SAMPLE_LIMIT_MULTIPLIER,
                v -> settings.updateAndGet(s -> s.tsInfoSampleLimitMultiplier(v))
            );
            clusterSettings.initializeAndWatch(
                TS_INFO_PARTIAL_EMIT_THRESHOLD,
                v -> settings.updateAndGet(s -> s.tsInfoPartialEmitThreshold(v))
            );
            clusterSettings.initializeAndWatch(WIDE_ROW_PAGE_SIZE, v -> settings.updateAndGet(s -> s.wideRowPageSize(v)));
            clusterSettings.initializeAndWatch(
                AGG_BLOCK_HASH_RUN_COMBINE_ENABLED,
                v -> settings.updateAndGet(s -> s.aggregationBlockHashRunCombineEnabled(v))
            );
        }

        public PlannerSettings get() {
            return settings.get();
        }
    }

    private final DataPartitioning defaultDataPartitioning;
    private final int docsThresholdForAutoPartitioning;
    private final ByteSizeValue valuesLoadingJumboSize;
    private final int luceneTopNLimit;
    private final ByteSizeValue intermediateLocalRelationMaxSize;
    private final int partialEmitKeysThreshold;
    private final double partialEmitUniquenessThreshold;
    private final int timeSeriesTargetChunkRows;
    private final int reuseColumnLoadersThreshold;
    private final ByteSizeValue blockLoaderSizeOrdinals;
    private final ByteSizeValue blockLoaderSizeScript;
    private final int maxKeywordSortFields;
    private final double sourceReservationFactor;
    private final ByteSizeValue bytesRefRamOverestimateThreshold;
    private final double bytesRefRamOverestimateFactor;
    private final int docSequenceBytesRefFieldThreshold;
    private final long parallelTopNPromotionThresholdRows;
    private final int parallelTopNMaxWorkers;
    private final int inSubqueryHashJoinThreshold;
    private final boolean minCompetitiveTimestampOptimizationEnabled;
    private final boolean minCompetitiveGlobalMergeEnabled;
    private final boolean crossNodeTopKBoundEnabled;
    private final int minCompetitiveGlobalMergeBatchPages;
    private final int minCompetitiveGlobalMergeMaxPendingKeys;
    private final int aggregationPartitioningCountThreshold;
    private final ByteSizeValue aggregationPartitioningMemoryThreshold;
    private final int tsInfoSampleMinRows;
    private final int tsInfoSampleLimitMultiplier;
    private final ByteSizeValue tsInfoPartialEmitThreshold;
    private final int wideRowPageSize;
    private final boolean aggregationBlockHashRunCombineEnabled;

    /**
     * Defaults.
     */
    public static final PlannerSettings DEFAULTS = new PlannerSettings(
        DEFAULT_DATA_PARTITIONING.get(Settings.EMPTY),
        DOC_THRESHOLD_AUTO_PARTITIONING.get(Settings.EMPTY),
        VALUES_LOADING_JUMBO_SIZE.get(Settings.EMPTY),
        LUCENE_TOPN_LIMIT.getDefault(Settings.EMPTY),
        INTERMEDIATE_LOCAL_RELATION_MAX_SIZE.getDefault(Settings.EMPTY),
        PARTIAL_AGGREGATION_EMIT_KEYS_THRESHOLD.getDefault(Settings.EMPTY),
        PARTIAL_AGGREGATION_EMIT_UNIQUENESS_THRESHOLD.getDefault(Settings.EMPTY),
        TIME_SERIES_TARGET_CHUNK_ROWS.getDefault(Settings.EMPTY),
        REUSE_COLUMN_LOADERS_THRESHOLD.getDefault(Settings.EMPTY),
        BLOCK_LOADER_SIZE_ORDINALS.getDefault(Settings.EMPTY),
        BLOCK_LOADER_SIZE_SCRIPT.getDefault(Settings.EMPTY),
        MAX_KEYWORD_SORT_FIELDS.getDefault(Settings.EMPTY),
        SOURCE_RESERVATION_FACTOR.getDefault(Settings.EMPTY),
        BYTES_REF_RAM_OVERESTIMATE_THRESHOLD.getDefault(Settings.EMPTY),
        BYTES_REF_RAM_OVERESTIMATE_FACTOR.getDefault(Settings.EMPTY),
        DOC_SEQUENCE_BYTES_REF_FIELD_THRESHOLD.getDefault(Settings.EMPTY),
        PARALLEL_OPERATOR_PROMOTION_THRESHOLD_ROWS.getDefault(Settings.EMPTY),
        PARALLEL_OPERATOR_MAX_WORKERS.getDefault(Settings.EMPTY),
        IN_SUBQUERY_HASH_JOIN_THRESHOLD.getDefault(Settings.EMPTY),
        MIN_COMPETITIVE_TIMESTAMP_OPTIMIZATION_ENABLED.getDefault(Settings.EMPTY),
        MIN_COMPETITIVE_GLOBAL_MERGE_ENABLED.getDefault(Settings.EMPTY),
        CROSS_NODE_TOPK_BOUND_ENABLED.getDefault(Settings.EMPTY),
        MIN_COMPETITIVE_GLOBAL_MERGE_BATCH_PAGES.getDefault(Settings.EMPTY),
        MIN_COMPETITIVE_GLOBAL_MERGE_MAX_PENDING_KEYS.getDefault(Settings.EMPTY),
        AGG_PARTITIONING_COUNT_THRESHOLD.getDefault(Settings.EMPTY),
        AGG_PARTITIONING_MEMORY_THRESHOLD.getDefault(Settings.EMPTY),
        TS_INFO_SAMPLE_MIN_ROWS.getDefault(Settings.EMPTY),
        TS_INFO_SAMPLE_LIMIT_MULTIPLIER.getDefault(Settings.EMPTY),
        TS_INFO_PARTIAL_EMIT_THRESHOLD.getDefault(Settings.EMPTY),
        WIDE_ROW_PAGE_SIZE.getDefault(Settings.EMPTY),
        AGG_BLOCK_HASH_RUN_COMBINE_ENABLED.getDefault(Settings.EMPTY)
    );

    /**
     * Create.
     */
    public PlannerSettings(
        DataPartitioning defaultDataPartitioning,
        int docsThresholdForAutoPartitioning,
        ByteSizeValue valuesLoadingJumboSize,
        int luceneTopNLimit,
        ByteSizeValue intermediateLocalRelationMaxSize,
        int partialEmitKeysThreshold,
        double partialEmitUniquenessThreshold,
        int timeSeriesTargetChunkRows,
        int reuseColumnLoadersThreshold,
        ByteSizeValue blockLoaderSizeOrdinals,
        ByteSizeValue blockLoaderSizeScript,
        int maxKeywordSortFields,
        double sourceReservationFactor,
        ByteSizeValue bytesRefRamOverestimateThreshold,
        double bytesRefRamOverestimateFactor,
        int docSequenceBytesRefFieldThreshold,
        long parallelTopNPromotionThresholdRows,
        int parallelTopNMaxWorkers,
        int inSubqueryHashJoinThreshold,
        boolean minCompetitiveTimestampOptimizationEnabled,
        boolean minCompetitiveGlobalMergeEnabled,
        boolean crossNodeTopKBoundEnabled,
        int minCompetitiveGlobalMergeBatchPages,
        int minCompetitiveGlobalMergeMaxPendingKeys,
        int aggregationPartitioningCountThreshold,
        ByteSizeValue aggregationPartitioningMemoryThreshold,
        int tsInfoSampleMinRows,
        int tsInfoSampleLimitMultiplier,
        ByteSizeValue tsInfoPartialEmitThreshold,
        int wideRowPageSize,
        boolean aggregationBlockHashRunCombineEnabled
    ) {
        this.defaultDataPartitioning = defaultDataPartitioning;
        this.docsThresholdForAutoPartitioning = docsThresholdForAutoPartitioning;
        this.valuesLoadingJumboSize = valuesLoadingJumboSize;
        this.luceneTopNLimit = luceneTopNLimit;
        this.intermediateLocalRelationMaxSize = intermediateLocalRelationMaxSize;
        this.partialEmitKeysThreshold = partialEmitKeysThreshold;
        this.partialEmitUniquenessThreshold = partialEmitUniquenessThreshold;
        this.timeSeriesTargetChunkRows = timeSeriesTargetChunkRows;
        this.reuseColumnLoadersThreshold = reuseColumnLoadersThreshold;
        this.blockLoaderSizeOrdinals = blockLoaderSizeOrdinals;
        this.blockLoaderSizeScript = blockLoaderSizeScript;
        this.maxKeywordSortFields = maxKeywordSortFields;
        this.sourceReservationFactor = sourceReservationFactor;
        this.bytesRefRamOverestimateThreshold = bytesRefRamOverestimateThreshold;
        this.bytesRefRamOverestimateFactor = bytesRefRamOverestimateFactor;
        this.docSequenceBytesRefFieldThreshold = docSequenceBytesRefFieldThreshold;
        this.parallelTopNPromotionThresholdRows = parallelTopNPromotionThresholdRows;
        this.parallelTopNMaxWorkers = parallelTopNMaxWorkers;
        this.inSubqueryHashJoinThreshold = inSubqueryHashJoinThreshold;
        this.minCompetitiveTimestampOptimizationEnabled = minCompetitiveTimestampOptimizationEnabled;
        this.minCompetitiveGlobalMergeEnabled = minCompetitiveGlobalMergeEnabled;
        this.crossNodeTopKBoundEnabled = crossNodeTopKBoundEnabled;
        this.minCompetitiveGlobalMergeBatchPages = minCompetitiveGlobalMergeBatchPages;
        this.minCompetitiveGlobalMergeMaxPendingKeys = minCompetitiveGlobalMergeMaxPendingKeys;
        this.aggregationPartitioningCountThreshold = aggregationPartitioningCountThreshold;
        this.aggregationPartitioningMemoryThreshold = aggregationPartitioningMemoryThreshold;
        this.tsInfoSampleMinRows = tsInfoSampleMinRows;
        this.tsInfoSampleLimitMultiplier = tsInfoSampleLimitMultiplier;
        this.tsInfoPartialEmitThreshold = tsInfoPartialEmitThreshold;
        this.wideRowPageSize = wideRowPageSize;
        this.aggregationBlockHashRunCombineEnabled = aggregationBlockHashRunCombineEnabled;
    }

    public PlannerSettings defaultDataPartitioning(DataPartitioning defaultDataPartitioning) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public DataPartitioning defaultDataPartitioning() {
        return defaultDataPartitioning;
    }

    public PlannerSettings valuesLoadingJumboSize(ByteSizeValue valuesLoadingJumboSize) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public ByteSizeValue valuesLoadingJumboSize() {
        return valuesLoadingJumboSize;
    }

    public PlannerSettings luceneTopNLimit(int luceneTopNLimit) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    /**
     * Maximum {@code LIMIT} that we're willing to push to Lucene's topn.
     * <p>
     *     Lucene's topn code was designed for <strong>search</strong>
     *     which typically fetches 10 or 30 or 50 or 100 or 1000 documents.
     *     That's as many you want on a page, and that's what it's designed for.
     *     But if you go to, say, page 10, Lucene implements this as a search
     *     for {@code page_size * page_number} docs and then materializes only
     *     the last {@code page_size} documents. Traditionally, Elasticsearch
     *     limits that {@code page_size * page_number} which it calls the
     *     {@link IndexSettings#MAX_RESULT_WINDOW_SETTING "result window"}.
     *     So! ESQL defaults to the same default - {@code 10,000}.
     * </p>
     */
    public int luceneTopNLimit() {
        return luceneTopNLimit;
    }

    public PlannerSettings intermediateLocalRelationMaxSize(ByteSizeValue intermediateLocalRelationMaxSize) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public ByteSizeValue intermediateLocalRelationMaxSize() {
        return intermediateLocalRelationMaxSize;
    }

    public PlannerSettings partialEmitKeysThreshold(int partialEmitKeysThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int partialEmitKeysThreshold() {
        return partialEmitKeysThreshold;
    }

    public PlannerSettings partialEmitUniquenessThreshold(double partialEmitUniquenessThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public double partialEmitUniquenessThreshold() {
        return partialEmitUniquenessThreshold;
    }

    public PlannerSettings timeSeriesTargetChunkRows(int timeSeriesTargetChunkRows) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int timeSeriesTargetChunkRows() {
        return timeSeriesTargetChunkRows;
    }

    public PlannerSettings reuseColumnLoadersThreshold(int reuseColumnLoadersThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    /**
     * If we're loading more than this many fields at a time we discard column loaders after each
     * page regardless of whether we can reuse them. They have significant per-field memory overhead
     * so discarding them between pages allows some queries that would have OOMed to succeed. Usually
     * the paths that need very high performance don't load more than a handful of fields at a time,
     * so they <strong>do</strong> reuse fields.
     */
    public int reuseColumnLoadersThreshold() {
        return reuseColumnLoadersThreshold;
    }

    public PlannerSettings blockLoaderSizeOrdinals(ByteSizeValue blockLoaderSizeOrdinals) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    /**
     * Circuit breaker space reserved for each ordinals {@link BlockLoader.Reader}.
     */
    public ByteSizeValue blockLoaderSizeOrdinals() {
        return blockLoaderSizeOrdinals;
    }

    public PlannerSettings blockLoaderSizeScript(ByteSizeValue blockLoaderSizeScript) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    /**
     * Circuit breaker space reserved for each script {@link BlockLoader.Reader}.
     */
    public ByteSizeValue blockLoaderSizeScript() {
        return blockLoaderSizeScript;
    }

    public PlannerSettings maxKeywordSortFields(int maxKeywordSortFields) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int maxKeywordSortFields() {
        return maxKeywordSortFields;
    }

    public PlannerSettings sourceReservationFactor(double sourceReservationFactor) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public double sourceReservationFactor() {
        return sourceReservationFactor;
    }

    public PlannerSettings bytesRefRamOverestimateThreshold(ByteSizeValue bytesRefRamOverestimateThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public ByteSizeValue bytesRefRamOverestimateThreshold() {
        return bytesRefRamOverestimateThreshold;
    }

    public PlannerSettings bytesRefRamOverestimateFactor(double bytesRefRamOverestimateFactor) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public double bytesRefRamOverestimateFactor() {
        return bytesRefRamOverestimateFactor;
    }

    public PlannerSettings docSequenceBytesRefFieldThreshold(int docSequenceBytesRefFieldThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int docSequenceBytesRefFieldThreshold() {
        return docSequenceBytesRefFieldThreshold;
    }

    public PlannerSettings docsThresholdForAutoPartitioning(int docsThresholdForAutoPartitioning) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int docsThresholdForAutoPartitioning() {
        return docsThresholdForAutoPartitioning;
    }

    public PlannerSettings parallelTopNPromotionThresholdRows(long parallelTopNPromotionThresholdRows) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public long parallelTopNPromotionThresholdRows() {
        return parallelTopNPromotionThresholdRows;
    }

    public PlannerSettings parallelTopNMaxWorkers(int parallelTopNMaxWorkers) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int parallelTopNMaxWorkers() {
        return parallelTopNMaxWorkers;
    }

    public PlannerSettings inSubqueryHashJoinThreshold(int inSubqueryHashJoinThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int inSubqueryHashJoinThreshold() {
        return inSubqueryHashJoinThreshold;
    }

    public PlannerSettings minCompetitiveTimestampOptimizationEnabled(boolean minCompetitiveTimestampOptimizationEnabled) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public boolean minCompetitiveTimestampOptimizationEnabled() {
        return minCompetitiveTimestampOptimizationEnabled;
    }

    public PlannerSettings minCompetitiveGlobalMergeEnabled(boolean minCompetitiveGlobalMergeEnabled) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public boolean minCompetitiveGlobalMergeEnabled() {
        return minCompetitiveGlobalMergeEnabled;
    }

    public PlannerSettings crossNodeTopKBoundEnabled(boolean crossNodeTopKBoundEnabled) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public boolean crossNodeTopKBoundEnabled() {
        return crossNodeTopKBoundEnabled;
    }

    public PlannerSettings minCompetitiveGlobalMergeBatchPages(int minCompetitiveGlobalMergeBatchPages) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int minCompetitiveGlobalMergeBatchPages() {
        return minCompetitiveGlobalMergeBatchPages;
    }

    public PlannerSettings minCompetitiveGlobalMergeMaxPendingKeys(int minCompetitiveGlobalMergeMaxPendingKeys) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int minCompetitiveGlobalMergeMaxPendingKeys() {
        return minCompetitiveGlobalMergeMaxPendingKeys;
    }

    public PlannerSettings aggregationPartitioningCountThreshold(int aggregationPartitioningCountThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    /**
     * The number of grouping keys threshold for an aggregation to switch to partitioning mode.
     * See {@link #AGG_PARTITIONING_COUNT_THRESHOLD}.
     */
    public int aggregationPartitioningCountThreshold() {
        return aggregationPartitioningCountThreshold;
    }

    public PlannerSettings aggregationPartitioningMemoryThreshold(ByteSizeValue aggregationPartitioningMemoryThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    /**
     * The estimated memory of grouping keys threshold for an aggregation to switch to partitioning mode.
     * See {@link #AGG_PARTITIONING_MEMORY_THRESHOLD}.
     */
    public ByteSizeValue aggregationPartitioningMemoryThreshold() {
        return aggregationPartitioningMemoryThreshold;
    }

    public PlannerSettings tsInfoSampleMinRows(int tsInfoSampleMinRows) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int tsInfoSampleMinRows() {
        return tsInfoSampleMinRows;
    }

    public PlannerSettings tsInfoSampleLimitMultiplier(int tsInfoSampleLimitMultiplier) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public int tsInfoSampleLimitMultiplier() {
        return tsInfoSampleLimitMultiplier;
    }

    public PlannerSettings tsInfoPartialEmitThreshold(ByteSizeValue tsInfoPartialEmitThreshold) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    public ByteSizeValue tsInfoPartialEmitThreshold() {
        return tsInfoPartialEmitThreshold;
    }

    public PlannerSettings wideRowPageSize(int wideRowPageSize) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    /**
     * See {@link #WIDE_ROW_PAGE_SIZE}.
     */
    public int wideRowPageSize() {
        return wideRowPageSize;
    }

    public PlannerSettings aggregationBlockHashRunCombineEnabled(boolean aggregationBlockHashRunCombineEnabled) {
        return new PlannerSettings(
            defaultDataPartitioning,
            docsThresholdForAutoPartitioning,
            valuesLoadingJumboSize,
            luceneTopNLimit,
            intermediateLocalRelationMaxSize,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            timeSeriesTargetChunkRows,
            reuseColumnLoadersThreshold,
            blockLoaderSizeOrdinals,
            blockLoaderSizeScript,
            maxKeywordSortFields,
            sourceReservationFactor,
            bytesRefRamOverestimateThreshold,
            bytesRefRamOverestimateFactor,
            docSequenceBytesRefFieldThreshold,
            parallelTopNPromotionThresholdRows,
            parallelTopNMaxWorkers,
            inSubqueryHashJoinThreshold,
            minCompetitiveTimestampOptimizationEnabled,
            minCompetitiveGlobalMergeEnabled,
            crossNodeTopKBoundEnabled,
            minCompetitiveGlobalMergeBatchPages,
            minCompetitiveGlobalMergeMaxPendingKeys,
            aggregationPartitioningCountThreshold,
            aggregationPartitioningMemoryThreshold,
            tsInfoSampleMinRows,
            tsInfoSampleLimitMultiplier,
            tsInfoPartialEmitThreshold,
            wideRowPageSize,
            aggregationBlockHashRunCombineEnabled
        );
    }

    /**
     * See {@link #AGG_BLOCK_HASH_RUN_COMBINE_ENABLED}.
     */
    public boolean aggregationBlockHashRunCombineEnabled() {
        return aggregationBlockHashRunCombineEnabled;
    }
}
