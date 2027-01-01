/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.compute.operator;

import org.apache.lucene.util.RamUsageEstimator;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.breaker.CircuitBreakingException;
import org.elasticsearch.common.bytes.PagedBytesBuilder;
import org.elasticsearch.common.bytes.PagedBytesCursor;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.io.stream.StreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BitArray;
import org.elasticsearch.compute.Describable;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.FilteredGroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.GroupRuns;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.GroupingAggregatorEvaluationContext;
import org.elasticsearch.compute.aggregation.GroupingAggregatorFunction;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.aggregation.blockhash.PartitionedBlockHash;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.IntArrayBlock;
import org.elasticsearch.compute.data.IntBigArrayBlock;
import org.elasticsearch.compute.data.IntBlock;
import org.elasticsearch.compute.data.IntVector;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.data.PartitionedAggregationBlock;
import org.elasticsearch.compute.spill.CreditBreaker;
import org.elasticsearch.compute.spill.FramedRunWriter;
import org.elasticsearch.compute.spill.QueryScope;
import org.elasticsearch.compute.spill.SpillStatus;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.ReleasableIterator;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.xcontent.ToXContent;
import org.elasticsearch.xcontent.XContentBuilder;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executor;
import java.util.function.Function;

import static java.util.Objects.requireNonNull;
import static java.util.stream.Collectors.joining;

/**
 * Aggregates input {@link Page}s into many output rows, grouping by some values.
 * <p>
 *     Receives input pages until we call {@link #finish()}, telling it
 *     there are no more pages. Each aggregation is an instance
 *     of {@link GroupingAggregatorFunction}.
 * </p>
 * <p>
 *     For
 *     {@snippet lang="esql" :
 *     | STATS MIN(discovered), MAX(discovered) BY class
 *     }
 *     this'd look like:
 * </p>
 * {@snippet lang="txt" :
 * Before first page:
 *                                     ┌─────────────────┬─────────────────┬──────────┐
 *                                     │ MIN(discovered) │ MAX(discovered) │ class    │
 *                                     ├─────────────────┼─────────────────┼──────────┤
 *                                     └─────────────────┴─────────────────┴──────────┘
 *
 * First page:
 * ┌──────┬──────────┬────────────┐    ┌─────────────────┬─────────────────┬──────────┐
 * │  ref │ class    │ discovered │    │ MIN(discovered) │ MAX(discovered) │ class    │
 * ├──────┼──────────┼────────────┤    ├─────────────────┼─────────────────┼──────────┤
 * │  079 │ Euclid   │ 1988-01-01 │ -> │ 1988-01-01      │ 1993-01-01      │ Euclid   │
 * │  173 │ Euclid   │ 1993-01-01 │    │ 1967-01-01      │ 1967-01-01      │ Keter    │
 * │ 1313 │ Keter    │ 1967-01-01 │    │ 1991-01-01      │ 1991-01-01      │ Safe     │
 * │ 1981 │ Safe     │ 1991-01-01 │    └─────────────────┴─────────────────┴──────────┘
 * └──────┴──────────┴────────────┘
 *
 * Second page:
 * ┌──────┬──────────┬────────────┐    ┌─────────────────┬─────────────────┬──────────┐
 * │  ref │ class    │ discovered │    │ MIN(discovered) │ MAX(discovered) │ class    │
 * ├──────┼──────────┼────────────┤    ├─────────────────┼─────────────────┼──────────┤
 * │ 2317 │ Keter    │ 1922-01-01 │ -> │ 1988-01-01      │ 2010-01-01      │ Euclid   │
 * │ 2639 │ Euclid   │ 2010-01-01 │    │ 1922-01-01      │ 2016-04-28      │ Keter    │
 * │ 2935 │ Keter    │ 2016-04-28 │    │ 1991-01-01      │ 1991-01-01      │ Safe     │
 * │ 3000 │ Thaumiel │ 1971-01-01 │    │ 1971-01-01      │ 1971-01-01      │ Thaumiel │
 * └──────┴──────────┴────────────┘    └─────────────────┴─────────────────┴──────────┘
 *
 * Third page:
 * ┌──────┬──────────┬────────────┐    ┌─────────────────┬─────────────────┬──────────┐
 * │  ref │ class    │ discovered │    │ MIN(discovered) │ MAX(discovered) │ class    │
 * ├──────┼──────────┼────────────┤    ├─────────────────┼─────────────────┼──────────┤
 * │ 3001 │ Euclid   │ 2000-01-02 │ -> │ 1988-01-01      │ 2010-01-01      │ Euclid   │
 * │ 4999 │ Keter    │ 1998-11-27 │    │ 1922-01-01      │ 2016-04-28      │ Keter    │
 * │ 5000 │ Safe     │ 2020-12-04 │    │ 1991-01-01      │ 2020-12-04      │ Safe     │
 * └──────┴──────────┴────────────┘    │ 1971-01-01      │ 1971-01-01      │ Thaumiel │
 *                                     └─────────────────┴─────────────────┴──────────┘
 *
 * finish():
 *                                     ┌─────────────────┬─────────────────┬──────────┐
 *                                     │ MIN(discovered) │ MAX(discovered) │ class    │
 *                                     ├─────────────────┼─────────────────┼──────────┤
 *                                     │ 1988-01-01      │ 2010-01-01      │ Euclid   │
 *                                     │ 1922-01-01      │ 2016-04-28      │ Keter    │
 *                                     │ 1991-01-01      │ 2020-12-04      │ Safe     │
 *                                     │ 1971-01-01      │ 1971-01-01      │ Thaumiel │
 *                                     └─────────────────┴─────────────────┴──────────┘
 * }
 * <p>
 *     Aggregations can also filter which rows they receive using
 *     {@link FilteredGroupingAggregatorFunction}. In ESQL that looks like:
 *     {@snippet lang="esql" :
 *     | STATS min3 = MIN(discovered) WHERE LENGTH(ref) == 3,
 *             max3 = MAX(discovered) WHERE LENGTH(ref) == 3,
 *             min4 = MIN(discovered) WHERE LENGTH(ref) == 4
 *          BY class
 *     }
 *     this'd look like:
 * </p>
 * {@snippet lang="txt" :
 * Before first page:
 *                                     ┌────────────┬────────────┬────────────┬──────────┐
 *                                     │ min3       │ max3       │ min4       │ class    │
 *                                     ├────────────┼────────────┼────────────┼──────────┤
 *                                     └────────────┴────────────┴────────────┴──────────┘
 *
 * First page:
 * ┌──────┬──────────┬────────────┐    ┌────────────┬────────────┬────────────┬──────────┐
 * │  ref │ class    │ discovered │    │ min3       │ max3       │ min4       │ class    │
 * ├──────┼──────────┼────────────┤    ├────────────┼────────────┼────────────┼──────────┤
 * │  079 │ Euclid   │ 1988-01-01 │ -> │ 1988-01-01 │ 1993-01-01 │ null       │ Euclid   │
 * │  173 │ Euclid   │ 1993-01-01 │    │ null       │ null       │ 1967-01-01 │ Keter    │
 * │ 1313 │ Keter    │ 1967-01-01 │    │ null       │ null       │ 1991-01-01 │ Safe     │
 * │ 1981 │ Safe     │ 1991-01-01 │    └────────────┴────────────┴────────────┴──────────┘
 * └──────┴──────────┴────────────┘
 *
 * Second page:
 * ┌──────┬──────────┬────────────┐    ┌────────────┬────────────┬────────────┬──────────┐
 * │  ref │ class    │ discovered │    │ min3       │ max3       │ min4       │ class    │
 * ├──────┼──────────┼────────────┤    ├────────────┼────────────┼────────────┼──────────┤
 * │ 2317 │ Keter    │ 1922-01-01 │ -> │ 1988-01-01 │ 1993-01-01 │ 2010-01-01 │ Euclid   │
 * │ 2639 │ Euclid   │ 2010-01-01 │    │ null       │ null       │ 1922-01-01 │ Keter    │
 * │ 2935 │ Keter    │ 2016-04-28 │    │ null       │ null       │ 1991-01-01 │ Safe     │
 * │ 3000 │ Thaumiel │ 1971-01-01 │    │ null       │ null       │ 1971-01-01 │ Thaumiel │
 * └──────┴──────────┴────────────┘    └────────────┴────────────┴────────────┴──────────┘
 *
 * Third page:
 * ┌──────┬──────────┬────────────┐    ┌────────────┬────────────┬────────────┬──────────┐
 * │  ref │ class    │ discovered │    │ min3       │ max3       │ min4       │ class    │
 * ├──────┼──────────┼────────────┤    ├────────────┼────────────┼────────────┼──────────┤
 * │ 3001 │ Euclid   │ 2000-01-02 │ -> │ 1988-01-01 │ 1993-01-01 │ 2000-01-02 │ Euclid   │
 * │ 4999 │ Keter    │ 1998-11-27 │    │ null       │ null       │ 1922-01-01 │ Keter    │
 * │ 5000 │ Safe     │ 2020-12-04 │    │ null       │ null       │ 1991-01-01 │ Safe     │
 * └──────┴──────────┴────────────┘    │ null       │ null       │ 1971-01-01 │ Thaumiel │
 *                                     └────────────┴────────────┴────────────┴──────────┘
 *
 * finish():
 *                                     ┌────────────┬────────────┬────────────┬──────────┐
 *                                     │ min3       │ max3       │ min4       │ class    │
 *                                     ├────────────┼────────────┼────────────┼──────────┤
 *                                     │ 1988-01-01 │ 1993-01-01 │ 2000-01-02 │ Euclid   │
 *                                     │ null       │ null       │ 1922-01-01 │ Keter    │
 *                                     │ null       │ null       │ 1991-01-01 │ Safe     │
 *                                     │ null       │ null       │ 1971-01-01 │ Thaumiel │
 *                                     └────────────┴────────────┴────────────┴──────────┘
 * }
 */
public class HashAggregationOperator implements Operator {

    public static final int DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD = 100_000;
    public static final double DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD = 0.1;
    public static final long DEFAULT_PARTITIONING_MEMORY_THRESHOLD = 16 * 1024 * 1024L;
    public static final int DEFAULT_PARTITIONING_NUM_KEYS_THRESHOLD = 100_000;

    // TODO: Push down LIMIT only
    public record TopAggregation(int aggregatorIndex, boolean asc, int limit, boolean hasTieBreaker) {}

    public record ParallelConfig(
        Executor executor,
        int numWorkers,
        int pagesPerWorker,
        int partitionKeysThreshold,
        long partitioningMemoryThreshold
    ) {
        public ParallelConfig(Executor executor, int numWorkers, int pagesPerWorker, int partitionKeysThreshold) {
            this(executor, numWorkers, pagesPerWorker, partitionKeysThreshold, Long.MAX_VALUE);
        }
    }

    /**
     * Builder for {@link HashAggregationOperator}. {@link #groups(List)}, {@link #mode(AggregatorMode)},
     * and {@link #aggregators(List)} are required. The other parameters default to reasonable values
     * <strong>for tests</strong>. In production, set them all.
     */
    public static class Builder {
        private List<BlockHash.GroupSpec> groups;
        private AggregatorMode aggregatorMode;
        private List<GroupingAggregator.Factory> aggregators;
        private int partialEmitKeysThreshold = DEFAULT_PARTIAL_EMIT_KEYS_THRESHOLD;
        private double partialEmitUniquenessThreshold = DEFAULT_PARTIAL_EMIT_UNIQUENESS_THRESHOLD;
        private int maxPageSize = Operator.TARGET_PAGE_SIZE / Long.SIZE;
        private int aggregationBatchSize = Operator.TARGET_PAGE_SIZE / Long.SIZE;
        private AnalysisRegistry analysisRegistry;
        private TopAggregation topAggregation;
        private boolean allowPartitionedOutput;
        private ParallelConfig parallelConfig;
        private boolean runCombineEnabled = true;

        public Builder groups(List<BlockHash.GroupSpec> groups) {
            this.groups = groups;
            return this;
        }

        public Builder mode(AggregatorMode aggregatorMode) {
            this.aggregatorMode = aggregatorMode;
            return this;
        }

        public Builder aggregators(List<GroupingAggregator.Factory> aggregators) {
            this.aggregators = aggregators;
            return this;
        }

        public Builder partialEmit(int keysThreshold, double uniquenessThreshold) {
            this.partialEmitKeysThreshold = keysThreshold;
            this.partialEmitUniquenessThreshold = uniquenessThreshold;
            return this;
        }

        public Builder maxPageSize(int maxPageSize) {
            this.maxPageSize = maxPageSize;
            return this;
        }

        public Builder aggregationBatchSize(int aggregationBatchSize) {
            this.aggregationBatchSize = aggregationBatchSize;
            return this;
        }

        public Builder analysisRegistry(AnalysisRegistry analysisRegistry) {
            this.analysisRegistry = analysisRegistry;
            return this;
        }

        public Builder topAggregation(TopAggregation topAggregation) {
            this.topAggregation = topAggregation;
            return this;
        }

        public Builder parallelConfig(ParallelConfig parallelConfig) {
            this.parallelConfig = parallelConfig;
            return this;
        }

        public Builder allowPartitionedOutput(boolean allowPartitionedOutput) {
            this.allowPartitionedOutput = allowPartitionedOutput;
            return this;
        }

        public Builder runCombineEnabled(boolean runCombineEnabled) {
            this.runCombineEnabled = runCombineEnabled;
            return this;
        }

        public Factory build() {
            return new Factory(this);
        }
    }

    public static class Factory implements OperatorFactory {
        private final List<BlockHash.GroupSpec> groups;
        private final AggregatorMode aggregatorMode;
        private final List<GroupingAggregator.Factory> aggregators;
        private final int partialEmitKeysThreshold;
        private final double partialEmitUniquenessThreshold;
        private final int maxPageSize;
        private final int aggregationBatchSize;
        private final AnalysisRegistry analysisRegistry;
        private final TopAggregation topAggregation;
        private final ParallelConfig parallelConfig;
        private final boolean allowPartitionedOutput;
        private final boolean runCombineEnabled;
        /** Whether an operator of this factory may freeze, as far as the plan says: {@link #reservesMemory}. */
        private final boolean mayFreeze;

        protected Factory(Builder builder) {
            this.groups = requireNonNull(builder.groups, "groups");
            this.aggregatorMode = requireNonNull(builder.aggregatorMode, "aggregatorMode");
            this.aggregators = requireNonNull(builder.aggregators, "aggregators");
            this.partialEmitKeysThreshold = builder.partialEmitKeysThreshold;
            this.partialEmitUniquenessThreshold = builder.partialEmitUniquenessThreshold;
            this.maxPageSize = builder.maxPageSize;
            this.aggregationBatchSize = builder.aggregationBatchSize;
            this.analysisRegistry = builder.analysisRegistry;
            this.topAggregation = builder.topAggregation;
            this.parallelConfig = builder.parallelConfig;
            this.allowPartitionedOutput = builder.allowPartitionedOutput;
            this.runCombineEnabled = builder.runCombineEnabled;
            this.mayFreeze = planMayFreeze();
        }

        /**
         * The conditions of {@link HashAggregationOperator#freezeEligible}, asked of the plan rather than of an
         * operator: the hash through its group specs and the functions through their factories, none of them built.
         * An aggregation over partial input whose functions all keep a bounded state, and which does not partition:
         * one that does leaves spilling to the parallel operator. A top-N pushed into it changes nothing of that.
         */
        private boolean planMayFreeze() {
            if (aggregatorMode.isInputPartial() == false || groups.stream().anyMatch(BlockHash.GroupSpec::isCategorize)) {
                return false;
            }
            boolean partitions = parallelConfig != null
                && PartitionedBlockHash.supportPartitioning()
                && BlockHash.buildsPartitioned(groups)
                && aggregators.stream().allMatch(GroupingAggregator.Factory::supportsPartitioning);
            return partitions == false && aggregators.stream().allMatch(GroupingAggregator.Factory::freezeEligible);
        }

        public TopAggregation topAggregation() {
            return topAggregation;
        }

        public boolean runCombineEnabled() {
            return runCombineEnabled;
        }

        @Override
        public final HashAggregationOperator get(DriverContext driverContext) {
            if (groups.stream().anyMatch(BlockHash.GroupSpec::isCategorize)) {
                return new HashAggregationOperator(
                    aggregatorMode,
                    aggregators,
                    dc -> wrapBlockHash(
                        dc,
                        BlockHash.buildCategorizeBlockHash(
                            groups,
                            aggregatorMode,
                            dc.blockFactory(),
                            analysisRegistry,
                            maxPageSize,
                            runCombineEnabled
                        )
                    ),
                    Integer.MAX_VALUE, // disable partial emit for CATEGORIZE. it doesn't support it.
                    1.0,
                    Integer.MAX_VALUE, // disable splitting aggs pages for CATEGORIZE. it doesn't support it.
                    topAggregation,
                    driverContext,
                    parallelConfig,
                    allowPartitionedOutput
                );
            }
            return new HashAggregationOperator(
                aggregatorMode,
                aggregators,
                dc -> wrapBlockHash(dc, BlockHash.build(groups, dc.blockFactory(), aggregationBatchSize, false, runCombineEnabled)),
                partialEmitKeysThreshold,
                partialEmitUniquenessThreshold,
                maxPageSize,
                topAggregation,
                driverContext,
                parallelConfig,
                allowPartitionedOutput,
                // the specs make the operator one that may freeze: only where its driver was given a credit to reserve on
                mayFreeze ? groups : null,
                0,
                0
            );
        }

        protected BlockHash wrapBlockHash(DriverContext driverContext, BlockHash hash) {
            return hash;
        }

        /**
         * True where the operator may freeze: once armed it keeps a page's growth reserved, and its driver needs the
         * credit breaker to reserve on. An operator that cannot freeze reserves nothing, and its driver allocates as
         * it does without a scope.
         */
        @Override
        public boolean reservesMemory() {
            return mayFreeze;
        }

        @Override
        public final String describe() {
            return "HashAggregationOperator[mode = "
                + "<not-needed>"
                + ", aggs = "
                + aggregators.stream().map(Describable::describe).collect(joining(", "))
                + "]";
        }
    }

    protected final Function<DriverContext, BlockHash> blockHashSupplier;
    protected final AggregatorMode aggregatorMode;
    protected final List<GroupingAggregator.Factory> aggregatorFactories;
    protected final List<GroupingAggregator> aggregators;
    protected final int partialEmitKeysThreshold;
    protected final double partialEmitUniquenessThreshold;

    protected final DriverContext driverContext;
    private final boolean supportPartitioning;
    private int partitioningRowThreshold;
    private long partitioningMemoryThreshold;
    private final ParallelConfig parallelConfig;

    // The blockHash and aggregators can be re-initialized when partial results are emitted periodically
    protected BlockHash blockHash;
    private boolean finished;
    protected ReleasableIterator<Page> output;
    private Page pendingInputPage;

    /**
     * Maximum number of rows per output page.
     */
    private final int maxPageSize;

    /**
     * Nanoseconds this operator has spent hashing grouping keys.
     */
    private long hashNanos;
    /**
     * Nanoseconds this operator has spent running the aggregations.
     */
    private long aggregationNanos;
    /**
     * Count of pages this operator has processed.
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

    /**
     * Total nanos for emitting the output
     */
    protected long emitNanos;

    protected long emitCount;

    private final TopAggregation topAggregation;
    /**
     * The query's scope while it may still lower the threshold this operator partitions at: one that spills, for an
     * operator whose partitions a registry can write. Null without one, for a worker, whose context has no scope, and
     * once the threshold is lowered: {@link #partitioningThresholdReached} then asks nothing.
     */
    @Nullable
    private QueryScope sliceScope;
    private final boolean partitionedPartialOutput;
    private boolean emittedPartitionedOutput;
    final List<PartitionedAggregationBlock> partitionedAggregationBlocks = new ArrayList<>();

    protected long rowsAddedInCurrentBatch;

    // ---- spilling: the freeze route; every field below is the driver thread's
    /** The group specs, which the route's key encoder needs; an operator built without them stays resident. */
    @Nullable
    private final List<BlockHash.GroupSpec> groups;
    /** The query's scope when it spills and this operator may freeze, null otherwise: today's paths then run untouched. */
    @Nullable
    private final QueryScope scope;
    /** The overflow and the replay, present exactly when {@link #scope} is. */
    @Nullable
    private final SpillReplay spill;
    /** The driver's credit, which an armed operator keeps a page's growth reserved on; null without {@link #scope}. */
    @Nullable
    private final CreditBreaker credit;
    /** Whether this operator reserved on {@link #credit} and has not given the rest back. */
    private boolean reserved;
    private final int depth;
    private final int seed;
    /** The groups present at the freeze: a looked-up id outside this set is a key the hash reserved, not one it holds. */
    @Nullable
    private BitArray frozenGroups;
    @Nullable
    private GroupKeyEncoder keyEncoder;
    /** A page admitted after the freeze while the writer was still being created; routed when it exists. */
    @Nullable
    private Page held;
    /**
     * The pages routed since the last flush that have rows for the run, each with those rows' positions by partition;
     * null until the first of them. See {@link #flushRouted}.
     */
    @Nullable
    private List<RoutedPage> routed;
    /** The bytes of the blocks of {@link #routed} and of the positions kept with them. */
    private long routedBytes;
    /** What {@link #routedBytes} reaches before the pages are flushed; set at the freeze. */
    private long routedCapBytes;
    private long groupsFrozen;
    /**
     * The most a frozen operator keeps of routed pages before it gathers their rows for the run, unless a sixteenth of
     * the query's budget is less.
     */
    private static final long ROUTED_CAP_BYTES = ByteSizeValue.ofMb(1).getBytes();
    /** Where the lookup of a page after the freeze chunks its ids. */
    private static final ByteSizeValue LOOKUP_TARGET_BYTES = ByteSizeValue.ofBytes(Operator.TARGET_PAGE_SIZE);

    /**
     * Build the operator. Instead of calling this directly, build the {@link Builder},
     * then the {@link Builder#build()} then {@link Factory#get}. An operator built this way, without its group
     * specs, keeps every group resident.
     */
    public HashAggregationOperator(
        AggregatorMode aggregatorMode,
        List<GroupingAggregator.Factory> aggregatorFactories,
        Function<DriverContext, BlockHash> blockHashSupplier,
        int partialEmitKeysThreshold,
        double partialEmitUniquenessThreshold,
        int maxPageSize,
        TopAggregation topAggregation,
        DriverContext driverContext,
        ParallelConfig parallelConfig,
        boolean allowPartitionedOutput
    ) {
        this(
            aggregatorMode,
            aggregatorFactories,
            blockHashSupplier,
            partialEmitKeysThreshold,
            partialEmitUniquenessThreshold,
            maxPageSize,
            topAggregation,
            driverContext,
            parallelConfig,
            allowPartitionedOutput,
            null,
            0,
            0
        );
    }

    /**
     * @param groups the group specs, for the freeze route's key encoder; null keeps the operator resident
     * @param depth how many freezes this operator's input went through already; zero for the planned operator
     * @param seed changes the partition routing at each depth, so a partition that freezes again splits differently
     */
    @SuppressWarnings("this-escape")
    HashAggregationOperator(
        AggregatorMode aggregatorMode,
        List<GroupingAggregator.Factory> aggregatorFactories,
        Function<DriverContext, BlockHash> blockHashSupplier,
        int partialEmitKeysThreshold,
        double partialEmitUniquenessThreshold,
        int maxPageSize,
        TopAggregation topAggregation,
        DriverContext driverContext,
        ParallelConfig parallelConfig,
        boolean allowPartitionedOutput,
        @Nullable List<BlockHash.GroupSpec> groups,
        int depth,
        int seed
    ) {
        if (partialEmitKeysThreshold <= 0) {
            throw new IllegalArgumentException("partialEmitKeysThreshold must be greater than 0; got " + partialEmitKeysThreshold);
        }
        this.aggregatorMode = aggregatorMode;
        this.partialEmitKeysThreshold = partialEmitKeysThreshold;
        this.partialEmitUniquenessThreshold = partialEmitUniquenessThreshold;
        this.maxPageSize = maxPageSize;
        this.driverContext = driverContext;
        this.aggregatorFactories = aggregatorFactories;
        this.blockHashSupplier = blockHashSupplier;
        this.aggregators = new ArrayList<>();
        this.topAggregation = topAggregation;
        this.parallelConfig = parallelConfig;
        this.partitioningRowThreshold = parallelConfig != null ? parallelConfig.partitionKeysThreshold : Integer.MAX_VALUE;
        this.partitioningMemoryThreshold = parallelConfig != null ? parallelConfig.partitioningMemoryThreshold : Long.MAX_VALUE;
        this.groups = groups;
        this.depth = depth;
        this.seed = seed;
        boolean success = false;
        try {
            this.blockHash = blockHashSupplier.apply(driverContext);
            for (GroupingAggregator.Factory a : aggregatorFactories) {
                var groupingAggregator = a.apply(driverContext);
                assert groupingAggregator.mode() == aggregatorMode : groupingAggregator.mode() + " != " + aggregatorMode;
                this.aggregators.add(groupingAggregator);
            }
            this.supportPartitioning = parallelConfig != null
                && blockHash instanceof PartitionedBlockHash
                && PartitionedBlockHash.supportPartitioning()
                && aggregators.stream().allMatch(a -> a.aggregatorFunction().supportPartitioning(a.mode()));
            this.partitionedPartialOutput = this.supportPartitioning && allowPartitionedOutput && aggregatorMode.isOutputPartial();
            QueryScope queryScope = driverContext.queryScope();
            this.sliceScope = supportPartitioning && SpillReplay.applies(queryScope) && partitionCodecs() ? queryScope : null;
            if (this.sliceScope != null) {
                // one of the planned operators the scope's own-state minimum is shared among, as an operator that
                // freezes is through its replay: it asks the scope, with what its batch holds, when the batch is to
                // be a share of the budget, see #batchBytesOrSplitDue. The data drivers of a query run one each, and
                // the minimum as configured, for one operator, is more than each of them ever holds on a small node.
                // A parallel operator's workers and its decoder have no scope and are not counted
                this.sliceScope.countSpiller();
            }
            this.scope = groups != null && SpillReplay.applies(queryScope) && freezeEligible() ? queryScope : null;
            // the replay's host is this operator; it reads nothing of it before the constructor is done
            this.spill = this.scope == null
                ? null
                : new SpillReplay(driverContext, this.scope, new ReplayHost(), "hash-aggregation", depth, seed);
            this.credit = this.scope == null ? null : driverContext.queryView();
            success = true;
        } finally {
            if (success == false) {
                close();
            }
        }
    }

    HashAggregationOperator spawnWorker() {
        assert parallelConfig != null : "parallel config is not set for workers";
        DriverContext mainDriverContext = this.driverContext;
        var workerBlockFactory = mainDriverContext.createChildBlockFactory();
        boolean success = false;
        try {
            var workerDriverContext = new DriverContext(
                mainDriverContext.bigArrays(),
                workerBlockFactory,
                mainDriverContext.localBreakerSettings()
            );
            // before the operator is built: one whose constructor fails closes itself, which removes the action, and a
            // finished driver refuses here with nothing built. The decoder of a spilling registry is built when it is
            // armed, when the workers hold actions the count must not lose
            mainDriverContext.addAsyncAction();
            HashAggregationOperator operator = new HashAggregationOperator(
                aggregatorMode,
                aggregatorFactories,
                blockHashSupplier,
                partialEmitKeysThreshold,
                partialEmitUniquenessThreshold,
                maxPageSize,
                topAggregation,
                workerDriverContext,
                parallelConfig,
                false
            ) {
                @Override
                public void close() {
                    Releasables.close(
                        super::close,
                        () -> mainDriverContext.releaseChildBlockFactory(workerBlockFactory),
                        mainDriverContext::removeAsyncAction
                    );
                }
            };
            // a worker's context has no query scope: it splits at the threshold this operator chose for the query
            operator.partitioningMemoryThreshold = partitioningMemoryThreshold;
            success = true;
            return operator;
        } finally {
            if (success == false) {
                mainDriverContext.releaseChildBlockFactory(workerBlockFactory);
            }
        }
    }

    @Override
    public Operator tryPromote(DriverContext driverContext) {
        // an operator that may freeze does not partition, so neither condition holds for it: a promotion could not
        // take over rows on disk
        if (partitionedAggregationBlocks.isEmpty() == false
            || (supportPartitioning && aggregatorMode.isOutputPartial() == false && shouldPromoteToParallel())) {
            var parallelOp = new ParallelHashAggregationOperator(parallelConfig, this);
            Releasables.close(this);
            return parallelOp;
        }
        return this;
    }

    @Override
    public boolean needsInput() {
        return output == null
            && pendingInputPage == null
            && finished == false
            && held == null
            && (spill == null || spill.appendsBlocked().listener().isDone());
    }

    /** Which of the conditions of {@link #needsInput} do not hold, for the message of a page handed over regardless. */
    private String inputState() {
        return "output pending ["
            + (output != null)
            + "], input pending ["
            + (pendingInputPage != null)
            + "], finishing ["
            + finished
            + "], page held ["
            + (held != null)
            + "], appends blocked ["
            + (spill != null && spill.appendsBlocked().listener().isDone() == false)
            + "]";
    }

    @Override
    public void addInput(Page page) {
        // will be promoted to the parallel operator
        if (page.getBlockCount() == 1 && page.getBlock(0) instanceof PartitionedAggregationBlock pb) {
            if (spill != null) {
                // only an operator whose functions all partition sends them, and its receiver partitions as well
                page.releaseBlocks();
                throw new IllegalStateException("an aggregation that may freeze received partitioned blocks");
            }
            pb.mustIncRef();
            partitionedAggregationBlocks.add(pb);
            page.close();
            return;
        }
        // the appends bound is advisory: the driver consults it through needsInput before it hands a page over, and a
        // page handed over is routed or held whatever the count stands at, so the operator never refuses one over it
        if (output != null || pendingInputPage != null || finished || held != null) {
            // built only for a page refused: the test runs on every page. Without a scope that spills, nothing is held and
            // the state is main's, and so is the message
            throw new IllegalArgumentException(
                spill == null ? "Operator is already finishing" : "Operator cannot take input: " + inputState()
            );
        }
        requireNonNull(page, "page is null");
        if (spill != null) {
            addInputSpilling(page, false);
            return;
        }
        addInputResident(page);
    }

    private void addInputResident(Page page) {
        final boolean toEmit;
        boolean success = false;
        try {
            toEmit = canEmitCurrentBatchPeriodically() && periodicEmitThresholdReached() && prepareForPeriodicEmit(page);
            success = true;
        } finally {
            if (success == false) {
                page.releaseBlocks();
            }
        }
        if (toEmit) {
            pendingInputPage = page;
            emit();
        } else {
            processInputPage(page);
        }
    }

    private void processInputPage(Page page) {
        try {
            maybeReinitializeAfterPeriodicallyEmitted();
            List<GroupingAggregatorFunction.AddInput> prepared = new ArrayList<>(aggregators.size());
            class AddInput implements GroupingAggregatorFunction.AddInput {
                long hashStart;
                long aggStart;

                @Override
                public void add(int positionOffset, IntArrayBlock groupIds) {
                    startAggEndHash();
                    for (GroupingAggregatorFunction.AddInput p : prepared) {
                        p.add(positionOffset, groupIds);
                    }
                    end();
                }

                @Override
                public void add(int positionOffset, IntBigArrayBlock groupIds) {
                    startAggEndHash();
                    for (GroupingAggregatorFunction.AddInput p : prepared) {
                        p.add(positionOffset, groupIds);
                    }
                    end();
                }

                @Override
                public void add(int positionOffset, IntVector groupIds) {
                    startAggEndHash();
                    assert assertGroupAssignments(page, positionOffset, groupIds);
                    for (GroupingAggregatorFunction.AddInput p : prepared) {
                        p.add(positionOffset, groupIds);
                    }
                    end();
                }

                /**
                 * The sort-aware hash calls this instead of {@link #add(int, IntVector)} when it split its group ids into
                 * runs. Every aggregator gets the same ids either way: the ones that can combine a run at a time do, and
                 * the rest expand the runs.
                 */
                @Override
                public void addRuns(int positionOffset, GroupRuns runs) {
                    startAggEndHash();
                    for (GroupingAggregatorFunction.AddInput p : prepared) {
                        p.addRuns(positionOffset, runs);
                    }
                    end();
                }

                private void startAggEndHash() {
                    aggStart = System.nanoTime();
                    hashNanos += aggStart - hashStart;
                }

                private void end() {
                    hashStart = System.nanoTime();
                    aggregationNanos += hashStart - aggStart;
                }

                @Override
                public void close() {
                    Releasables.closeExpectNoException(Releasables.wrap(prepared));
                }
            }
            try (AddInput add = new AddInput()) {
                final long aggsPrepareStart = System.nanoTime();
                for (GroupingAggregator aggregator : aggregators) {
                    GroupingAggregatorFunction.AddInput p = aggregator.prepareProcessPage(blockHash, page);
                    if (p != null) {
                        prepared.add(p);
                    }
                }
                // TODO we can skip the page *entirely* if we know we don't need "empty" results.
                add.hashStart = System.nanoTime();
                // Count aggregation preparation time toward aggregation time
                aggregationNanos += add.hashStart - aggsPrepareStart;
                blockHash.add(page, add);
                hashNanos += System.nanoTime() - add.hashStart;
            }
            rowsAddedInCurrentBatch += page.getPositionCount();
        } finally {
            pagesProcessed++;
            rowsReceived += page.getPositionCount();
            page.releaseBlocks();
        }
    }

    @Override
    public Page getOutput() {
        Page out = nextOutputPage();
        if (out == null) {
            if (pendingInputPage != null) {
                try {
                    if (spill == null) {
                        processInputPage(pendingInputPage);
                    } else {
                        addInputSpilling(pendingInputPage, true);
                    }
                } finally {
                    this.pendingInputPage = null;
                }
                // a page its safe point froze on and held waits for the writer: the route emits once it has gone
                if (finished && held == null) {
                    releaseReserve();
                    emit();
                    out = nextOutputPage();
                }
            }
            if (out == null && spill != null) {
                out = outputSpilling();
            }
        }
        return out;
    }

    private Page nextOutputPage() {
        if (output == null) {
            return null;
        }
        if (output.hasNext() == false) {
            output.close();
            output = null;
            return null;
        }
        Page p = output.next();
        rowsEmitted += p.getPositionCount();
        return p;
    }

    @Override
    public void finish() {
        if (finished) {
            return;
        }
        finished = true;
        // a page held for the writer has rows of the frozen groups to merge first: the route emits once it has gone
        if (pendingInputPage == null && held == null) {
            releaseReserve();
            emit();
        }
        if (spill != null) {
            if (held == null) {
                // the input has ended: what waits to be gathered is the last of the run
                flushRouted();
            }
            spill.maybeStartFinishing(true, held != null);
        }
    }

    private void maybeReinitializeAfterPeriodicallyEmitted() {
        if (rowsReceived > 0 && rowsAddedInCurrentBatch == 0) {
            clearCurrentBatch();
        }
    }

    void clearCurrentBatch() {
        rowsAddedInCurrentBatch = 0;
        if (blockHash instanceof PartitionedBlockHash partitionedBlockHash) {
            partitionedBlockHash.clear();
        } else {
            blockHash.close();
            blockHash = null;
            blockHash = blockHashSupplier.apply(driverContext);
        }
        for (int i = 0; i < aggregators.size(); i++) {
            Releasables.close(aggregators.set(i, aggregatorFactories.get(i).apply(driverContext)));
        }
    }

    protected void emit() {
        if (rowsAddedInCurrentBatch == 0) {
            return;
        }
        long startInNanos = System.nanoTime();
        PreparedForEvaluation prepared = null;
        try {
            if (shouldEmitPartitionedPartialOutput()) {
                var partitionedBlock = PartitionedHashAggregations.splitToPartitionedBlock(driverContext.breaker(), this);
                output = ReleasableIterator.single(new Page(partitionedBlock));
                emittedPartitionedOutput = true;
            } else {
                int[] aggBlockCounts = aggregators.stream().mapToInt(GroupingAggregator::evaluateBlockCount).toArray();
                prepared = new PreparedForEvaluation();
                if (prepared.selected.keys.getPositionCount() <= maxPageSize) {
                    output = ReleasableIterator.single(prepared.buildPage(prepared.selected, aggBlockCounts));
                } else {
                    output = new MultiPageResult(prepared, aggBlockCounts);
                    prepared = null; // Prepared has moved into the output
                }
            }
        } finally {
            rowsAddedInCurrentBatch = 0;
            Releasables.close(prepared);
            emitNanos += System.nanoTime() - startInNanos;
            emitCount++;
        }
    }

    private boolean shouldEmitPartitionedPartialOutput() {
        if (partitionedPartialOutput == false) {
            return false;
        }
        // Once partitioned, keep subsequent output partitioned.
        if (emittedPartitionedOutput) {
            return true;
        }
        // A single group cannot benefit from parallel fan-out; keep it unpartitioned.
        if (blockHash.numKeys() <= 1) {
            return false;
        }
        // Partition when the current batch reaches the threshold.
        if (partitioningThresholdReached()) {
            return true;
        }
        // For the final batch, partition at 75% of the threshold.
        return finished
            && (blockHash.numKeys() >= Math.toIntExact((partitioningRowThreshold * 3L + 3L) / 4L)
                || estimatedBytesForPartitioning() >= partitioningMemoryThreshold - partitioningMemoryThreshold / 4);
    }

    /**
     * Customize the {@code selected} groupIds that are sent to the agg's
     * {@link GroupingAggregatorFunction#prepareEvaluateIntermediate} and
     * {@link GroupingAggregatorFunction#prepareEvaluateFinal}. TSDB uses
     * this to do less work later on.
     */
    protected IntVector customizeSelected(GroupingAggregator aggregator, IntVector selected) {
        selected.incRef();
        return selected;
    }

    protected boolean assertGroupAssignments(Page page, int positionOffset, IntVector groupIds) {
        return true;
    }

    /**
     * Selects which group ids ("keys") to emit, given the full set of non-empty groups. The default emits every group.
     * Subclasses can override to emit a subset: the time-series operator emits only the groups aligned to the output
     * time bucket, while still exposing the full group set to window aggregators through the evaluation context.
     * <p>
     * The returned vector is owned by the caller. {@code allKeys} remains owned by the caller and is released right after
     * this method returns, so an implementation that needs to retain it (e.g. by stashing it in {@code ctx}) must
     * increment its reference count.
     */
    protected IntVector selectedKeysForEmit(GroupingAggregatorEvaluationContext ctx, IntVector allKeys) {
        allKeys.incRef();
        return allKeys;
    }

    /**
     * Whether the current batch may be emitted before the incoming page is added to it. Partial output can always be
     * emitted early because the final aggregation re-merges groups that span batches.
     */
    protected boolean canEmitCurrentBatchPeriodically() {
        return aggregatorMode.isOutputPartial();
    }

    private boolean prepareForPeriodicEmit(Page incomingPage) {
        for (GroupingAggregator aggregator : aggregators) {
            if (aggregator.aggregatorFunction().prepareForPeriodicEmit(incomingPage) == false) {
                return false;
            }
        }
        return true;
    }

    private boolean periodicEmitThresholdReached() {
        if (spill != null && spill.frozen()) {
            // the frozen groups are what the route keeps resident; an emit would drop them and route every row
            return false;
        }
        if (rowsAddedInCurrentBatch == 0) {
            return false;
        }
        final int numKeys = blockHash.numKeys();
        if (partitionedPartialOutput) {
            return numKeys > 1 && partitioningThresholdReached();
        } else {
            if (numKeys < partialEmitKeysThreshold) {
                return false;
            }
            return rowsAddedInCurrentBatch * partialEmitUniquenessThreshold <= numKeys;
        }
    }

    protected GroupingAggregatorEvaluationContext evaluationContext(BlockHash blockHash) {
        return new GroupingAggregatorEvaluationContext(driverContext);
    }

    private boolean shouldPromoteToParallel() {
        return blockHash.numKeys() > 1 && (partitioningThresholdReached() || finalStatePromotionThresholdReached());
    }

    private boolean finalStatePromotionThresholdReached() {
        if (aggregatorMode.isInputPartial() == false || aggregatorMode.isOutputPartial() || partitioningMemoryThreshold == Long.MAX_VALUE) {
            return false;
        }
        return estimatedAggregatorStateBytesForPartitioning() >= Math.max(1L, partitioningMemoryThreshold / 8);
    }

    /**
     * Whether the batch is to be partitioned, asked with every page. Under a query that spills it is also where the
     * scope is asked, with the bytes estimated for the answer anyway, whether it arms an operator holding as much: a
     * batch is split, into a copy, before it can spill, and both must fit while the workers hold theirs, so from
     * then on the batch is a share of the budget, which the workers inherit from {@link #spawnWorker}. Until then
     * the thresholds are the configured ones, as without a scope. The registry asks the scope again when it is built,
     * and is not armed when that answer is no, the decoder refused or the query's count lower by then: the workers
     * split at the share all the same, which is what the arming a later page brings needs of them.
     */
    boolean partitioningThresholdReached() {
        return batchBytesOrSplitDue() == SPLIT_DUE;
    }

    /** The answer of {@link #batchBytesOrSplitDue} for a batch that is to be partitioned. */
    static final long SPLIT_DUE = Long.MIN_VALUE;

    /**
     * {@link #partitioningThresholdReached} with the estimate it is made from: {@link #SPLIT_DUE} when the batch is to
     * be partitioned, and otherwise the bytes estimated for it, for a worker that tells its registry what its batch
     * holds with every page and is not to walk the aggregators' estimates a second time for it.
     */
    long batchBytesOrSplitDue() {
        if (blockHash.numKeys() >= partitioningRowThreshold) {
            return SPLIT_DUE;
        }
        long bytes = estimatedBytesForPartitioning();
        if (sliceScope != null && sliceScope.mayArm(bytes)) {
            capSplitThreshold(PartitionedHashAggregations.spillSplitThreshold(sliceScope.budgetBytes(), parallelConfig.numWorkers()));
            sliceScope = null;
        }
        return bytes >= partitioningMemoryThreshold ? SPLIT_DUE : bytes;
    }

    /**
     * Lowers the memory threshold a batch is split at, never raising it: a worker's, when its registry is armed.
     */
    void capSplitThreshold(long memoryThreshold) {
        partitioningMemoryThreshold = Math.min(partitioningMemoryThreshold, memoryThreshold);
    }

    /**
     * Raises the thresholds a batch is split at, never lowering them: the registry calls it with every batch it writes
     * to disk, so that a generation is a share of the query's budget from then on, which bounds how many there are.
     * The memory threshold becomes {@code memoryThreshold}, the share, and the key count as many keys of
     * {@code keyBytes} as the share holds: the configured count would close a batch of small groups long before it
     * is a share, whatever the budget.
     */
    void raiseSplitThresholds(long memoryThreshold, long keyBytes) {
        partitioningMemoryThreshold = Math.max(partitioningMemoryThreshold, memoryThreshold);
        partitioningRowThreshold = Math.clamp(memoryThreshold / Math.max(1, keyBytes), partitioningRowThreshold, Integer.MAX_VALUE);
    }

    /** The memory a batch is split at, for tests. */
    long partitioningMemoryThreshold() {
        return partitioningMemoryThreshold;
    }

    /** The keys a batch is split at, for tests. */
    int partitioningRowThreshold() {
        return partitioningRowThreshold;
    }

    /**
     * Whether the hash and every aggregator write and read back a partition, which a registry needs to spill.
     */
    boolean partitionCodecs() {
        return blockHash instanceof PartitionedBlockHash hash
            && hash.supportsPartitionCodec()
            && aggregators.stream().allMatch(a -> a.aggregatorFunction().supportsPartitionCodec());
    }

    long estimatedBytesForPartitioning() {
        if (blockHash instanceof PartitionedBlockHash partitioned) {
            return partitioned.estimatedBytesForPartitioning() + estimatedAggregatorStateBytesForPartitioning();
        } else {
            assert false : "expected a partitioned block hash; got " + blockHash;
            return -1;
        }
    }

    /**
     * The shape the parallel operator starts with and what this operator has seen of its input, which sizes the shape a
     * registry is armed with: the rows a page has carried, zero before the first, and the bytes a group takes so far,
     * zero with no group. Read from counters the operator keeps anyway.
     */
    PartitionedHashAggregations.Configured configured(ParallelConfig config, int workers, int pagesPerWorker) {
        int keys = blockHash.numKeys();
        return new PartitionedHashAggregations.Configured(
            workers,
            pagesPerWorker,
            config.partitioningMemoryThreshold(),
            config.partitionKeysThreshold(),
            maxPageSize,
            pagesProcessed == 0 ? 0 : rowsReceived / pagesProcessed,
            keys == 0 ? 0 : Math.max(1, estimatedBytesForPartitioning() / keys)
        );
    }

    long estimatedAggregatorStateBytesForPartitioning() {
        long bytes = 0;
        for (GroupingAggregator aggregator : aggregators) {
            bytes += aggregator.aggregatorFunction().estimatedStateBytesForPartitioning();
        }
        return bytes;
    }

    @Override
    public boolean isFinished() {
        if (finished == false || output != null || pendingInputPage != null) {
            return false;
        }
        return spill == null || spill.frozen() == false || (held == null && spill.replayDone());
    }

    @Override
    public boolean canProduceMoreDataWithoutExtraInput() {
        return output != null || pendingInputPage != null || held != null || (spill != null && spill.frozen() && finished);
    }

    @Override
    public IsBlockedResult isBlocked() {
        if (spill == null || output != null) {
            return NOT_BLOCKED;
        }
        return spill.blocked(held != null);
    }

    @Override
    public void close() {
        Releasable heldRelease = held == null ? () -> {} : held::releaseBlocks;
        Releasables.close(
            this::releaseReserve,
            blockHash,
            () -> Releasables.close(aggregators),
            output,
            pendingInputPage,
            heldRelease,
            this::releaseRouted,
            spill,
            frozenGroups,
            keyEncoder,
            Releasables.wrap(partitionedAggregationBlocks)
        );
    }

    @Override
    public Operator.Status status() {
        List<Status.ExtraStatus> extra = spill != null && spill.frozen()
            ? List.of(new FreezeStatus(groupsFrozen, spill.rowsSpilled(), spill.partitionsReplayed(), spill.spillStatus()))
            : List.of();
        return new Status(hashNanos, aggregationNanos, pagesProcessed, rowsReceived, rowsEmitted, emitNanos, emitCount, extra);
    }

    // ---- the freeze route

    /**
     * Whether this operator may freeze its groups: it consumes intermediate pages, whose keys are scalar, its hash
     * looks keys up without inserting them and every function keeps a bounded state per group. An operator that
     * partitions, every function with a splitter under a parallel configuration, leaves spilling to the parallel
     * operator's slice route: a promotion could not take over rows on disk, and the partitioned blocks its input may
     * carry hold no row to route.
     * <p>
     * A top-N pushed into the aggregation does not stand in the way. Frozen, the operator selects among the groups it
     * holds and each replay among those of its partition, as the workers of the parallel operator select each among
     * their own. A group is in one of these sets alone, with all of its rows, so a group of the query's top is in the
     * top of its set, with every group it ties with where the sort has more keys; the Top-N operator that follows the
     * aggregation takes the query's top from what the sets send. Without this an aggregation followed by a sort and
     * a limit would be the one shape that cannot spill.
     * </p>
     */
    boolean freezeEligible() {
        return aggregatorMode.isInputPartial()
            && supportPartitioning == false
            && blockHash.supportsLookup()
            && aggregators.stream().allMatch(a -> a.aggregatorFunction().freezeEligible());
    }

    /**
     * The input path under a scope that spills: resident until the operator, armed, finds at the safe point before a
     * page that the query would cross its budget or that the breaker refuses what the page may add, then frozen. After
     * the freeze a row of a group the hash holds merges into it, a row of any other group goes to a partition's run.
     * A page a periodic emit deferred comes through a second time when its turn has come, for a safe point of its own:
     * the emit may have taken what was reserved for it, and the query may have grown while the batch went out.
     */
    private void addInputSpilling(Page page, boolean deferred) {
        // the page is the operator's from here on: a throw before it was admitted, routed or held releases it
        boolean handedOver = false;
        try {
            if (spill.frozen()) {
                // only a frozen operator appends, so only one has a failed append to learn of
                spill.checkSpillFailure();
            } else if (freezeBeforePage(page) == false) {
                handedOver = true;
                if (deferred) {
                    processInputPage(page);
                } else {
                    addInputResident(page);
                }
                return;
            }
            handedOver = true;
            routeOrHold(page);
        } catch (RuntimeException e) {
            if (handedOver == false) {
                page.releaseBlocks();
            }
            throw e;
        }
    }

    /**
     * The safe point before a page while the groups are resident; true when the operator froze at it. Until the
     * operator is armed, see {@link QueryScope#mayArm}, it asks that one question and the page goes in as it does
     * without a scope: no estimate, no reservation, and a trip fails the query as it does today. Once armed it keeps
     * what a page may add reserved on the driver's credit, across pages: a page that grows nothing leaves the
     * reservation whole, which the next page learns from one read, and only what the state grew by is charged again.
     * So an armed driver holds at most that estimate beyond what it uses. The query crossing its budget with the
     * charge, or the breaker refusing it, is the freeze: here, with the hash and the states untouched, rather than a
     * failure in the middle of the page.
     */
    private boolean freezeBeforePage(Page page) {
        spill.maybeAcquireHeadroom();
        spill.resolveHeadroom();
        if (spill.mayFreeze() == false) {
            return false;
        }
        // what a page may add: its keys and their states, about the page itself again
        long estimate = 0;
        for (int b = 0; b < page.getBlockCount(); b++) {
            estimate += 2 * page.getBlock(b).ramBytesUsed();
        }
        // the reservation is part of what the query holds, so only what it lacks is new to the budget and the breaker
        long missing = credit == null ? estimate : estimate - credit.credit();
        if (missing <= 0) {
            return false;
        }
        if (spill.shouldFreeze(missing)) {
            freeze("the query would cross its budget");
            return true;
        }
        if (credit != null) {
            try {
                credit.reserve(missing, "hash aggregation page");
                reserved = true;
            } catch (CircuitBreakingException e) {
                freeze("the reservation before the page failed");
                return true;
            }
        }
        return false;
    }

    /**
     * Gives back what this operator reserved and no page consumed: at the freeze, after which no page grows the groups,
     * when the input ends and at the close.
     */
    private void releaseReserve() {
        if (reserved) {
            reserved = false;
            credit.releaseReserve();
        }
    }

    private void freeze(String reason) {
        // a batch already emitted is not this operator's to keep: frozen, its groups would go out a second time
        maybeReinitializeAfterPeriodicallyEmitted();
        frozenGroups = blockHash.seenGroupIds(driverContext.bigArrays());
        groupsFrozen = blockHash.numKeys();
        routedCapBytes = Math.min(ROUTED_CAP_BYTES, scope.budgetBytes() / 16);
        int[] channels = new int[groups.size()];
        int widest = 0;
        for (int i = 0; i < channels.length; i++) {
            channels[i] = groups.get(i).channel();
            widest = Math.max(widest, channels[i]);
        }
        List<ElementType> types = new ArrayList<>(Collections.nCopies(widest + 1, (ElementType) null));
        for (BlockHash.GroupSpec group : groups) {
            types.set(group.channel(), group.elementType());
        }
        BlockFactory blockFactory = driverContext.blockFactory();
        PagedBytesBuilder row = new PagedBytesBuilder(blockFactory.bigArrays().recycler(), blockFactory.breaker(), "group-key-encoder", 64);
        keyEncoder = new GroupKeyEncoder(channels, types, row);
        spill.freeze(reason, groupsFrozen);
        // after the frozen set and the encoder, which a reservation the breaker would not extend still paid for
        releaseReserve();
    }

    private void routeOrHold(Page page) {
        boolean ready;
        try {
            ready = spill.writerReady();
        } catch (RuntimeException e) {
            page.releaseBlocks();
            throw e;
        }
        if (ready) {
            route(page);
        } else {
            held = page;
        }
    }

    /**
     * The frozen loop: a row of a group the hash holds merges into it through the aggregators' intermediate input, a
     * row of any other group goes to its partition's run, with the next flush. Membership is the frozen set's, not the
     * lookup's: a hash that reserves an id for null answers it for a null key it has never seen.
     */
    private void route(Page page) {
        long start = System.nanoTime();
        boolean kept = false;
        try {
            int positionCount = page.getPositionCount();
            int[] present = new int[positionCount];
            int[] presentIds = new int[positionCount];
            int presentCount = 0;
            // of each row its partition, or NO_PARTITION for a row of a group the hash holds
            byte[] partitions = new byte[positionCount];
            // how many rows each partition has, one slot up, for the starts below
            int[] starts = new int[SpillReplay.PARTITIONS + 1];
            int positionOffset = 0;
            try (ReleasableIterator<IntBlock> lookups = blockHash.lookup(page, LOOKUP_TARGET_BYTES)) {
                while (lookups.hasNext()) {
                    try (IntBlock ids = lookups.next()) {
                        for (int p = 0; p < ids.getPositionCount(); p++) {
                            int pos = positionOffset + p;
                            if (ids.isNull(p) == false) {
                                if (ids.getValueCount(p) != 1) {
                                    throw new IllegalStateException("a key with several values in an intermediate page");
                                }
                                int id = ids.getInt(ids.getFirstValueIndex(p));
                                if (frozenGroups.get(id)) {
                                    present[presentCount] = pos;
                                    presentIds[presentCount++] = id;
                                    partitions[pos] = NO_PARTITION;
                                    continue;
                                }
                            }
                            PagedBytesCursor key = keyEncoder.encode(page, pos);
                            int partition = spill.partitionOf(key);
                            partitions[pos] = (byte) partition;
                            starts[partition + 1]++;
                        }
                        positionOffset += ids.getPositionCount();
                    }
                }
            }
            hashNanos += System.nanoTime() - start;
            if (presentCount > 0) {
                long aggStart = System.nanoTime();
                Page presentPage = presentCount == positionCount ? page.shallowCopy() : page.filter(false, present, 0, presentCount);
                try (
                    IntVector ids = driverContext.blockFactory().newIntArrayVector(Arrays.copyOf(presentIds, presentCount), presentCount)
                ) {
                    for (GroupingAggregator aggregator : aggregators) {
                        try (GroupingAggregatorFunction.AddInput add = aggregator.prepareProcessPage(blockHash, presentPage)) {
                            if (add != null) {
                                add.add(0, ids);
                            }
                        }
                    }
                } finally {
                    presentPage.releaseBlocks();
                }
                rowsAddedInCurrentBatch += presentCount;
                aggregationNanos += System.nanoTime() - aggStart;
            }
            if (presentCount < positionCount) {
                // the rows for the run, by partition and in their order within one: a page of a few rows keeps a few bytes
                for (int partition = 0; partition < SpillReplay.PARTITIONS; partition++) {
                    starts[partition + 1] += starts[partition];
                }
                int[] positions = new int[positionCount - presentCount];
                for (int pos = 0; pos < positionCount; pos++) {
                    if (partitions[pos] != NO_PARTITION) {
                        positions[starts[partitions[pos]]++] = pos;
                    }
                }
                if (routed == null) {
                    routed = new ArrayList<>();
                }
                routed.add(new RoutedPage(page, partitions, positions));
                kept = true;
                routedBytes += SpillReplay.blockBytes(page) + RamUsageEstimator.sizeOf(partitions) + RamUsageEstimator.sizeOf(positions);
            }
        } finally {
            pagesProcessed++;
            rowsReceived += page.getPositionCount();
            if (kept == false) {
                page.releaseBlocks();
            }
        }
        if (routedBytes >= routedCapBytes) {
            flushRouted();
        }
    }

    /** What {@link RoutedPage#partitions} says of a row that merged into a group the hash holds. */
    private static final byte NO_PARTITION = -1;

    /**
     * A routed page that has rows for the run.
     *
     * @param partitions of each row its partition, or {@link #NO_PARTITION}
     * @param positions the rows for the run, by partition and in their order within one
     */
    private record RoutedPage(Page page, byte[] partitions, int[] positions) {
        /** Where in {@link #positions} the rows of {@code partition} start, or those of the next that has any. */
        int start(int partition) {
            int low = 0;
            int high = positions.length;
            while (low < high) {
                int mid = (low + high) >>> 1;
                if (partitions[positions[mid]] < partition) {
                    low = mid + 1;
                } else {
                    high = mid;
                }
            }
            return low;
        }
    }

    /**
     * Sends the rows the pending pages hold for the run to it: for each partition one page gathered from all of them,
     * which is one record. Called when the pending pages reach the cap, the lesser of a megabyte and a sixteenth of
     * the query's budget, and when the input ends; a page larger than the cap goes out by itself.
     * <p>
     * So a flush writes at most {@link SpillReplay#PARTITIONS} records whatever the size of the pages, where a part
     * for every page and partition made a run of small pages mostly index: a record takes 16 to 32 bytes of the
     * writer's index while the run is open and 16 more at its seal, counted without a check up to the writer's
     * allowance, {@link FramedRunWriter.Options#UNCHECKED_INDEX_ENTRIES}. A page larger than the cap is 3 kb of
     * index by itself, as every page was.
     * <p>
     * The index is not bounded by this: it grows with what is routed, 3 kb at most for every flush, and is what ends
     * the route under a small budget. A flush is at least a cap of pages, so under a budget of 16 MB or more the
     * index is at most a three-hundredth of the bytes the routed pages take. Under a smaller budget a cap is a
     * sixteenth of it: sixteen flushes, 48 kb at most, for every budget of pages routed, which is a budget of index
     * after twenty budgets of pages at the earliest under 1 MB and after eighty under 4 MB. The cap counts what the
     * blocks take, and pages that are mostly air reach it with a row or two for each partition: the index is then
     * that much of the rows themselves. Four 120-byte keys in pages of sixteen rows take 66 kb for 8 kb of keys; a
     * stage of them completes twelve budgets of groups under 1 MB and fails at twenty-four, is at the breaker's
     * limit at twelve under 4 MB when its writes are on other threads, and from 16 MB up holds a budget of index
     * after about a hundred budgets of groups. Past that point the breaker refuses the index or what is next to it,
     * and the query fails as it does without spilling. Letting pages of few rows wait for more was tried and left
     * out: under a small budget the pages that wait take the room the index saves, and a stage that is within its
     * bound without them is not with them.
     * <p>
     * What it holds: the pending pages, whole, the rows merged into the frozen groups included, and five bytes a row
     * to tell their rows for the run apart, up to the cap and the page that reached it; and, while it gathers, the parts it has
     * handed to the writer and the writer has not yet serialized, which together are the rows the pending pages hold
     * for the run, copied once, as the filter copied them when each page was sent by itself. That is the cap twice, an
     * eighth of the budget at most, on top of the four chunks the route takes whatever the input, see
     * {@link SpillReplay#CHUNK_BYTES}. So the route stays within twice the budget from four chunks and an eighth of
     * the budget up, for as long as the index above fits beside them: that is a bound for the input sizes named
     * there, not one in the pages routed. None of it exists before the freeze.
     */
    private void flushRouted() {
        if (routed == null || routed.isEmpty()) {
            return;
        }
        ElementType[] types = gatheredTypes();
        if (types == null) {
            // a block no builder gathers: each page's rows go out by themselves, a record for every page and partition
            for (RoutedPage pending : routed) {
                int from = 0;
                for (int partition = 0; partition < SpillReplay.PARTITIONS && from < pending.positions.length; partition++) {
                    int to = pending.start(partition + 1);
                    if (to > from) {
                        append(partition, pending.page.filter(false, pending.positions, from, to - from));
                    }
                    from = to;
                }
            }
        } else {
            int[] rows = new int[SpillReplay.PARTITIONS];
            for (RoutedPage pending : routed) {
                for (int position : pending.positions) {
                    rows[pending.partitions[position]]++;
                }
            }
            for (int partition = 0; partition < SpillReplay.PARTITIONS; partition++) {
                if (rows[partition] > 0) {
                    append(partition, gather(partition, rows[partition], types));
                }
            }
        }
        releaseRouted();
    }

    private void append(int partition, Page part) {
        try {
            spill.append(partition, part);
        } finally {
            part.releaseBlocks();
        }
    }

    /**
     * The element type of each channel of the pending pages, or null when a builder cannot gather one of them. A
     * channel whose blocks are all nulls in one page and of a type in another is of that type.
     */
    @Nullable
    private ElementType[] gatheredTypes() {
        int channels = routed.get(0).page.getBlockCount();
        ElementType[] types = new ElementType[channels];
        for (RoutedPage pending : routed) {
            if (pending.page.getBlockCount() != channels) {
                return null;
            }
            for (int channel = 0; channel < channels; channel++) {
                ElementType type = pending.page.getBlock(channel).elementType();
                if (gathers(type) == false) {
                    return null;
                }
                if (types[channel] == null || types[channel] == ElementType.NULL) {
                    types[channel] = type;
                } else if (type != ElementType.NULL && type != types[channel]) {
                    return null;
                }
            }
        }
        return types;
    }

    /**
     * Whether a builder of the type copies rows from blocks of it and of nulls: the types the keys and the states of a
     * function that may freeze are made of. Exhaustive, so that a new element type does not compile until it is
     * decided here; one that is not gathered is still routed, a page at a time.
     */
    private static boolean gathers(ElementType type) {
        return switch (type) {
            case BOOLEAN, INT, LONG, FLOAT, DOUBLE, BYTES_REF, NULL -> true;
            case DOC, COMPOSITE, UNKNOWN, AGGREGATE_METRIC_DOUBLE, EXPONENTIAL_HISTOGRAM, TDIGEST, LONG_RANGE, DOUBLE_RANGE -> false;
        };
    }

    /**
     * One page of the rows the pending pages hold for a partition, in the order they came.
     */
    private Page gather(int partition, int rows, ElementType[] types) {
        Block[] blocks = new Block[types.length];
        boolean success = false;
        try {
            for (int channel = 0; channel < types.length; channel++) {
                try (Block.Builder builder = types[channel].newBlockBuilder(rows, driverContext.blockFactory())) {
                    for (RoutedPage pending : routed) {
                        int[] positions = pending.positions;
                        Block block = pending.page.getBlock(channel);
                        int from = pending.start(partition);
                        int end = pending.start(partition + 1);
                        // the positions of a partition ascend: neighbours are copied as one range
                        while (from < end) {
                            int to = from + 1;
                            while (to < end && positions[to] == positions[to - 1] + 1) {
                                to++;
                            }
                            builder.copyFrom(block, positions[from], positions[to - 1] + 1);
                            from = to;
                        }
                    }
                    blocks[channel] = builder.build();
                }
            }
            Page page = new Page(blocks);
            success = true;
            return page;
        } finally {
            if (success == false) {
                Releasables.close(blocks);
            }
        }
    }

    /** Releases the pending pages: flushed, or left behind by an operator that is closed before its input ended. */
    private void releaseRouted() {
        if (routed == null) {
            return;
        }
        try {
            Releasables.close(Releasables.wrap(() -> Iterators.map(routed.iterator(), pending -> pending.page::releaseBlocks)));
        } finally {
            routed.clear();
            routedBytes = 0;
        }
    }

    /**
     * The output after the frozen state's own: a held page routed once the writer exists, then the replay's pages.
     */
    @Nullable
    private Page outputSpilling() {
        if (spill.frozen() == false) {
            // nothing was appended, is held or is left to replay
            return null;
        }
        spill.checkSpillFailure();
        if (held != null) {
            if (spill.writerReady() == false) {
                return null;
            }
            Page page = held;
            held = null;
            route(page);
            if (finished) {
                flushRouted();
            }
            spill.maybeStartFinishing(finished, false);
            if (finished) {
                // the frozen groups, with the held page's rows of them merged, go out before the replay
                emit();
                return nextOutputPage();
            }
        }
        if (finished == false || output != null) {
            return null;
        }
        // a page a periodic emit deferred is routed after the input ended: its rows go to the run before it is finished
        flushRouted();
        Page out = spill.advanceReplay();
        if (out != null) {
            rowsEmitted += out.getPositionCount();
        }
        return out;
    }

    private void releaseFrozenState() {
        Releasables.close(blockHash, () -> Releasables.close(aggregators), frozenGroups, keyEncoder);
        blockHash = null;
        aggregators.clear();
        frozenGroups = null;
        keyEncoder = null;
    }

    SpillStatus spillStatus() {
        return spill == null ? SpillStatus.NONE : spill.spillStatus();
    }

    /**
     * What the replay needs of this operator: its size, a child for a partition, the frozen state's release and a
     * child's counters. The size is an estimate: the keys as the partitioned hash measures them, or a few dozen bytes
     * per group, and a few words of state per group and aggregator.
     */
    private final class ReplayHost implements SpillReplay.Host {
        @Override
        public long ownBytes() {
            if (rowsAddedInCurrentBatch == 0) {
                // no group of its own to keep: none yet, or a batch already emitted, which the next page clears
                return 0;
            }
            long keys = blockHash instanceof PartitionedBlockHash partitioned
                ? partitioned.estimatedBytesForPartitioning()
                : blockHash.numKeys() * 32L;
            return keys + blockHash.numKeys() * 16L * aggregators.size();
        }

        @Override
        public Operator newReplay(int depth, int seed) {
            return new HashAggregationOperator(
                aggregatorMode,
                aggregatorFactories,
                blockHashSupplier,
                partialEmitKeysThreshold,
                partialEmitUniquenessThreshold,
                maxPageSize,
                topAggregation,
                driverContext,
                null,
                false,
                groups,
                depth,
                seed
            );
        }

        @Override
        public void releaseFrozenState() {
            HashAggregationOperator.this.releaseFrozenState();
        }

        @Override
        public SpillStatus spillStatusOf(Operator replay) {
            return ((HashAggregationOperator) replay).spillStatus();
        }
    }

    protected static void checkState(boolean condition, String msg) {
        if (condition == false) {
            throw new IllegalArgumentException(msg);
        }
    }

    @Override
    public String toString() {
        StringBuilder sb = new StringBuilder();
        sb.append(this.getClass().getSimpleName()).append("[");
        sb.append("blockHash=").append(blockHash).append(", ");
        sb.append("aggregators=").append(aggregators);
        sb.append("]");
        return sb.toString();
    }

    public static class Status implements Operator.Status {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Operator.Status.class,
            "hashagg",
            Status::new
        );
        public static final ProfileSchema<Status> PROFILE_SCHEMA = ProfileSchema.of(
            Status.class,
            (builder, status, params) -> status.writeProfile(builder, params)
        )
            .required("hash_nanos", ProfileSchema.integer())
            .optional("hash_time", ProfileSchema.string())
            .required("aggregation_nanos", ProfileSchema.integer())
            .optional("aggregation_time", ProfileSchema.string())
            .required("pages_processed", ProfileSchema.integer())
            .required("rows_received", ProfileSchema.integer())
            .required("rows_emitted", ProfileSchema.integer())
            .optional("emit_count", ProfileSchema.integer())
            .required("emit_nanos", ProfileSchema.integer())
            .optional("emit_time", ProfileSchema.string())
            .optional("partitioning", ParallelHashAggregationOperator.PartitioningStatus.partitioningSchema())
            .optional("freeze", FreezeStatus.freezeSchema())
            .build();

        private static final TransportVersion ESQL_HASH_OPERATOR_STATUS_OUTPUT_TIME = TransportVersion.fromName(
            "esql_hash_operator_status_output_time"
        );

        private static final TransportVersion ESQL_HASH_OPERATOR_STATUS_EMIT_COUNT = TransportVersion.fromName(
            "esql_hash_operator_status_emit_count"
        );

        private static final TransportVersion ESQL_HASH_OPERATOR_STATUS_EXTRA_FIELDS = TransportVersion.fromName(
            "esql_hash_operator_status_extra_fields"
        );

        /**
         * Nanoseconds this operator has spent hashing grouping keys.
         */
        private final long hashNanos;
        /**
         * Nanoseconds this operator has spent running the aggregations.
         */
        private final long aggregationNanos;
        /**
         * Count of pages this operator has processed.
         */
        private final int pagesProcessed;
        /**
         * Count of rows this operator has received.
         */
        private final long rowsReceived;
        /**
         * Count of rows this operator has emitted.
         */
        private final long rowsEmitted;

        private final long emitNanos;

        protected final long emitCount;

        protected final List<ExtraStatus> extraFields;

        /**
         * Build.
         *
         * @param hashNanos        Nanoseconds this operator has spent hashing grouping keys.
         * @param aggregationNanos Nanoseconds this operator has spent running the aggregations.
         * @param pagesProcessed   Count of pages this operator has processed.
         * @param rowsReceived     Count of rows this operator has received.
         * @param rowsEmitted      Count of rows this operator has emitted.
         * @param emitNanos        Nanoseconds this operator has spent emitting the output.
         * @param emitCount        Count of times this operator has emitted output.
         * @param extraFields      the extra status such as time-series or partitioning can be attached
         */
        public Status(
            long hashNanos,
            long aggregationNanos,
            int pagesProcessed,
            long rowsReceived,
            long rowsEmitted,
            long emitNanos,
            long emitCount,
            List<ExtraStatus> extraFields
        ) {
            this.hashNanos = hashNanos;
            this.aggregationNanos = aggregationNanos;
            this.pagesProcessed = pagesProcessed;
            this.rowsReceived = rowsReceived;
            this.rowsEmitted = rowsEmitted;
            this.emitNanos = emitNanos;
            this.emitCount = emitCount;
            this.extraFields = extraFields;
        }

        protected Status(StreamInput in) throws IOException {
            hashNanos = in.readVLong();
            aggregationNanos = in.readVLong();
            pagesProcessed = in.readVInt();
            rowsReceived = in.readVLong();
            rowsEmitted = in.readVLong();
            if (in.getTransportVersion().supports(ESQL_HASH_OPERATOR_STATUS_OUTPUT_TIME)) {
                emitNanos = in.readVLong();
            } else {
                emitNanos = 0;
            }
            if (in.getTransportVersion().supports(ESQL_HASH_OPERATOR_STATUS_EMIT_COUNT)) {
                emitCount = in.readVLong();
            } else {
                emitCount = 0;
            }
            if (in.getTransportVersion().supports(ESQL_HASH_OPERATOR_STATUS_EXTRA_FIELDS)) {
                extraFields = in.readNamedWriteableCollectionAsList(Status.ExtraStatus.class);
            } else {
                extraFields = List.of();
            }
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(hashNanos);
            out.writeVLong(aggregationNanos);
            out.writeVInt(pagesProcessed);
            out.writeVLong(rowsReceived);
            out.writeVLong(rowsEmitted);
            if (out.getTransportVersion().supports(ESQL_HASH_OPERATOR_STATUS_OUTPUT_TIME)) {
                out.writeVLong(emitNanos);
            }
            if (out.getTransportVersion().supports(ESQL_HASH_OPERATOR_STATUS_EMIT_COUNT)) {
                out.writeVLong(emitCount);
            }
            if (out.getTransportVersion().supports(ESQL_HASH_OPERATOR_STATUS_EXTRA_FIELDS)) {
                out.writeNamedWriteableCollection(extraFields);
            }
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        /**
         * Nanoseconds this operator has spent hashing grouping keys.
         */
        public long hashNanos() {
            return hashNanos;
        }

        /**
         * Nanoseconds this operator has spent running the aggregations.
         */
        public long aggregationNanos() {
            return aggregationNanos;
        }

        /**
         * Count of pages this operator has processed.
         */
        public int pagesProcessed() {
            return pagesProcessed;
        }

        /**
         * Count of rows this operator has received.
         */
        public long rowsReceived() {
            return rowsReceived;
        }

        /**
         * Count of rows this operator has emitted.
         */
        public long rowsEmitted() {
            return rowsEmitted;
        }

        /**
         * Nanoseconds this operator has spent emitting the output.
         */
        public long emitNanos() {
            return emitNanos;
        }

        /**
         * Count of times this operator has emitted output.
         */
        public long emitCount() {
            return emitCount;
        }

        public List<ExtraStatus> extraFields() {
            return extraFields;
        }

        private XContentBuilder writeProfile(XContentBuilder builder, Params params) throws IOException {
            builder.startObject();
            builder.field("hash_nanos", hashNanos);
            if (builder.humanReadable()) {
                builder.field("hash_time", TimeValue.timeValueNanos(hashNanos));
            }
            builder.field("aggregation_nanos", aggregationNanos);
            if (builder.humanReadable()) {
                builder.field("aggregation_time", TimeValue.timeValueNanos(aggregationNanos));
            }
            builder.field("pages_processed", pagesProcessed);
            builder.field("rows_received", rowsReceived);
            builder.field("rows_emitted", rowsEmitted);
            if (emitCount > 0) {
                builder.field("emit_count", emitCount);
            }
            builder.field("emit_nanos", emitNanos);
            if (builder.humanReadable()) {
                builder.field("emit_time", TimeValue.timeValueNanos(emitNanos));
            }
            for (ExtraStatus ef : extraFields) {
                ef.toXContent(builder, params);
            }
            return builder.endObject();
        }

        @Override
        public XContentBuilder toXContent(XContentBuilder builder, Params params) throws IOException {
            return PROFILE_SCHEMA.write(builder, this, params);
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (o == null || getClass() != o.getClass()) return false;
            Status status = (Status) o;
            return hashNanos == status.hashNanos
                && aggregationNanos == status.aggregationNanos
                && pagesProcessed == status.pagesProcessed
                && rowsReceived == status.rowsReceived
                && rowsEmitted == status.rowsEmitted
                && emitNanos == status.emitNanos
                && emitCount == status.emitCount
                && Objects.equals(extraFields, status.extraFields);
        }

        @Override
        public int hashCode() {
            return Objects.hash(hashNanos, aggregationNanos, pagesProcessed, rowsReceived, rowsEmitted, emitNanos, emitCount, extraFields);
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

    /**
     * Returns many pages of results from aggregations. Works by breaking chunks off
     * of the {@code selected} and {@code keys}.
     * <p>
     *     This is a step towards a system that breaks rows off of the {@link BlockHash}
     *     itself. Right now, the {@link BlockHash} implementations returns all results
     *     at once so the best we can do is break pieces off. But soon! Soon we can make
     *     them smarter.
     * </p>
     */
    class MultiPageResult implements ReleasableIterator<Page> {
        private final PreparedForEvaluation prepared;
        private final int[] aggBlockCounts;

        private int rowOffset = 0;

        MultiPageResult(PreparedForEvaluation prepared, int[] aggBlockCounts) {
            this.prepared = prepared;
            this.aggBlockCounts = aggBlockCounts;
        }

        @Override
        public boolean hasNext() {
            return rowOffset < prepared.selected.keys.getPositionCount();
        }

        @Override
        public Page next() {
            long startInNanos = System.nanoTime();
            int endOffset = Math.min(maxPageSize + rowOffset, prepared.selected.keys.getPositionCount());
            try (Selected selectedInThisPage = prepared.selected.slice(rowOffset, endOffset)) {
                Page output = prepared.buildPage(selectedInThisPage, aggBlockCounts);
                rowOffset = endOffset;
                return output;
            } finally {
                emitNanos += System.nanoTime() - startInNanos;
            }
        }

        @Override
        public void close() {
            prepared.close();
        }
    }

    private class PreparedForEvaluation implements Releasable {
        private final GroupingAggregatorEvaluationContext ctx;
        private final Selected selected;
        private final List<GroupingAggregatorFunction.PreparedForEvaluation> preparedAggregators;

        private PreparedForEvaluation() {
            int count = aggregators.size();
            GroupingAggregatorEvaluationContext ctx = evaluationContext(blockHash);
            Selected selected = null;
            List<GroupingAggregatorFunction.PreparedForEvaluation> preparedAggregators = new ArrayList<>(count);
            boolean success = false;
            try {
                final IntVector keys;
                if (aggregatorMode.isOutputPartial() == false && topAggregation != null) {
                    // push down TopN by selecting a subset of keys
                    try (var allKeys = blockHash.nonEmpty()) {
                        keys = aggregators.get(topAggregation.aggregatorIndex())
                            .aggregatorFunction()
                            .selectTopN(allKeys, topAggregation.limit(), topAggregation.asc(), topAggregation.hasTieBreaker());
                    }
                } else {
                    try (var allKeys = blockHash.nonEmpty()) {
                        keys = selectedKeysForEmit(ctx, allKeys);
                    }
                }
                selected = new Selected(keys, new IntVector[count]);
                for (int a = 0; a < count; a++) {
                    selected.aggs[a] = customizeSelected(aggregators.get(a), selected.keys);
                    preparedAggregators.add(aggregators.get(a).prepareForEvaluate(selected.aggs[a], ctx));
                }
                success = true;
            } finally {
                if (success == false) {
                    Releasables.close(ctx, selected, Releasables.wrap(preparedAggregators));
                }
            }
            this.ctx = ctx;
            this.selected = selected;
            this.preparedAggregators = preparedAggregators;
        }

        /**
         * Build a page or results.
         * @param selectedInPage The subset of {@link #selected} for this page. If we're
         *                       emitting a single page then this is {@code ==} to {@link #selected}.
         */
        Page buildPage(Selected selectedInPage, int[] aggBlockCounts) {
            Block[] keys = blockHash.getKeys(selectedInPage.keys);
            Block[] blocks = new Block[keys.length + Arrays.stream(aggBlockCounts).sum()];
            System.arraycopy(keys, 0, blocks, 0, keys.length);
            try {
                int blockOffset = keys.length;
                for (int i = 0; i < preparedAggregators.size(); i++) {
                    var aggregator = preparedAggregators.get(i);
                    aggregator.evaluate(blocks, blockOffset, selectedInPage.aggs[i]);
                    blockOffset += aggBlockCounts[i];
                }
                Page result = new Page(blocks);
                blocks = null;
                return result;
            } finally {
                if (blocks != null) {
                    Releasables.close(blocks);
                }
            }
        }

        @Override
        public void close() {
            Releasables.close(ctx, selected, Releasables.wrap(preparedAggregators));
        }
    }

    private record Selected(IntVector keys, IntVector[] aggs) implements Releasable {
        public Selected slice(int beginInclude, int endExclusive) {
            Selected result = new Selected(keys.slice(beginInclude, endExclusive), new IntVector[aggs.length]);
            try {
                for (int a = 0; a < aggs.length; a++) {
                    result.aggs[a] = aggs[a].slice(beginInclude, endExclusive);
                }
                Selected r = result;
                result = null;
                return r;
            } finally {
                Releasables.close(result);
            }

        }

        @Override
        public void close() {
            Releasables.close(keys, Releasables.wrap(aggs));
        }
    }

    /**
     * What a frozen operator reports: the groups it froze, the rows that went to disk, the partitions replayed and the
     * shared spill counters. Present in the status only once the operator froze, which a scope that spills makes
     * possible, so a node without the record never reads it.
     */
    public static class FreezeStatus extends Status.ExtraStatus {
        public static final NamedWriteableRegistry.Entry ENTRY = new NamedWriteableRegistry.Entry(
            Status.ExtraStatus.class,
            "hashagg_freeze",
            FreezeStatus::new
        );
        private static final ProfileSchema<FreezeStatus> FREEZE_SCHEMA = SpillStatus.addTo(
            ProfileSchema.of(FreezeStatus.class, (builder, status, params) -> builder)
        )
            .required("groups_frozen", ProfileSchema.integer())
            .required("rows_spilled", ProfileSchema.integer())
            .required("partitions_replayed", ProfileSchema.integer())
            .build();
        public static final ProfileSchema<FreezeStatus> PROFILE_SCHEMA = ProfileSchema.fragment(
            FreezeStatus.class,
            (builder, status, params) -> {
                status.writeProfile(builder);
                return builder;
            }
        ).required("freeze", FREEZE_SCHEMA.schema()).build();

        static Map<String, Object> freezeSchema() {
            return FREEZE_SCHEMA.schema();
        }

        private final long groupsFrozen;
        private final long rowsSpilled;
        private final int partitionsReplayed;
        private final SpillStatus spill;

        public FreezeStatus(long groupsFrozen, long rowsSpilled, int partitionsReplayed, SpillStatus spill) {
            this.groupsFrozen = groupsFrozen;
            this.rowsSpilled = rowsSpilled;
            this.partitionsReplayed = partitionsReplayed;
            this.spill = spill;
        }

        FreezeStatus(StreamInput in) throws IOException {
            this(in.readVLong(), in.readVLong(), in.readVInt(), SpillStatus.readFrom(in));
        }

        @Override
        public void writeTo(StreamOutput out) throws IOException {
            out.writeVLong(groupsFrozen);
            out.writeVLong(rowsSpilled);
            out.writeVInt(partitionsReplayed);
            spill.writeTo(out);
        }

        public long groupsFrozen() {
            return groupsFrozen;
        }

        public long rowsSpilled() {
            return rowsSpilled;
        }

        public int partitionsReplayed() {
            return partitionsReplayed;
        }

        public SpillStatus spill() {
            return spill;
        }

        @Override
        public String getWriteableName() {
            return ENTRY.name;
        }

        @Override
        protected void toXContent(XContentBuilder builder, ToXContent.Params params) throws IOException {
            PROFILE_SCHEMA.write(builder, this, params);
        }

        private void writeProfile(XContentBuilder builder) throws IOException {
            builder.startObject("freeze");
            builder.field("groups_frozen", groupsFrozen);
            builder.field("rows_spilled", rowsSpilled);
            builder.field("partitions_replayed", partitionsReplayed);
            spill.toXContent(builder, ToXContent.EMPTY_PARAMS);
            builder.endObject();
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            FreezeStatus other = (FreezeStatus) o;
            return groupsFrozen == other.groupsFrozen
                && rowsSpilled == other.rowsSpilled
                && partitionsReplayed == other.partitionsReplayed
                && spill.equals(other.spill);
        }

        @Override
        public int hashCode() {
            return Objects.hash(groupsFrozen, rowsSpilled, partitionsReplayed, spill);
        }
    }
}
