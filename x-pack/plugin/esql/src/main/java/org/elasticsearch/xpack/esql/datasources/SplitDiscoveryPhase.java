/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.glob.PlanningMemory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalFailures;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalPlanningIo;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSourceFactory;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PartitionSortKey;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryContext;
import org.elasticsearch.xpack.esql.datasources.spi.SplitDiscoveryResult;
import org.elasticsearch.xpack.esql.datasources.spi.SplitProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.plan.logical.Drop;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.OrderBy;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Rename;
import org.elasticsearch.xpack.esql.plan.logical.Streaming;
import org.elasticsearch.xpack.esql.plan.logical.Subquery;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.UnaryExec;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.Executor;
import java.util.function.BooleanSupplier;

import static org.elasticsearch.xpack.esql.expression.predicate.Predicates.splitAnd;

/**
 * Walks the physical plan tree, discovers splits for each {@link ExternalSourceExec},
 * and replaces them with split-enriched copies via {@link ExternalSourceExec#withSplits}.
 *
 * <p>Filter expressions from {@link FilterExec} ancestors are collected per-source so that
 * each {@link ExternalSourceExec} only receives filters from its own ancestor chain, not
 * from unrelated branches of the plan tree.
 *
 * <p><b>Two trees, one rule.</b> Which filters guard a given {@link ExternalSourceExec} is decided here for both shapes
 * the relation can arrive in: the physical plan (walked by {@code resolveRecursive}, collecting {@link FilterExec}) and
 * a fragment's logical plan (walked by {@link #guardedRelations}, collecting {@link Filter}). Both exist because a
 * {@code FROM <dataset>} lowers through a {@code FragmentExec} whose body is still a {@link LogicalPlan}. Keeping the two
 * walks adjacent, sharing one rule, is what stops them drifting apart: a filter recovered on one path and not the other
 * would prune inconsistently, and on the fragment path the relation arrives stripped of the {@code Filter} that stood
 * above it, so the conjuncts have to be recovered here or the matcher never sees the predicate at all.
 *
 * <p>This decides which files are <em>read</em>. It is not the only place a partition filter is consulted:
 * {@link PartitionFilterHintExtractor} runs earlier, pre-resolution, and lets {@code GlobExpander} skip <em>listing</em>
 * whole folders. Nothing here can compensate for a file that was never listed, so both layers obey the rules in
 * {@link PartitionPruningRule} — the pre-resolution layer held to a stricter one, since it has only names to go on where
 * this side binds by {@code NameId}.
 */
public final class SplitDiscoveryPhase {

    private static final Logger LOGGER = LogManager.getLogger(SplitDiscoveryPhase.class);

    private SplitDiscoveryPhase() {}

    /**
     * Leading-key sort candidate recovered from an ancestor global {@link TopN} / {@link TopNExec}.
     */
    /** Maximum contiguous partition sort keys carried for outer-level alignment across tunnelled folders. */
    private static final int MAX_PARTITION_SORT_LEVELS = 8;

    public record LeadingSortCandidate(
        Attribute attribute,
        boolean ascending,
        boolean nullsFirst,
        List<LeadingSortCandidate> secondary,
        boolean holdEligible,
        int holdLimit
    ) {
        public LeadingSortCandidate(Attribute attribute, boolean ascending, boolean nullsFirst) {
            this(attribute, ascending, nullsFirst, List.of(), false, FormatReader.NO_LIMIT);
        }

        public LeadingSortCandidate(Attribute attribute, boolean ascending, boolean nullsFirst, List<LeadingSortCandidate> secondary) {
            this(attribute, ascending, nullsFirst, secondary, false, FormatReader.NO_LIMIT);
        }

        public LeadingSortCandidate {
            secondary = secondary == null || secondary.isEmpty() ? List.of() : List.copyOf(secondary);
            if (holdEligible == false || holdLimit <= 0) {
                holdEligible = false;
                holdLimit = FormatReader.NO_LIMIT;
            }
        }

        LeadingSortCandidate withoutHold() {
            if (holdEligible == false) {
                return this;
            }
            return new LeadingSortCandidate(attribute, ascending, nullsFirst, secondary, false, FormatReader.NO_LIMIT);
        }
    }

    /**
     * An {@link ExternalRelation} found inside a fragment, paired with the conjuncts of the {@link Filter} ancestors
     * that guard it — the seed for its partition pruning. Empty {@code filters} means the relation is unfiltered and
     * every file must be read. {@code filteredLimit} is true when a {@link Limit} was dropped by a {@link Filter},
     * so remaining matching rows are unknown until read. {@code leadingSort} carries the leading key of an ancestor
     * {@link TopN} across row-preserving commands so the fragment discovery path can order Hive partition folders
     * best-first.
     */
    public record GuardedRelation(
        ExternalRelation relation,
        List<Expression> filters,
        int rowLimit,
        boolean filteredLimit,
        @Nullable LeadingSortCandidate leadingSort
    ) {
        public GuardedRelation {
            filters = List.copyOf(filters);
        }

        public GuardedRelation(ExternalRelation relation, List<Expression> filters, int rowLimit, boolean filteredLimit) {
            this(relation, filters, rowLimit, filteredLimit, null);
        }

        public GuardedRelation(ExternalRelation relation, List<Expression> filters, int rowLimit) {
            this(relation, filters, rowLimit, false, null);
        }

        /** A relation with no limit above it, or one the commands in between make no promise about. */
        public GuardedRelation(ExternalRelation relation, List<Expression> filters) {
            this(relation, filters, FormatReader.NO_LIMIT, false, null);
        }
    }

    /**
     * Pairs every {@link ExternalRelation} in a fragment's logical plan with the AND-split conjuncts of the
     * {@link Filter} ancestors above it.
     *
     * <p>Split discovery lowers each relation to a standalone {@link ExternalSourceExec} via
     * {@code ExternalRelation.toPhysicalExec()}, which drops the surrounding plan — and with it the {@code Filter} that
     * was sitting above the relation. Recovering the conjuncts here, before that lowering, is what lets partition
     * pruning see the predicate at all; without them {@code FileSplitProvider.matchesPartitionFilters} runs on an empty
     * filter set and every partition folder is read.
     *
     * <p>The conjuncts are <em>candidates</em>, not commands: {@link #resolveExternalSource} binds each one to the
     * relation's own output by {@code NameId} before it may prune, so a filter over a downstream-generated column that
     * merely shares a partition column's name cannot mis-prune.
     */
    public static List<GuardedRelation> guardedRelations(LogicalPlan fragment) {
        List<GuardedRelation> guarded = new ArrayList<>();
        collectGuardedRelations(fragment, List.of(), FormatReader.NO_LIMIT, false, null, guarded);
        return guarded;
    }

    private static void collectGuardedRelations(
        LogicalPlan plan,
        List<Expression> ancestorFilters,
        int rowLimit,
        boolean filteredLimit,
        @Nullable LeadingSortCandidate leadingSort,
        List<GuardedRelation> guarded
    ) {
        if (plan instanceof ExternalRelation external) {
            guarded.add(new GuardedRelation(external, ancestorFilters, rowLimit, filteredLimit, leadingSort));
            return;
        }

        // How many rows the relation below is asked for, carried only through commands that promise not to change
        // that count: {@link Streaming} is the marker for exactly that promise, so LIMIT X | CMD and CMD | LIMIT X
        // agree. Anything else - a filter, a sort, an aggregate, an expansion - and the count below stops being
        // knowable from the limit above, so nothing is carried.
        int limitForChildren = limitForChildren(plan, rowLimit);
        boolean filteredLimitForChildren = filteredLimitForChildren(plan, rowLimit, filteredLimit);
        List<Expression> filtersForChildren = PartitionPruningRule.rowPreserving(plan) ? ancestorFilters : List.of();
        if (plan instanceof Filter filter) {
            List<Expression> extended = new ArrayList<>(filtersForChildren);
            extended.addAll(splitAnd(filter.condition()));
            filtersForChildren = List.copyOf(extended);
        }
        LeadingSortCandidate sortForChildren = leadingSortForChildren(plan, leadingSort);

        for (LogicalPlan child : plan.children()) {
            collectGuardedRelations(child, filtersForChildren, limitForChildren, filteredLimitForChildren, sortForChildren, guarded);
        }
    }

    @Nullable
    private static LeadingSortCandidate buildLeadingSortCandidate(List<Order> orders, Expression limitExpr) {
        if (orders.isEmpty()) {
            return null;
        }
        Order first = orders.getFirst();
        Attribute firstAttr = Expressions.attribute(first.child());
        if (firstAttr == null) {
            return null;
        }
        int holdLimit = limitExpr instanceof Literal lit && lit.value() instanceof Integer n && n > 0 ? n : FormatReader.NO_LIMIT;
        boolean holdEligible = holdLimit > 0;
        int cap = Math.min(orders.size(), MAX_PARTITION_SORT_LEVELS);
        List<LeadingSortCandidate> secondary = new ArrayList<>();
        for (int i = 1; i < cap; i++) {
            Order order = orders.get(i);
            Attribute attr = Expressions.attribute(order.child());
            if (attr == null) {
                break;
            }
            secondary.add(
                new LeadingSortCandidate(
                    attr,
                    order.direction() == Order.OrderDirection.ASC,
                    order.nullsPosition() == Order.NullsPosition.FIRST
                )
            );
        }
        return new LeadingSortCandidate(
            firstAttr,
            first.direction() == Order.OrderDirection.ASC,
            first.nullsPosition() == Order.NullsPosition.FIRST,
            secondary,
            holdEligible,
            holdLimit
        );
    }

    /**
     * Strict Gate A whitelist of logical plans between {@link TopN} and the source that are
     * guaranteed not to drop rows (separate from {@link PartitionPruningRule#rowPreserving}).
     */
    private static boolean holdSafeLogical(LogicalPlan plan) {
        return plan instanceof Project
            || plan instanceof Drop
            || plan instanceof Rename
            || plan instanceof Eval
            || plan instanceof OrderBy
            || plan instanceof Subquery;
    }

    /**
     * Strict Gate A whitelist of physical execs between {@link TopNExec} and the source that are
     * guaranteed not to drop rows (separate from {@link PartitionPruningRule#rowPreserving}).
     */
    private static boolean holdSafePhysical(PhysicalPlan plan) {
        return plan instanceof ProjectExec || plan instanceof EvalExec || plan instanceof ExchangeExec;
    }

    @Nullable
    private static LeadingSortCandidate leadingSortForChildren(LogicalPlan plan, @Nullable LeadingSortCandidate current) {
        if (plan instanceof TopN topN) {
            return buildLeadingSortCandidate(topN.order(), topN.limit());
        }
        if (current != null && PartitionPruningRule.rowPreserving(plan)) {
            return holdSafeLogical(plan) ? current : current.withoutHold();
        }
        return null;
    }

    /**
     * True when a {@link Limit} was dropped specifically by a {@link Filter}, so remaining matching
     * rows are unknown until read. Sort and aggregate also drop demand, but those queries need every
     * row and must not lazy-plan. Streaming commands pass the flag through.
     */
    private static boolean filteredLimitForChildren(LogicalPlan plan, int rowLimit, boolean filteredLimit) {
        if (plan instanceof Limit) {
            return false;
        }
        if (plan instanceof Filter) {
            return filteredLimit || rowLimit != FormatReader.NO_LIMIT;
        }
        if (plan instanceof Streaming) {
            return filteredLimit;
        }
        return false;
    }

    /**
     * The row demand to carry past {@code plan}. A {@link Limit} sets it, and the smaller of two nested limits wins
     * because the outer one cannot ask for more than the inner one produced. A {@link Streaming} command passes it
     * through by contract. Everything else discards it.
     */
    private static int limitForChildren(LogicalPlan plan, int rowLimit) {
        // A parsed LIMIT is an INTEGER literal, which is a Java Integer; anything else is not a limit this can read
        // and leaves the demand unset rather than guessing at it.
        if (plan instanceof Limit limit && limit.limit() instanceof Literal literal && literal.value() instanceof Integer value) {
            return rowLimit == FormatReader.NO_LIMIT ? value : Math.min(rowLimit, value);
        }
        return plan instanceof Streaming ? rowLimit : FormatReader.NO_LIMIT;
    }

    /**
     * Scan accounting collected while resolving splits, surfaced at the root of the query profile. The
     * counts reflect what survived coordinator-side pruning and is handed to the runtime, before any later
     * split coalescing. They are planned, not opened: a {@code LIMIT} that reads one 8 KB range still reports
     * the first listing page (or the whole listing on the eager path).
     *
     * @param plan          the split-enriched physical plan
     * @param filesScanned  distinct files contributing splits; a source that falls through to a whole-list read
     *                      (empty splits, not an exhaustive prune) contributes every file in the resolved list
     * @param splitsScanned total number of discovered splits across all external sources; a source that falls
     *                      through to a whole-list read contributes one unit per file, matching how the runtime
     *                      reads it
     * @param bytesPlanned  sum of {@link ExternalSplit#estimatedSizeInBytes()} over the discovered splits, or the
     *                      listed file sizes for a whole-list fall-through; either way only positive sizes are
     *                      summed
     */
    public record Result(
        PhysicalPlan plan,
        int filesScanned,
        int splitsScanned,
        long bytesPlanned,
        long cpuNanos,
        // What discovery has to tell the query's author, gathered from every relation it resolved. The caller
        // raises these on the request's own thread context; nothing here can.
        List<String> warnings,
        int splitDiscoveryProbes,
        boolean hasExternalScan,
        boolean usedPagedListing
    ) {
        /** Backwards-compatible constructor without cpuNanos (defaults to 0). */
        public Result(PhysicalPlan plan, int filesScanned, int splitsScanned, long bytesPlanned) {
            this(plan, filesScanned, splitsScanned, bytesPlanned, 0L);
        }

        public Result(PhysicalPlan plan, int filesScanned, int splitsScanned, long bytesPlanned, long cpuNanos) {
            this(plan, filesScanned, splitsScanned, bytesPlanned, cpuNanos, List.of(), 0);
        }

        public Result(PhysicalPlan plan, int filesScanned, int splitsScanned, long bytesPlanned, long cpuNanos, List<String> warnings) {
            this(plan, filesScanned, splitsScanned, bytesPlanned, cpuNanos, warnings, 0);
        }

        public Result(
            PhysicalPlan plan,
            int filesScanned,
            int splitsScanned,
            long bytesPlanned,
            long cpuNanos,
            List<String> warnings,
            int splitDiscoveryProbes
        ) {
            this(plan, filesScanned, splitsScanned, bytesPlanned, cpuNanos, warnings, splitDiscoveryProbes, false, false);
        }
    }

    /** Mutable accumulator threaded through the recursive walk. */
    private static final class ScanStats {
        private final List<String> warnings = new ArrayList<>();
        private int filesScanned;
        private int splitsScanned;
        private long bytesPlanned;
        private long cpuNanos;
        private int splitDiscoveryProbes;
        private boolean hasExternalScan;
        private boolean usedPagedListing;
    }

    /**
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static PhysicalPlan resolveExternalSplits(PhysicalPlan plan, Map<String, ExternalSourceFactory> sourceFactories) {
        return resolveExternalSplits(
            plan,
            sourceFactories,
            org.elasticsearch.xpack.esql.datasources.spi.SegmentableFormatReader.DEFAULT_MAX_RECORD_BYTES
        );
    }

    /**
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static PhysicalPlan resolveExternalSplits(PhysicalPlan plan, Map<String, ExternalSourceFactory> sourceFactories, int maxRecordBytes) {
        return resolveExternalSplitsWithStats(plan, sourceFactories, maxRecordBytes).plan();
    }

    /**
     * Like {@link #resolveExternalSplits}, but also returns the post-prune scanned counts aggregated
     * across every {@link ExternalSourceExec} in the plan.
     * <p>
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static Result resolveExternalSplitsWithStats(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes
    ) {
        return resolveExternalSplitsWithStats(plan, sourceFactories, maxRecordBytes, () -> false);
    }

    /**
     * Like {@link #resolveExternalSplitsWithStats(PhysicalPlan, Map, int)}, but threads a cancellation
     * signal into each {@link SplitDiscoveryContext} so a long-running discovery aborts promptly on cancel.
     * <p>
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static Result resolveExternalSplitsWithStats(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled
    ) {
        return resolveExternalSplitsWithStats(plan, sourceFactories, maxRecordBytes, isCancelled, List.of());
    }

    /**
     * Like {@link #resolveExternalSplitsWithStats(PhysicalPlan, Map, int, BooleanSupplier)}, but seeds the recursive
     * walk with {@code seedFilters} — conjuncts that guard this sub-plan from <em>above</em> and so cannot be recovered
     * from the tree itself, as produced by {@link #guardedRelations}.
     *
     * <p>Needed because every {@code FROM <dataset>} is wrapped in a {@code FragmentExec}: the coordinator physical-plan
     * walk never reaches a top-level {@link ExternalSourceExec}, discovery runs on the fragment path, and the relation
     * arrives there stripped of its {@code Filter} ancestor. Without the seed, partition pruning would not fire on any
     * production query — single-node included, not only distributed ones.
     *
     * <p>The seed is not blindly trusted: {@link #resolveExternalSource} binds each conjunct to the relation's output by
     * {@link NameId} before it may prune, so a filter over a downstream-generated column that merely shares a partition
     * column's name cannot mis-prune.
     * <p>
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static Result resolveExternalSplitsWithStats(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters
    ) {
        return resolveExternalSplitsWithStats(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            FormatReader.NO_LIMIT,
            PlanningMemory.NONE
        );
    }

    /**
     * As above, and seeds the row demand the same way the filters are seeded: how many rows the query needs from the
     * relation below, as {@link #guardedRelations} recovered it from the fragment before the relation was lowered.
     * <p>
     * The seed reaches only a relation that is {@code plan} itself. The physical walk below never carries it into a
     * child, because it has no rule for which nodes preserve a row count - {@link #guardedRelations} does, on the
     * logical plan, and that is where the demand is decided. A demand carried through a filter would stop the scan
     * once the unfiltered rows covered it and answer the filtered LIMIT short, with nothing to say so.
     * <p>
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static Result resolveExternalSplitsWithStats(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory
    ) {
        return resolveExternalSplitsWithStats(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            0
        );
    }

    /** As above, carrying {@code task_concurrency} so discovery sizes LIMIT cuts to the planner's drivers.
     * <p>
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static Result resolveExternalSplitsWithStats(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency
    ) {
        return resolveExternalSplitsWithStats(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            taskConcurrency,
            TransportVersion.current()
        );
    }

    /**
     * As above, carrying the minimum transport version of the nodes that will read the splits, so a split provider never
     * emits a split shape an older node cannot read. Production callers must use this overload and pass the cluster's
     * minimum transport version: the narrower overloads assume every node runs this build, and are for tests only.
     */
    public static Result resolveExternalSplitsWithStats(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion
    ) {
        return resolveExternalSplitsWithStats(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            taskConcurrency,
            minTransportVersion,
            false
        );
    }

    /**
     * As above, and {@code filteredLimit} marks a LIMIT sitting behind a Filter so discovery can
     * footer-plan a first wave and emit the rest as whole-file splits.
     */
    public static Result resolveExternalSplitsWithStats(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion,
        boolean filteredLimit
    ) {
        ScanStats stats = new ScanStats();
        Traversal traversal = new Traversal(
            sourceFactories,
            maxRecordBytes,
            stats,
            isCancelled,
            listingMemory,
            taskConcurrency,
            minTransportVersion,
            filteredLimit
        );
        ExternalPlanningIo planningIo = ExternalPlanningIo.current();
        PhysicalPlan resolved;
        try (Releasable ignored = ExternalPlanningIo.activate(planningIo)) {
            resolved = resolveRecursive(plan, seedFilters, seedRowLimit, traversal);
        }
        return new Result(
            resolved,
            stats.filesScanned,
            stats.splitsScanned,
            stats.bytesPlanned,
            stats.cpuNanos,
            List.copyOf(stats.warnings),
            stats.splitDiscoveryProbes,
            stats.hasExternalScan,
            stats.usedPagedListing
        );
    }

    /**
     * Async counterpart of {@link #resolveExternalSplitsWithStats(PhysicalPlan, Map, int, BooleanSupplier, List)}.
     * {@code ComputeService} uses the async form (through the overload taking the minimum transport version) so the
     * inbound {@code SEARCH}/{@code esql_external_io} thread is not held in a gather latch. Sync
     * {@link #resolveExternalSplits} remains for unit tests on the test thread.
     * <p>
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        Executor executor,
        ActionListener<Result> listener
    ) {
        resolveExternalSplitsWithStatsAsync(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            FormatReader.NO_LIMIT,
            PlanningMemory.NONE,
            executor,
            listener
        );
    }

    /** As above, carrying the row demand {@link #guardedRelations} recovered for the relation below.
     * <p>
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        Executor executor,
        ActionListener<Result> listener
    ) {
        resolveExternalSplitsWithStatsAsync(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            0,
            executor,
            listener
        );
    }

    /** As above, carrying {@code task_concurrency} so discovery sizes LIMIT cuts to the planner's drivers.
     * <p>
     * Tests only: plans for a cluster where every node runs this build. Production callers must pass the minimum transport
     * version through the overload that takes it.
     */
    static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        Executor executor,
        ActionListener<Result> listener
    ) {
        resolveExternalSplitsWithStatsAsync(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            taskConcurrency,
            TransportVersion.current(),
            executor,
            listener
        );
    }

    /**
     * As above, carrying the minimum transport version of the nodes that will read the splits, so a split provider never
     * emits a split shape an older node cannot read. Production callers must use this overload and pass the cluster's
     * minimum transport version: the narrower overloads assume every node runs this build, and are for tests only.
     */
    public static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion,
        Executor executor,
        ActionListener<Result> listener
    ) {
        resolveExternalSplitsWithStatsAsync(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            taskConcurrency,
            minTransportVersion,
            false,
            executor,
            listener
        );
    }

    /**
     * As above, and {@code filteredLimit} marks a LIMIT sitting behind a Filter so discovery can
     * footer-plan a first wave and emit the rest as whole-file splits.
     */
    public static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion,
        boolean filteredLimit,
        Executor executor,
        ActionListener<Result> listener
    ) {
        resolveExternalSplitsWithStatsAsync(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            taskConcurrency,
            minTransportVersion,
            filteredLimit,
            false,
            executor,
            listener
        );
    }

    /**
     * As above, and {@code pagedListing} requests one LIST page with a resume rather than an eager drain.
     */
    public static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion,
        boolean filteredLimit,
        boolean pagedListing,
        Executor executor,
        ActionListener<Result> listener
    ) {
        resolveExternalSplitsWithStatsAsync(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            taskConcurrency,
            minTransportVersion,
            filteredLimit,
            pagedListing,
            false,
            executor,
            listener
        );
    }

    public static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion,
        boolean filteredLimit,
        boolean pagedListing,
        boolean reducingScan,
        Executor executor,
        ActionListener<Result> listener
    ) {
        resolveExternalSplitsWithStatsAsync(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            taskConcurrency,
            minTransportVersion,
            filteredLimit,
            pagedListing,
            reducingScan,
            true,
            executor,
            listener
        );
    }

    public static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion,
        boolean filteredLimit,
        boolean pagedListing,
        boolean reducingScan,
        boolean allowSpeculativeLookAhead,
        Executor executor,
        ActionListener<Result> listener
    ) {
        resolveExternalSplitsWithStatsAsync(
            plan,
            sourceFactories,
            maxRecordBytes,
            isCancelled,
            seedFilters,
            seedRowLimit,
            listingMemory,
            taskConcurrency,
            minTransportVersion,
            filteredLimit,
            pagedListing,
            reducingScan,
            allowSpeculativeLookAhead,
            null,
            executor,
            listener
        );
    }

    public static void resolveExternalSplitsWithStatsAsync(
        PhysicalPlan plan,
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        BooleanSupplier isCancelled,
        List<Expression> seedFilters,
        int seedRowLimit,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion,
        boolean filteredLimit,
        boolean pagedListing,
        boolean reducingScan,
        boolean allowSpeculativeLookAhead,
        @Nullable LeadingSortCandidate seedLeadingSort,
        Executor executor,
        ActionListener<Result> listener
    ) {
        ActionListener.run(listener, l -> {
            ScanStats stats = new ScanStats();
            ExternalPlanningIo planningIo = ExternalPlanningIo.current();
            resolveRecursiveAsync(
                plan,
                seedFilters,
                seedRowLimit,
                seedLeadingSort,
                new Traversal(
                    sourceFactories,
                    maxRecordBytes,
                    stats,
                    isCancelled,
                    listingMemory,
                    taskConcurrency,
                    minTransportVersion,
                    filteredLimit,
                    pagedListing,
                    reducingScan,
                    allowSpeculativeLookAhead
                ),
                wrapPlanningIo(executor, planningIo),
                l.map(
                    resolved -> new Result(
                        resolved,
                        stats.filesScanned,
                        stats.splitsScanned,
                        stats.bytesPlanned,
                        stats.cpuNanos,
                        List.copyOf(stats.warnings),
                        stats.splitDiscoveryProbes,
                        stats.hasExternalScan,
                        stats.usedPagedListing
                    )
                )
            );
        });
    }

    /**
     * What one call to this phase holds constant across every relation in the plan. The per-node values - the
     * plan node, the filters standing above it, the row demand reaching it - stay parameters, because those are
     * what the recursion varies. These do not vary, and threading them one by one grew every signature in the
     * recursion each time one was added.
     * <p>
     * {@code stats} is an accumulator the traversal writes as it goes, not a value: this carries the reference
     * the whole traversal shares. The executor is deliberately absent - only the async path has one, and a
     * nullable field here would fuse "which way we traverse" into the values being traversed with.
     */
    private static Executor wrapPlanningIo(Executor executor, ExternalPlanningIo planningIo) {
        if (planningIo == null) {
            return executor;
        }
        return ExternalIoExecutors.preserving(executor, command -> {
            try (var ignored = ExternalPlanningIo.activate(planningIo)) {
                command.run();
            }
        });
    }

    private record Traversal(
        Map<String, ExternalSourceFactory> sourceFactories,
        int maxRecordBytes,
        ScanStats stats,
        BooleanSupplier isCancelled,
        PlanningMemory listingMemory,
        int taskConcurrency,
        TransportVersion minTransportVersion,
        boolean filteredLimit,
        boolean pagedListing,
        boolean reducingScan,
        boolean allowSpeculativeLookAhead
    ) {
        Traversal(
            Map<String, ExternalSourceFactory> sourceFactories,
            int maxRecordBytes,
            ScanStats stats,
            BooleanSupplier isCancelled,
            PlanningMemory listingMemory,
            int taskConcurrency,
            TransportVersion minTransportVersion,
            boolean filteredLimit
        ) {
            this(
                sourceFactories,
                maxRecordBytes,
                stats,
                isCancelled,
                listingMemory,
                taskConcurrency,
                minTransportVersion,
                filteredLimit,
                false,
                false,
                true
            );
        }
    }

    private static void resolveRecursiveAsync(
        PhysicalPlan plan,
        List<Expression> ancestorFilters,
        int rowLimit,
        @Nullable LeadingSortCandidate leadingSort,
        Traversal traversal,
        Executor executor,
        ActionListener<PhysicalPlan> listener
    ) {
        if (plan instanceof ExternalSourceExec exec) {
            resolveExternalSourceAsync(exec, ancestorFilters, rowLimit, leadingSort, traversal, executor, listener);
            return;
        }
        if (plan instanceof LimitExec limit && limit.limit() instanceof Literal literal && literal.value() instanceof Integer value) {
            // Eager LimitExec→source also takes this rowLimit (parquet footer budget). Not paged-only.
            int childLimit = rowLimit == FormatReader.NO_LIMIT ? value : Math.min(rowLimit, value);
            // Limit is not row-preserving: a FilterExec above it must not prune the source, and
            // ordering the source best-first must not alter which rows a lower LimitExec keeps.
            List<Expression> filtersForChildren = PartitionPruningRule.rowPreserving(plan) ? ancestorFilters : List.of();
            resolveRecursiveAsync(
                limit.child(),
                filtersForChildren,
                childLimit,
                null,
                traversal,
                executor,
                listener.map(resolved -> resolved == limit.child() ? plan : limit.replaceChild(resolved))
            );
            return;
        }

        List<Expression> filtersForChildren = PartitionPruningRule.rowPreserving(plan) ? ancestorFilters : List.of();
        if (plan instanceof FilterExec filterExec) {
            List<Expression> extended = new ArrayList<>(filtersForChildren);
            for (Expression conjunction : splitAnd(filterExec.condition())) {
                extended.add(conjunction);
            }
            filtersForChildren = List.copyOf(extended);
        }

        // Only global TopNExec produces a leading-key sort candidate (TopNByExec is per-group and
        // has no shared global bound). Propagate only through row-preserving nodes and ExchangeExec.
        LeadingSortCandidate sortForChildren = leadingSortForChildren(plan, leadingSort);

        List<PhysicalPlan> children = plan.children();
        if (children.isEmpty()) {
            listener.onResponse(plan);
            return;
        }

        resolveChildrenAsync(
            plan,
            children,
            0,
            new ArrayList<>(children.size()),
            filtersForChildren,
            FormatReader.NO_LIMIT,
            sortForChildren,
            traversal,
            executor,
            listener
        );
    }

    @Nullable
    private static LeadingSortCandidate leadingSortForChildren(PhysicalPlan plan, @Nullable LeadingSortCandidate current) {
        if (plan instanceof TopNExec topN) {
            return buildLeadingSortCandidate(topN.order(), topN.limit());
        }
        if (current != null && (PartitionPruningRule.rowPreserving(plan) || plan instanceof ExchangeExec)) {
            return holdSafePhysical(plan) ? current : current.withoutHold();
        }
        return null;
    }

    @Nullable
    private static PartitionSortKey resolveSinglePartitionSortKey(
        ExternalSourceExec exec,
        LeadingSortCandidate candidate,
        PartitionMetadata partitionInfo
    ) {
        Attribute sourceAttr = null;
        for (Attribute attribute : exec.output()) {
            if (attribute.id().equals(candidate.attribute().id())) {
                sourceAttr = attribute;
                break;
            }
        }
        if (sourceAttr == null) {
            return null;
        }
        String name = sourceAttr.name();
        DataType partType = partitionInfo.partitionColumns().get(name);
        if (partType == null || PartitionSortKey.supports(partType) == false) {
            return null;
        }
        if (ReservedPartitionNames.surface(name).equals(name) == false) {
            return null;
        }
        DeclaredReadSpec declared = exec.declaredReadSpec();
        if (declared != null && (declared.renames().containsKey(name) || declared.renames().containsValue(name))) {
            return null;
        }
        if (partType.equals(sourceAttr.dataType()) == false) {
            return null;
        }
        return new PartitionSortKey(name, partType, candidate.ascending(), candidate.nullsFirst());
    }

    @Nullable
    private static PartitionSortKey resolvePartitionSortKey(
        ExternalSourceExec exec,
        @Nullable LeadingSortCandidate candidate,
        @Nullable PartitionMetadata partitionInfo
    ) {
        if (candidate == null || exec.pushedTopN() != null || partitionInfo == null) {
            return null;
        }
        PartitionSortKey first = resolveSinglePartitionSortKey(exec, candidate, partitionInfo);
        if (first == null) {
            return null;
        }
        List<PartitionSortKey> secondary = List.of();
        if (candidate.secondary().isEmpty() == false) {
            Set<String> seen = new HashSet<>();
            seen.add(first.columnName());
            secondary = new ArrayList<>(candidate.secondary().size());
            for (LeadingSortCandidate next : candidate.secondary()) {
                PartitionSortKey resolved = resolveSinglePartitionSortKey(exec, next, partitionInfo);
                if (resolved == null || seen.add(resolved.columnName()) == false) {
                    break;
                }
                secondary.add(resolved);
            }
        }
        boolean holdEligible = candidate.holdEligible() && candidate.holdLimit() > 0 && exec.pruningConditions().isEmpty();
        int holdLimit = holdEligible ? candidate.holdLimit() : FormatReader.NO_LIMIT;
        return new PartitionSortKey(
            first.columnName(),
            first.dataType(),
            first.ascending(),
            first.nullsFirst(),
            secondary,
            holdEligible,
            holdLimit
        );
    }

    private static void resolveChildrenAsync(
        PhysicalPlan plan,
        List<PhysicalPlan> children,
        int index,
        List<PhysicalPlan> newChildren,
        List<Expression> filtersForChildren,
        int rowLimit,
        @Nullable LeadingSortCandidate leadingSort,
        Traversal traversal,
        Executor executor,
        ActionListener<PhysicalPlan> listener
    ) {
        if (index >= children.size()) {
            boolean changed = false;
            for (int i = 0; i < children.size(); i++) {
                if (newChildren.get(i) != children.get(i)) {
                    changed = true;
                    break;
                }
            }
            if (changed == false) {
                listener.onResponse(plan);
                return;
            }
            if (plan instanceof UnaryExec unary && newChildren.size() == 1) {
                listener.onResponse(unary.replaceChild(newChildren.get(0)));
                return;
            }
            listener.onResponse(plan.replaceChildren(newChildren));
            return;
        }
        try {
            resolveRecursiveAsync(
                children.get(index),
                filtersForChildren,
                rowLimit,
                leadingSort,
                traversal,
                executor,
                ActionListener.wrap(resolved -> {
                    newChildren.add(resolved);
                    resolveChildrenAsync(
                        plan,
                        children,
                        index + 1,
                        newChildren,
                        filtersForChildren,
                        rowLimit,
                        leadingSort,
                        traversal,
                        executor,
                        listener
                    );
                }, e -> {
                    for (PhysicalPlan resolvedChild : newChildren) {
                        closeContinuations(resolvedChild);
                    }
                    listener.onFailure(e);
                })
            );
        } catch (Exception e) {
            for (PhysicalPlan resolvedChild : newChildren) {
                closeContinuations(resolvedChild);
            }
            listener.onFailure(e);
        }
    }

    private static PhysicalPlan resolveRecursive(PhysicalPlan plan, List<Expression> ancestorFilters, int rowLimit, Traversal traversal) {
        if (plan instanceof ExternalSourceExec exec) {
            return resolveExternalSource(exec, ancestorFilters, rowLimit, traversal);
        }
        if (plan instanceof LimitExec limit && limit.limit() instanceof Literal literal && literal.value() instanceof Integer value) {
            // Eager LimitExec→source also takes this rowLimit (parquet footer budget). Not paged-only.
            int childLimit = rowLimit == FormatReader.NO_LIMIT ? value : Math.min(rowLimit, value);
            List<Expression> filtersForChildren = PartitionPruningRule.rowPreserving(plan) ? ancestorFilters : List.of();
            PhysicalPlan resolved = resolveRecursive(limit.child(), filtersForChildren, childLimit, traversal);
            return resolved == limit.child() ? plan : limit.replaceChild(resolved);
        }

        List<Expression> filtersForChildren = PartitionPruningRule.rowPreserving(plan) ? ancestorFilters : List.of();
        if (plan instanceof FilterExec filterExec) {
            List<Expression> extended = new ArrayList<>(filtersForChildren);
            for (Expression conjunction : splitAnd(filterExec.condition())) {
                extended.add(conjunction);
            }
            filtersForChildren = List.copyOf(extended);
        }

        List<PhysicalPlan> children = plan.children();
        if (children.isEmpty()) {
            return plan;
        }

        boolean changed = false;
        List<PhysicalPlan> newChildren = new ArrayList<>(children.size());
        for (PhysicalPlan child : children) {
            PhysicalPlan resolved = resolveRecursive(child, filtersForChildren, FormatReader.NO_LIMIT, traversal);
            if (resolved != child) {
                changed = true;
            }
            newChildren.add(resolved);
        }

        if (changed == false) {
            return plan;
        }

        if (plan instanceof UnaryExec unary && newChildren.size() == 1) {
            return unary.replaceChild(newChildren.get(0));
        }
        return plan.replaceChildren(newChildren);
    }

    private static PhysicalPlan resolveExternalSource(
        ExternalSourceExec exec,
        List<Expression> ancestorFilters,
        int rowLimit,
        Traversal traversal
    ) {
        ExternalSourceFactory factory = traversal.sourceFactories().get(exec.sourceType());
        SplitProvider splitProvider = factory != null ? factory.splitProvider() : SplitProvider.SINGLE;
        SplitDiscoveryContext context = discoveryContext(exec, ancestorFilters, rowLimit, traversal);

        SplitDiscoveryResult result;
        try {
            result = splitProvider.discoverSplits(context);
        } catch (Exception e) {
            throw wrapDiscoveryFailure(exec, e);
        }
        return applyDiscoveryResult(exec, result, traversal.stats(), exec.fileList(), context, splitProvider != SplitProvider.SINGLE);
    }

    private static void resolveExternalSourceAsync(
        ExternalSourceExec exec,
        List<Expression> ancestorFilters,
        int rowLimit,
        @Nullable LeadingSortCandidate leadingSort,
        Traversal traversal,
        Executor executor,
        ActionListener<PhysicalPlan> listener
    ) {
        ExternalSourceFactory factory = traversal.sourceFactories().get(exec.sourceType());
        SplitProvider splitProvider = factory != null ? factory.splitProvider() : SplitProvider.SINGLE;
        SplitDiscoveryContext context = discoveryContext(exec, ancestorFilters, rowLimit, leadingSort, traversal);

        boolean performedDiscovery = splitProvider != SplitProvider.SINGLE;
        splitProvider.discoverSplitsAsync(context, executor, ActionListener.wrap(result -> {
            try {
                listener.onResponse(applyDiscoveryResult(exec, result, traversal.stats(), exec.fileList(), context, performedDiscovery));
            } catch (Exception e) {
                closeDiscoveryResult(result);
                listener.onFailure(wrapDiscoveryFailure(exec, e));
            }
        }, e -> listener.onFailure(wrapDiscoveryFailure(exec, e))));
    }

    private static SplitDiscoveryContext discoveryContext(
        ExternalSourceExec exec,
        List<Expression> ancestorFilters,
        int rowLimit,
        Traversal traversal
    ) {
        return discoveryContext(exec, ancestorFilters, rowLimit, null, traversal);
    }

    private static SplitDiscoveryContext discoveryContext(
        ExternalSourceExec exec,
        List<Expression> ancestorFilters,
        int rowLimit,
        @Nullable LeadingSortCandidate leadingSort,
        Traversal traversal
    ) {
        FileList fileList = exec.fileList();
        PartitionMetadata partitionInfo = fileList != null ? fileList.partitionMetadata() : null;
        PartitionSortKey partitionSortKey = resolvePartitionSortKey(exec, leadingSort, partitionInfo);

        // Partition columns must survive: FileSplitProvider.buildSurvivors strips them via stripPartitionColumns.
        ExternalSchema querySchema = ExternalSchema.dataAttributesOf(exec.output());

        // Bind filter hints to the relation's output by NameId, not by name. A downstream EVAL/DISSECT/GROK/ENRICH can
        // introduce an attribute that SHARES A NAME with a partition column (e.g. `EVAL year = ...`) whose filter
        // `PushDownAndCombineFilters` may leave above the generating node and thus in ancestorFilters. Pruning by the
        // path partition value for such a row-derived column produces silently wrong answers. Keeping only conjuncts
        // whose every attribute reference resolves by id into exec.output() drops those shadowing filters; the split
        // provider's per-file matcher then sees only genuine partition/data-column predicates.
        List<Expression> boundFilters = filtersBoundToOutput(ancestorFilters, exec.output());
        Set<String> metadataColumnNames = ExternalMetadataColumns.metadataNames(exec.output());

        return new SplitDiscoveryContext(
            new SimpleSourceMetadata(
                querySchema.attributes(),
                exec.sourceType(),
                exec.sourcePath(),
                null,
                null,
                exec.sourceMetadata(),
                exec.config()
            ),
            fileList != null ? fileList : FileList.UNRESOLVED,
            exec.schemaMap(),
            exec.config(),
            partitionInfo,
            boundFilters,
            querySchema,
            exec.unifiedSchema(),
            traversal.maxRecordBytes(),
            traversal.isCancelled(),
            exec.declaredReadSpec(),
            metadataColumnNames,
            PartitionValueLayout.retainedKeys(querySchema, partitionInfo, metadataColumnNames),
            rowLimit,
            traversal.listingMemory(),
            traversal.taskConcurrency(),
            traversal.minTransportVersion(),
            traversal.filteredLimit(),
            null,
            traversal.pagedListing(),
            traversal.reducingScan(),
            boundPruningConditions(exec.pruningConditions(), exec.output()),
            traversal.allowSpeculativeLookAhead(),
            partitionSortKey
        );
    }

    public static void closeContinuations(@Nullable PhysicalPlan plan) {
        if (plan == null) {
            return;
        }
        plan.forEachDown(p -> {
            if (p instanceof ExternalSourceExec exec) {
                closeContinuation(exec.listingContinuation());
            } else if (p instanceof FragmentExec fragment) {
                fragment.fragment().forEachDown(ExternalRelation.class, rel -> closeContinuation(rel.listingContinuation()));
            }
        });
    }

    public static void closeContinuation(@Nullable ListingContinuation continuation) {
        if (continuation == null) {
            return;
        }
        Releasables.close(continuation.planningReservation(), continuation.resume().fanOut());
    }

    private static void closeDiscoveryResult(@Nullable SplitDiscoveryResult result) {
        if (result == null) {
            return;
        }
        Releasables.close(result.planningReservation(), result.resume() == null ? null : result.resume().fanOut());
    }

    /**
     * No {@link ExternalFailures#classify} runs between split discovery and the REST response, so this is where a
     * discovery failure is detached from storage-client causes, whose messages name the bucket and key.
     * Package-visible so a paged refill uses the same wrapping.
     */
    static RuntimeException wrapDiscoveryFailure(Exception e) {
        return wrapDiscoveryFailure("external source", "file", e);
    }

    static RuntimeException wrapDiscoveryFailure(ListingContinuation continuation, Exception e) {
        SourceMetadata metadata = continuation == null ? null : continuation.seed().metadata();
        String label = metadata == null || metadata.location() == null ? "external source" : StoragePath.objectName(metadata.location());
        String type = metadata == null || metadata.sourceType() == null ? "file" : metadata.sourceType();
        return wrapDiscoveryFailure(label, type, e);
    }

    private static RuntimeException wrapDiscoveryFailure(ExternalSourceExec exec, Exception e) {
        return wrapDiscoveryFailure(sourceLabel(exec), exec.sourceType(), e);
    }

    private static RuntimeException wrapDiscoveryFailure(String sourceLabel, String sourceType, Exception e) {
        if (ExceptionsHelper.unwrap(e, TaskCancelledException.class) instanceof TaskCancelledException cancelled) {
            return ExternalFailures.detach(cancelled);
        }
        if (e instanceof ElasticsearchException ee) {
            return ExternalFailures.detach(ee);
        }
        String context = "failed to discover splits for external source [" + sourceLabel + "] of type [" + sourceType + "]";
        if (e instanceof IllegalArgumentException) {
            String forwardable = ExternalFailures.forwardableDetail(e);
            ExternalFailures.logClientFailure(e);
            return new IllegalArgumentException(forwardable != null ? context + ": " + forwardable : context);
        }
        RuntimeException surfaced = ExternalFailures.surface(e, context);
        if (surfaced != e) {
            return surfaced;
        }
        LOGGER.warn("Split discovery failed (cause logged, not forwarded)", e);
        String forwardable = ExternalFailures.forwardableDetail(e);
        String detail = forwardable != null ? forwardable : ExternalFailures.rootCause(e).getClass().getSimpleName();
        return new ElasticsearchException("{}: {}", context, detail);
    }

    private static String sourceLabel(ExternalSourceExec exec) {
        return StoragePath.objectName(exec.sourcePath());
    }

    private static PhysicalPlan applyDiscoveryResult(
        ExternalSourceExec exec,
        SplitDiscoveryResult result,
        ScanStats stats,
        FileList fileList,
        SplitDiscoveryContext context,
        boolean performedDiscovery
    ) {
        if (performedDiscovery) {
            stats.hasExternalScan = true;
        }
        if (result.usedPagedListing()) {
            stats.usedPagedListing = true;
        }
        // A provider that discovered its own files says so here. Until this is applied the plan still holds the
        // listing resolution had - a prefix - and the fall-through below reads it as though it were the dataset.
        if (result.fileSet() != null) {
            exec = exec.withFileList(result.fileSet());
            fileList = result.fileSet();
            if (result.schemaMap() != null) {
                exec = exec.withSchemaMap(result.schemaMap());
            }
        }
        if (result.resume() != null) {
            // Seed must list the next page without the copied fileList (dropCopiedListingState clears it).
            SplitDiscoveryContext seed = context.withScanFileSet(FileList.EMPTY).withPagedListing(true);
            exec = exec.withListingContinuation(
                new ListingContinuation(seed, result.resume(), ExternalPlanningIo.current(), result.planningReservation())
            );
        }
        // Before the branches, because what discovery warns about does not depend on whether it produced splits.
        // A partition value the dataset's own type cannot hold reads null in the answer, and that is as true of a
        // relation that was pruned or fell through as of one that was read - collecting these only where splits
        // exist dropped the warning on exactly the queries with nothing else to signal with.
        stats.warnings.addAll(result.warnings());
        List<ExternalSplit> splits = result.splits();
        if (splits.isEmpty() && result.resume() != null) {
            // Empty first page with more keys to list: keep the slice-queue path open. Do not fall through
            // to a whole FileList read.
            return exec;
        }
        if (splits.isEmpty()) {
            // No splits because every file was eliminated by a row-count-preserving filter contradiction (see
            // SplitDiscoveryResult#exhaustivelyPruned). Swap in FileList.EMPTY so the read path scans nothing, and
            // drop schemaMap: nothing left to read still held the per-file schema on the coordinator. A row filter
            // still runs downstream, so the answer is unchanged (0 rows) and the scanned counts stay an honest
            // zero. An empty result that is NOT an exhaustive prune (unresolved glob, SINGLE source, empty file
            // list, or a provider that could not certify its prune) falls through to the whole read.
            // Only over a complete listing. "Every file was pruned" is a claim about the dataset, and a prefix
            // cannot make it: swapping in EMPTY there would drop matching files past the prefix and report the
            // query as reading nothing.
            // What this guards is a provider that certifies a prune while returning no file set of its own -
            // fileList is then still the exec's, which may be a prefix. It cannot fire for FileSplitProvider,
            // which always names its discovered set, so fileList was reassigned above to that complete listing
            // and the prune verdict was reached over it. An absent listing is treated as complete, which keeps
            // the behaviour this guard was added to: it narrows the shortcut, it does not widen it.
            if (result.exhaustivelyPruned() && (fileList == null || fileList.isTruncated() == false)) {
                return exec.withFileList(FileList.EMPTY).withSchemaMap(Map.of());
            }
            // The fall-through reads every file in the resolved list, each as one unit, so the accounting must say
            // that: reporting zeros here would describe a full-dataset read as no work at all. An unresolved list
            // reports zero because its listing has not happened yet (the counts do not exist at this layer), and a
            // file-less SINGLE source reports zero by contract (SplitDiscoveryResult).
            if (fileList != null && fileList.isResolved() && fileList.isEmpty() == false) {
                int fileCount = fileList.fileCount();
                stats.filesScanned += fileCount;
                stats.splitsScanned += fileCount;
                stats.bytesPlanned += fileList.totalSizeInBytes();
            }
            return exec;
        }
        stats.filesScanned += result.filesScanned();
        stats.splitsScanned += splits.size();
        stats.cpuNanos += result.cpuNanos();
        stats.splitDiscoveryProbes += result.splitDiscoveryProbes();
        for (ExternalSplit split : splits) {
            long sizeInBytes = split.estimatedSizeInBytes();
            if (sizeInBytes > 0) {
                stats.bytesPlanned += sizeInBytes;
            }
        }
        return exec.withSplits(splits);
    }

    /**
     * Retains only those conjuncts whose every referenced attribute resolves by {@link NameId} into {@code output}.
     * {@link AttributeSet} keys on the attribute id (semantic equality), so a conjunct referencing an attribute that
     * merely shares a name with an output column — but was produced by a downstream {@code EVAL}/{@code DISSECT}/etc.
     * with a distinct id — is dropped. A conjunct that references an attribute genuinely in the relation's output
     * (a partition column or a data column) is kept.
     */
    private static List<Expression> filtersBoundToOutput(List<Expression> filters, List<Attribute> output) {
        if (filters.isEmpty()) {
            return filters;
        }
        AttributeSet outputSet = AttributeSet.of(output);
        List<Expression> bound = new ArrayList<>(filters.size());
        for (Expression filter : filters) {
            if (outputSet.containsAll(filter.references())) {
                bound.add(filter);
            }
        }
        return bound;
    }

    static List<Expression> boundPruningConditions(List<Expression> conditions, List<Attribute> output) {
        if (conditions.isEmpty() || output.isEmpty()) {
            return List.of();
        }
        Map<NameId, Attribute> attrsById = HashMap.newHashMap(output.size());
        for (Attribute attr : output) {
            if (attr instanceof ReferenceAttribute || attr.getClass() == FieldAttribute.class) {
                attrsById.put(attr.id(), attr);
            }
        }
        if (attrsById.isEmpty()) {
            return List.of();
        }
        List<Expression> bound = new ArrayList<>(conditions.size());
        for (Expression cond : conditions) {
            var refs = cond.references();
            if (refs.isEmpty() == false && refs.stream().allMatch(ref -> matchesBoundAttribute(ref, attrsById))) {
                bound.add(cond.transformDown(Attribute.class, a -> attrsById.getOrDefault(a.id(), a)));
            }
        }
        return bound;
    }

    private static boolean matchesBoundAttribute(Attribute ref, Map<NameId, Attribute> attrsById) {
        Attribute current = attrsById.get(ref.id());
        if (current == null
            || current.getClass() != ref.getClass()
            || current.dataType() != ref.dataType()
            || current.synthetic() != ref.synthetic()) {
            return false;
        }
        if (ref instanceof ReferenceAttribute refRa) {
            ReferenceAttribute currentRa = (ReferenceAttribute) current;
            return Objects.equals(currentRa.name(), refRa.name())
                && Objects.equals(currentRa.qualifier(), refRa.qualifier())
                && Objects.equals(currentRa.valuesAnalyzer(), refRa.valuesAnalyzer());
        }
        if (ref instanceof FieldAttribute refFa) {
            FieldAttribute currentFa = (FieldAttribute) current;
            return Objects.equals(currentFa.fieldName(), refFa.fieldName())
                && Objects.equals(currentFa.parentName(), refFa.parentName())
                && Objects.equals(currentFa.field().getName(), refFa.field().getName());
        }
        return false;
    }
}
