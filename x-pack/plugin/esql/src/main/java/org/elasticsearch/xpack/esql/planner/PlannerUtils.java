/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.apache.lucene.analysis.Analyzer;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.operator.PlanTimeProfile;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.SliceSelection;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.index.analysis.AnalyzerScope;
import org.elasticsearch.index.analysis.NamedAnalyzer;
import org.elasticsearch.index.mapper.IndexFieldMapper;
import org.elasticsearch.index.mapper.MappedFieldType;
import org.elasticsearch.index.mapper.TextFieldMapper;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.CoordinatorRewriteContext;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.transport.RemoteClusterAware;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.capabilities.TranslationAware;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.AttributeSet;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.PotentiallyUnmappedKeywordEsField;
import org.elasticsearch.xpack.esql.core.type.UnionTypeEsField;
import org.elasticsearch.xpack.esql.core.util.Holder;
import org.elasticsearch.xpack.esql.core.util.Queries;
import org.elasticsearch.xpack.esql.datasources.FormatReaderRegistry;
import org.elasticsearch.xpack.esql.datasources.ListingContinuation;
import org.elasticsearch.xpack.esql.datasources.spi.ExternalSplit;
import org.elasticsearch.xpack.esql.dsltranslate.ViewRequestFilterRewriter;
import org.elasticsearch.xpack.esql.expression.function.blockloader.EvaluatedOnDataNodes;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.io.stream.PlanStreamWrapperQueryBuilder;
import org.elasticsearch.xpack.esql.optimizer.ExternalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalLogicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalPlanOptimizer;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.InsertFieldExtraction;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.PushExpressionsToFieldLoad;
import org.elasticsearch.xpack.esql.plan.PlanJsonLog;
import org.elasticsearch.xpack.esql.plan.QueryPlan;
import org.elasticsearch.xpack.esql.plan.logical.BranchPlan;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.ExternalRelation;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LeafPlan;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PipelineBreaker;
import org.elasticsearch.xpack.esql.plan.logical.Row;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.LookupJoin;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.EstimatesRowSize;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSinkExec;
import org.elasticsearch.xpack.esql.plan.physical.ExchangeSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.IntoExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitByExec;
import org.elasticsearch.xpack.esql.plan.physical.LimitExec;
import org.elasticsearch.xpack.esql.plan.physical.LookupJoinExec;
import org.elasticsearch.xpack.esql.plan.physical.MergeExec;
import org.elasticsearch.xpack.esql.plan.physical.MetricsInfoExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNByExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.plan.physical.TsInfoExec;
import org.elasticsearch.xpack.esql.planner.mapper.LocalMapper;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlSearchExecutionContext;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchContextStats;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.index.mapper.MappedFieldType.FieldExtractPreference.DOC_VALUES;
import static org.elasticsearch.index.mapper.MappedFieldType.FieldExtractPreference.NONE;
import static org.elasticsearch.index.query.QueryBuilders.boolQuery;
import static org.elasticsearch.xpack.esql.capabilities.TranslationAware.translatable;
import static org.elasticsearch.xpack.esql.core.util.Queries.Clause.FILTER;
import static org.elasticsearch.xpack.esql.planner.TranslatorHandler.TRANSLATOR_HANDLER;

public class PlannerUtils {
    private static final Logger LOGGER = LogManager.getLogger(PlannerUtils.class);

    /**
     * Resolves a named analyzer from the node-level {@link AnalysisRegistry}. Shared by the {@code analyzer} option of
     * {@code HIGHLIGHT} ({@link org.elasticsearch.xpack.esql.plan.logical.Highlight}, {@link HighlightQueryBuilders}) and
     * {@code TOP_SNIPPETS} ({@link org.elasticsearch.xpack.esql.evaluator.EvalMapper}).
     *
     * @return the resolved analyzer as a {@link NamedAnalyzer} carrying the position increment gap the analyzer would
     *         have on a mapped text field, or {@code null} when {@code analyzerName} is {@code null} (no override
     *         requested)
     * @throws InvalidArgumentException if the registry is unavailable, the analyzer fails to load, or no analyzer is
     *                                  registered under {@code analyzerName}
     */
    // TODO: Move analyzer verification into a shared helper that HIGHLIGHT, TOP_SNIPPETS, MATCH, and MATCH_PHRASE can use.
    // FullTextFunction may be the right place for it.
    @Nullable
    public static NamedAnalyzer resolveAnalyzer(@Nullable String analyzerName, @Nullable AnalysisRegistry analysisRegistry) {
        if (analyzerName == null) {
            return null;
        }
        if (analysisRegistry == null) {
            throw new InvalidArgumentException("analyzer [{}] cannot be resolved without an analysis registry", analyzerName);
        }
        Analyzer analyzer;
        try {
            analyzer = analysisRegistry.getAnalyzer(analyzerName);
        } catch (IOException e) {
            throw new InvalidArgumentException(e, "failed to load analyzer [{}]: {}", analyzerName, e.getMessage());
        }
        if (analyzer == null) {
            throw new InvalidArgumentException("[{}] is not a registered analyzer", analyzerName);
        }
        if (analyzer instanceof NamedAnalyzer named) {
            return named;
        }
        // Node-level plugin analyzers (AnalysisPlugin#getAnalyzers) resolve to bare Lucene analyzers: the registry
        // bakes the text-field position increment gap only into prebuilt analyzers. Wrap them the way index
        // mappings do, so multi-value analysis keeps the gap the same analyzer would have on a mapped field.
        return new NamedAnalyzer(analyzerName, AnalyzerScope.GLOBAL, analyzer, TextFieldMapper.Defaults.POSITION_INCREMENT_GAP);
    }

    /**
     * Recursively decomposes a physical plan containing nested {@link MergeExec} nodes into an immutable {@link SubPlan} tree. Each
     * {@link MergeExec} becomes a {@link SubPlan.Merge} node: the merge is replaced by an {@link ExchangeSourceExec} in the coordinator
     * segment plan, and each of its children is wrapped in an {@link ExchangeSinkExec} before recursion. A plan with no {@link MergeExec}
     * becomes a {@link SubPlan.Leaf}.
     * <p>
     * A coordinator segment may contain only one topmost {@link MergeExec} — encountering a second one at the same level is a planning
     * error, because one compute context supplies one exchange source to all {@link ExchangeSourceExec} nodes in the segment.
     * <p>
     * Example — a 3-level nested plan (outer MergeExec with both leaf and inner MergeExec children):
     * <pre>
     * Input physical plan:
     *   LimitExec
     *   └─ MergeExec                          ← outer merge
     *      ├─ LeafA                            ← plain producer branch
     *      ├─ MergeExec                        ← inner merge A
     *      │  ├─ LeafB
     *      │  └─ LeafC
     *      └─ MergeExec                        ← inner merge B
     *         ├─ LeafD
     *         └─ LeafE
     *
     * Result SubPlan tree:
     *   Merge(plan = LimitExec → ExchangeSourceExec)           ← outer merge replaced by ExchangeSourceExec
     *   ├─ Leaf(plan = ExchangeSinkExec → LeafA)               ← plain leaf wrapped in ExchangeSinkExec
     *   ├─ Merge(plan = ExchangeSinkExec → ExchangeSourceExec) ← inner merge A: produces to outer (ExchangeSinkExec)
     *   │  ├─ Leaf(plan = ExchangeSinkExec → LeafB)            │  and consumes from its children (ExchangeSourceExec)
     *   │  └─ Leaf(plan = ExchangeSinkExec → LeafC)
     *   └─ Merge(plan = ExchangeSinkExec → ExchangeSourceExec) ← inner merge B: same structure
     *      ├─ Leaf(plan = ExchangeSinkExec → LeafD)
     *      └─ Leaf(plan = ExchangeSinkExec → LeafE)
     * </pre>
     * <p>
     * There is an additional split of each leaf into a data-node plan and coordinator plan. That split is performed later by
     * {@link #breakPlanBetweenCoordinatorAndDataNode(PhysicalPlan, Configuration)}.
     */
    public static SubPlan buildSubPlan(PhysicalPlan plan) {
        var topmostMerge = new Holder<MergeExec>();
        PhysicalPlan segmentPlan = plan.transformDownSkipBranch((p, skipBranch) -> {
            if (p instanceof MergeExec merge) {
                if (topmostMerge.get() != null) {
                    // this plan shape is not possible with the current planner
                    LOGGER.debug("expected a single topmost MergeExec in a coordinator segment, found multiple in [{}]", plan);
                    throw new EsqlIllegalArgumentException("expected a single topmost MergeExec in a coordinator segment");
                }
                topmostMerge.set(merge);
                skipBranch.set(true);
                return new ExchangeSourceExec(merge.source(), merge.output(), false).withExchange(merge.exchange());
            }
            return p;
        });
        if (topmostMerge.get() == null) {
            return new SubPlan.Leaf(segmentPlan);
        }
        MergeExec merge = topmostMerge.get();
        List<SubPlan> children = new ArrayList<>(merge.children().size());
        for (int i = 0; i < merge.children().size(); i++) {
            PhysicalPlan child = merge.children().get(i);
            SubPlan childPlan = buildSubPlan(mergeChildSink(merge, i, child));
            if (merge.kind() == MergeExec.Kind.SHARED) {
                if (merge.sharedId() == null || merge.children().size() != 1) {
                    throw new EsqlIllegalArgumentException("a shared merge has one child, and names the plan it shares");
                }
                if (childPlan instanceof SubPlan.Leaf leaf) {
                    // the leaf of every branch that reads the plan carries its id, so that they run as one
                    childPlan = new SubPlan.Leaf(leaf.plan(), merge.sharedId());
                } else {
                    throw new EsqlIllegalArgumentException("a shared plan cannot contain a merge");
                }
            }
            children.add(childPlan);
        }
        return new SubPlan.Merge(segmentPlan, List.copyOf(children), merge.kind());
    }

    /**
     * When the plan contains children like {@code MergeExec} resulted from the planning of commands such as FORK,
     * we need to break the plan into sub plans and a main coordinator plan.
     * The result pages from each sub plan will be funneled to the main coordinator plan.
     * To achieve this, we wire each sub plan with a {@code ExchangeSinkExec} and add a {@code ExchangeSourceExec}
     * to the main coordinator plan.
     * There is an additional split of each sub plan into a data node plan and coordinator plan.
     * This split is not done here, but as part of {@code PlannerUtils#breakPlanBetweenCoordinatorAndDataNode}.
     * <p>
     * {@link SubPlansAndMainPlan#kind()} is the kind of the {@link MergeExec} whose children became the
     * subplans, so placement does not need a second walk to recover it. Nested merges still collapse to
     * the outermost node: {@code transformUp} overwrites {@code subplans} as it walks out, and that
     * same node supplies the kind.
     */
    public static SubPlansAndMainPlan breakPlanIntoSubPlansAndMainPlan(PhysicalPlan plan) {
        var subplans = new Holder<List<PhysicalPlan>>();
        var kind = new Holder<MergeExec.Kind>();
        PhysicalPlan mainPlan = plan.transformUp(MergeExec.class, me -> {
            List<PhysicalPlan> sinks = new ArrayList<>(me.children().size());
            for (int i = 0; i < me.children().size(); i++) {
                sinks.add(mergeChildSink(me, i, me.children().get(i)));
            }
            subplans.set(List.copyOf(sinks));
            kind.set(me.kind());
            return new ExchangeSourceExec(me.source(), me.output(), false).withExchange(me.exchange());
        });

        return new SubPlansAndMainPlan(subplans.get(), mainPlan, kind.get());
    }

    /**
     * Wraps child {@code index} of {@code merge} in the sink that feeds the merge's source. Every sink of one merge shares the merge's
     * exchange, and {@code index} tells them apart.
     */
    private static ExchangeSinkExec mergeChildSink(MergeExec merge, int index, PhysicalPlan child) {
        ExchangeSinkExec sink = new ExchangeSinkExec(child.source(), child.output(), false, child);
        if (merge.exchange() != null) {
            sink.withExchange(merge.exchange().withChildIndex(index));
        }
        return sink;
    }

    /**
     * Result of splitting a {@link MergeExec} into per-child subplans plus the coordinator plan that
     * gathers them. {@code subplans} and {@code kind} are null when the plan has no merge.
     */
    public record SubPlansAndMainPlan(List<PhysicalPlan> subplans, PhysicalPlan mainPlan, MergeExec.Kind kind) {}

    public static Tuple<PhysicalPlan, PhysicalPlan> breakPlanBetweenCoordinatorAndDataNode(PhysicalPlan plan, Configuration config) {
        var dataNodePlan = new Holder<PhysicalPlan>();

        /*
         * Split the plan at the first ExchangeExec we encounter from the root (pre-order), turning that ExchangeExec into an
         * ExchangeSourceExec for the coordinator, and returning the corresponding ExchangeSinkExec for the data node plan.
         *
         * It is important to NOT transform ExchangeExec nodes below that split point: those are handled by later planning stages
         * (e.g., node-level reduction on the data node) and are not wired up by this method.
         */
        PhysicalPlan coordinatorPlan = plan.transformDownSkipBranch((p, skipBranch) -> {
            if (p instanceof ExchangeExec e) {
                if (dataNodePlan.get() != null) {
                    // Multiple exchange points are not supported by this split helper.
                    throw new EsqlIllegalArgumentException("expected a single ExchangeExec when splitting coordinator and data node plans");
                }
                dataNodePlan.set(new ExchangeSinkExec(e.source(), e.output(), e.inBetweenAggs(), e.child()).withExchange(e.exchange()));
                skipBranch.set(true);
                return new ExchangeSourceExec(e.source(), e.output(), e.inBetweenAggs()).withExchange(e.exchange());
            }
            return p;
        });
        return new Tuple<>(coordinatorPlan, dataNodePlan.get());
    }

    public sealed interface PlanReduction {}

    public enum SimplePlanReduction implements PlanReduction {
        NO_REDUCTION,
    }

    /** The plan here is used as a fallback if the reduce driver cannot be planned in a way that avoids field extraction after TopN. */
    public record TopNReduction(PhysicalPlan plan) implements PlanReduction {}

    /** The plan here is used as a fallback if the reduce driver cannot be planned in a way that avoids field extraction after TopNBy. */
    public record TopNByReduction(PhysicalPlan plan) implements PlanReduction {}

    /** The plan here is used as a fallback if the reduce driver cannot be planned in a way that avoids field extraction after LimitBy. */
    public record LimitByReduction(PhysicalPlan plan) implements PlanReduction {}

    /** The plan here is used as a fallback if the reduce driver cannot be planned in a way that avoids field extraction after Limit. */
    public record LimitReduction(PhysicalPlan plan) implements PlanReduction {}

    public record ReducedPlan(PhysicalPlan plan) implements PlanReduction {}

    public static PlanReduction reductionPlan(PhysicalPlan plan) {
        // find the logical fragment
        var fragments = plan.collectFirstChildren(p -> p instanceof FragmentExec);
        if (fragments.isEmpty()) {
            return SimplePlanReduction.NO_REDUCTION;
        }
        final FragmentExec fragment = (FragmentExec) fragments.getFirst();

        // Though FORK is technically a pipeline breaker, it should never show up here.
        // See also: https://github.com/elastic/elasticsearch/pull/131945/files#r2235572935
        final var pipelineBreakers = fragment.fragment().collectFirstChildren(p -> p instanceof PipelineBreaker);
        if (pipelineBreakers.isEmpty()) {
            return SimplePlanReduction.NO_REDUCTION;
        }
        final LogicalPlan pipelineBreaker = pipelineBreakers.getFirst();
        int estimatedRowSize = fragment.estimatedRowSize();
        return switch (LocalMapper.INSTANCE.map(pipelineBreaker)) {
            case TopNExec topN -> new TopNReduction(EstimatesRowSize.estimateRowSize(estimatedRowSize, topN));
            case TopNByExec topNBy -> new TopNByReduction(EstimatesRowSize.estimateRowSize(estimatedRowSize, topNBy));
            case LimitByExec limitBy -> new LimitByReduction(EstimatesRowSize.estimateRowSize(estimatedRowSize, limitBy));
            case LimitExec limit -> new LimitReduction(EstimatesRowSize.estimateRowSize(estimatedRowSize, limit));
            // Time-series queries are grouped by `_tsid, bucket` and the data is sorted by `_tsid`, so the sub-results are basically
            // disjoint between shards/indices (though not between segments); hence, node-reduce doesn't merge/compact them much,
            // and the little it does merge isn't worth its cost, so it's more efficient to disable it.
            case TimeSeriesAggregateExec ignored -> SimplePlanReduction.NO_REDUCTION;
            case MetricsInfoExec ignored -> SimplePlanReduction.NO_REDUCTION;
            case TsInfoExec ignored -> SimplePlanReduction.NO_REDUCTION;
            case IntoExec ignored -> SimplePlanReduction.NO_REDUCTION;
            case AggregateExec aggExec -> getPhysicalPlanReduction(estimatedRowSize, aggExec.withMode(AggregatorMode.INTERMEDIATE));
            case PhysicalPlan p -> getPhysicalPlanReduction(estimatedRowSize, p);
        };
    }

    private static ReducedPlan getPhysicalPlanReduction(int estimatedRowSize, PhysicalPlan plan) {
        return new ReducedPlan(EstimatesRowSize.estimateRowSize(estimatedRowSize, plan));
    }

    public static void forEachRelation(PhysicalPlan plan, Consumer<EsRelation> action) {
        plan.forEachDown(FragmentExec.class, f -> f.fragment().forEachDown(EsRelation.class, r -> {
            if (r.indexMode() != IndexMode.LOOKUP) {
                action.accept(r);
            }
        }));
    }

    /**
     * The slices the data-node plan reads from its indices, or none when its relations do not agree on them: the shards of
     * a plan are resolved together. Subqueries are not concerned: each one runs as a plan of its own, with its own slices.
     */
    public static SliceSelection sliceSelection(PhysicalPlan plan) {
        Set<SliceSelection> slices = new HashSet<>();
        forEachRelation(plan, relation -> slices.add(relation.slices()));
        return slices.size() == 1 ? slices.iterator().next() : SliceSelection.UNSPECIFIED;
    }

    /**
     * Result of local plan optimization containing both physical and logical plans.
     */
    public record LocalPlanResult(
        PhysicalPlan physicalPlan,
        String logicalPlanString,
        @Nullable String logicalPlanJson,
        boolean approximationApplied
    ) {}

    public static LocalPlanResult localPlanWithLogical(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        List<SearchExecutionContext> searchContexts,
        Configuration configuration,
        FoldContext foldCtx,
        PhysicalPlan plan,
        PlanTimeProfile planTimeProfile
    ) {
        return localPlanWithLogical(
            plannerSettings,
            flags,
            configuration,
            foldCtx,
            plan,
            SearchContextStats.from(searchContexts),
            planTimeProfile
        );
    }

    public static LocalPlanResult localPlanWithLogical(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        Configuration configuration,
        FoldContext foldCtx,
        PhysicalPlan plan,
        SearchStats searchStats,
        PlanTimeProfile planTimeProfile
    ) {
        final var logicalOptimizer = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(configuration, foldCtx, searchStats, flags)
        );
        var physicalOptimizer = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(plannerSettings, flags, configuration, foldCtx, searchStats)
        );

        return localPlanWithLogical(plan, logicalOptimizer, physicalOptimizer, planTimeProfile, configuration.profile());
    }

    public static LocalPlanResult localPlanWithLogical(
        PhysicalPlan plan,
        LocalLogicalPlanOptimizer logicalOptimizer,
        LocalPhysicalPlanOptimizer physicalOptimizer,
        PlanTimeProfile planTimeProfile
    ) {
        return localPlanWithLogical(plan, logicalOptimizer, physicalOptimizer, planTimeProfile, false);
    }

    public static LocalPlanResult localPlanWithLogical(
        PhysicalPlan plan,
        LocalLogicalPlanOptimizer logicalOptimizer,
        LocalPhysicalPlanOptimizer physicalOptimizer,
        PlanTimeProfile planTimeProfile,
        boolean capturePlanJson
    ) {
        var logicalPlanString = new Holder<String>(null);
        var logicalPlanJson = new Holder<String>(null);
        PhysicalPlan resultPlan = localPlan(plan, logicalOptimizer, physicalOptimizer, planTimeProfile, optimizedFragment -> {
            logicalPlanString.set(optimizedFragment.toString());
            if (capturePlanJson) {
                logicalPlanJson.set(PlanJsonLog.toJsonOrNull(optimizedFragment));
            }
        });
        return new LocalPlanResult(resultPlan, logicalPlanString.get(), logicalPlanJson.get(), physicalOptimizer.approximationApplied());
    }

    /**
     * Computes the hoisted calls of a node-reduce plan in the loading of the fields they read, which the plan loads by {@code _doc}.
     * {@code searchStats} must describe every shard whose rows the plan can receive, and {@code estimatedRowSize} is the one of the
     * data driver plan. Returns {@code plan} when it holds no such call.
     */
    public static PhysicalPlan pushToFieldLoading(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        Configuration configuration,
        FoldContext foldCtx,
        PhysicalPlan plan,
        int estimatedRowSize,
        SearchStats searchStats
    ) {
        if (plan.anyMatch(
            p -> p instanceof EvalExec && p.expressions().stream().anyMatch(e -> e.anyMatch(EvaluatedOnDataNodes.class::isInstance))
        ) == false) {
            return plan;
        }
        var context = new LocalPhysicalOptimizerContext(plannerSettings, flags, configuration, foldCtx, searchStats);
        PhysicalPlan withoutExtraction = plan.transformUp(FieldExtractExec.class, FieldExtractExec::child);
        PhysicalPlan pushed = new PushExpressionsToFieldLoad(true).apply(withoutExtraction, context);
        return EstimatesRowSize.estimateRowSize(estimatedRowSize, new InsertFieldExtraction().apply(pushed, context));
    }

    public static PhysicalPlan localPlan(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        List<SearchExecutionContext> searchContexts,
        Configuration configuration,
        FoldContext foldCtx,
        PhysicalPlan plan,
        PlanTimeProfile planTimeProfile
    ) {
        return localPlan(plannerSettings, flags, configuration, foldCtx, plan, SearchContextStats.from(searchContexts), planTimeProfile);
    }

    public static PhysicalPlan localPlan(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        Configuration configuration,
        FoldContext foldCtx,
        PhysicalPlan plan,
        SearchStats searchStats,
        PlanTimeProfile planTimeProfile
    ) {
        final var logicalOptimizer = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(configuration, foldCtx, searchStats, flags)
        );
        var physicalOptimizer = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(plannerSettings, flags, configuration, foldCtx, searchStats)
        );

        return localPlan(plan, logicalOptimizer, physicalOptimizer, planTimeProfile);
    }

    public static PhysicalPlan localPlan(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        Configuration configuration,
        FoldContext foldCtx,
        PhysicalPlan plan,
        SearchStats searchStats,
        FormatReaderRegistry formatReaderRegistry,
        PlanTimeProfile planTimeProfile
    ) {
        return localPlan(
            plannerSettings,
            flags,
            configuration,
            foldCtx,
            plan,
            searchStats,
            formatReaderRegistry,
            List.of(),
            planTimeProfile,
            false
        );
    }

    /**
     * Runs local logical/physical optimization with external splits injected before the physical optimizer.
     * The node-assigned split list is stamped onto every {@link ExternalSourceExec} in the fragment so
     * rules like {@code PushStatsToExternalSource} see this worker's splits, not a coordinator listing.
     */
    public static PhysicalPlan localPlan(
        PlannerSettings plannerSettings,
        EsqlFlags flags,
        Configuration configuration,
        FoldContext foldCtx,
        PhysicalPlan plan,
        SearchStats searchStats,
        FormatReaderRegistry formatReaderRegistry,
        List<? extends ExternalSplit> externalSplits,
        PlanTimeProfile planTimeProfile,
        boolean hasDynamicSplitSource
    ) {
        final var logicalOptimizer = new LocalLogicalPlanOptimizer(
            new LocalLogicalOptimizerContext(configuration, foldCtx, searchStats, flags)
        );
        var physicalOptimizer = new LocalPhysicalPlanOptimizer(
            new LocalPhysicalOptimizerContext(
                plannerSettings,
                flags,
                configuration,
                foldCtx,
                searchStats,
                new ExternalOptimizerContext(formatReaderRegistry, hasDynamicSplitSource)
            )
        );

        return localPlan(plan, logicalOptimizer, physicalOptimizer, externalSplits, planTimeProfile, null);
    }

    /**
     * Stamps the request {@code esFilter} onto every {@link FragmentExec} so it is pushed into the Lucene scan — except fragments
     * under a view branch, whose filter {@code ViewRequestFilterRewriter} has already installed as a logical {@code Filter} above
     * the view's output. When {@code minimumVersion} is too old for that rewrite to have run
     * ({@link ViewRequestFilterRewriter#supportsRewrite}), view-branch fragments are stamped like any other so the filter is not
     * lost; see the rewriter's class javadoc for why that fallback is only approximately right.
     */
    public static PhysicalPlan integrateEsFilterIntoFragment(
        PhysicalPlan plan,
        @Nullable QueryBuilder esFilter,
        TransportVersion minimumVersion
    ) {
        if (esFilter == null) {
            return plan;
        }
        boolean viewBranchesFilteredAtOutput = ViewRequestFilterRewriter.supportsRewrite(minimumVersion);
        return plan.transformUp(FragmentExec.class, f -> {
            // View-branch fragments must not receive the Lucene esFilter: the request filter has already been applied
            // as a logical Filter above the view's output boundary (by ViewRequestFilterRewriter). Pushing the raw DSL
            // filter into the Lucene scan would apply it before any aggregation or field computation the view performs,
            // returning wrong results for fields that exist only as computed values (EVAL, STATS, RENAME, etc.).
            if (f.isFromViewBranch() && viewBranchesFilteredAtOutput) {
                return f;
            }
            var fragmentFilter = f.esFilter();
            // TODO: have an ESFilter and push down to EsQueryExec / EsSource
            // This is an ugly hack to push the filter parameter to Lucene
            // TODO: filter integration testing
            var filter = fragmentFilter != null ? boolQuery().filter(fragmentFilter).must(esFilter) : esFilter;
            LOGGER.debug("Fold filter {} to EsQueryExec", filter);
            return f.withFilter(filter);
        });
    }

    public static PhysicalPlan localPlan(
        PhysicalPlan plan,
        LocalLogicalPlanOptimizer logicalOptimizer,
        LocalPhysicalPlanOptimizer physicalOptimizer,
        PlanTimeProfile planTimeProfile
    ) {
        return localPlan(plan, logicalOptimizer, physicalOptimizer, List.of(), planTimeProfile, null);
    }

    public static PhysicalPlan localPlan(
        PhysicalPlan plan,
        LocalLogicalPlanOptimizer logicalOptimizer,
        LocalPhysicalPlanOptimizer physicalOptimizer,
        List<? extends ExternalSplit> externalSplits,
        PlanTimeProfile planTimeProfile
    ) {
        return localPlan(plan, logicalOptimizer, physicalOptimizer, externalSplits, planTimeProfile, null);
    }

    public static PhysicalPlan localPlan(
        PhysicalPlan plan,
        LocalLogicalPlanOptimizer logicalOptimizer,
        LocalPhysicalPlanOptimizer physicalOptimizer,
        PlanTimeProfile planTimeProfile,
        @Nullable Consumer<LogicalPlan> onLogicalPlanOptimized
    ) {
        return localPlan(plan, logicalOptimizer, physicalOptimizer, List.of(), planTimeProfile, onLogicalPlanOptimized);
    }

    public static PhysicalPlan localPlan(
        PhysicalPlan plan,
        LocalLogicalPlanOptimizer logicalOptimizer,
        LocalPhysicalPlanOptimizer physicalOptimizer,
        List<? extends ExternalSplit> externalSplits,
        PlanTimeProfile planTimeProfile,
        @Nullable Consumer<LogicalPlan> onLogicalPlanOptimized
    ) {
        var isCoordPlan = new Holder<>(Boolean.TRUE);
        Set<PhysicalPlan> lookupJoinExecRightChildren = plan.collect(LookupJoinExec.class::isInstance)
            .stream()
            .map(x -> ((LookupJoinExec) x).right())
            .collect(Collectors.toSet());

        PhysicalPlan localPhysicalPlan = plan.transformUp(FragmentExec.class, f -> {
            if (lookupJoinExecRightChildren.contains(f)) {
                // Do not optimize the right child of a lookup join exec
                // The data node does not have the right stats to perform the optimization because the stats are on the lookup node
                // Also we only ship logical plans across the network, so the plan needs to remain logical
                return f;
            }
            isCoordPlan.set(Boolean.FALSE);

            // Logical optimization
            boolean profilingEnabled = planTimeProfile != null;
            long logicalStartNanos = profilingEnabled ? System.nanoTime() : 0;
            LogicalPlan optimizedFragment = logicalOptimizer.localOptimize(f.fragment());
            if (onLogicalPlanOptimized != null) {
                onLogicalPlanOptimized.accept(optimizedFragment);
            }
            PhysicalPlan physicalFragment = LocalMapper.INSTANCE.map(optimizedFragment);
            if (profilingEnabled) {
                planTimeProfile.addLogicalOptimizationPlanTime(System.nanoTime() - logicalStartNanos);
            }
            QueryBuilder filter = f.esFilter();
            if (filter != null) {
                physicalFragment = physicalFragment.transformUp(
                    EsSourceExec.class,
                    query -> new EsSourceExec(
                        Source.EMPTY,
                        query.indexPattern(),
                        query.indexMode(),
                        query.output(),
                        filter,
                        query.pruningConditionsHolder()
                    )
                );
            }

            ListingContinuation fragmentContinuation = listingContinuationFrom(f.fragment());
            // Split inject stays gated on a non-empty assignment. Continuation inject is independent:
            // an empty first page must not strip the resume {@code ExternalRelation.toPhysicalExec} copied,
            // and if mapping dropped it this restamps the one continuation the fragment still holds.
            physicalFragment = physicalFragment.transformUp(ExternalSourceExec.class, exec -> {
                ExternalSourceExec next = exec;
                if (externalSplits.isEmpty() == false) {
                    @SuppressWarnings("unchecked")
                    List<ExternalSplit> typedSplits = (List<ExternalSplit>) externalSplits;
                    // Always the node-assigned list. Filling only empty execs would keep a coordinator
                    // listing copied onto every worker, and INITIAL COUNT(*) would fold the full set
                    // on each data node (#161409).
                    next = next.withSplits(typedSplits);
                }
                if (next.listingContinuation() == null && fragmentContinuation != null) {
                    next = next.withListingContinuation(fragmentContinuation);
                }
                return next;
            });

            // Physical optimization
            long physicalStartNanos = profilingEnabled ? System.nanoTime() : 0;
            var localOptimized = physicalOptimizer.localOptimize(physicalFragment);
            if (profilingEnabled) {
                planTimeProfile.addPhysicalOptimizationPlanTime(System.nanoTime() - physicalStartNanos);
            }

            return EstimatesRowSize.estimateRowSize(f.estimatedRowSize(), localOptimized);
        });

        PhysicalPlan resultPlan = isCoordPlan.get() ? plan : localPhysicalPlan;
        return resultPlan;
    }

    /**
     * The listing resume a fragment still holds, if there is exactly one. Two continuations in one
     * fragment cannot be stamped onto every exec; each {@link ExternalRelation#toPhysicalExec()}
     * already copies its own.
     */
    @Nullable
    private static ListingContinuation listingContinuationFrom(LogicalPlan fragment) {
        ListingContinuation[] found = { null };
        int[] count = { 0 };
        fragment.forEachDown(ExternalRelation.class, relation -> {
            if (relation.listingContinuation() != null) {
                found[0] = relation.listingContinuation();
                count[0]++;
            }
        });
        return count[0] == 1 ? found[0] : null;
    }

    /**
     * Extracts a filter that can be used to skip unmatched shards on the coordinator.
     */
    public static QueryBuilder canMatchFilter(
        EsqlFlags flags,
        Configuration configuration,
        TransportVersion minTransportVersion,
        PhysicalPlan plan
    ) {
        return detectFilter(flags, configuration, minTransportVersion, plan, CoordinatorRewriteContext.SUPPORTED_FIELDS::contains);
    }

    /**
     * Note that since this filter does not have access to SearchStats, it cannot detect if the field is a text field with a delegate.
     * We currently only use this filter for the @timestamp field, which is always a date field. Any tests that wish to use this should
     * take care to not use it with TEXT fields.
     */
    static QueryBuilder detectFilter(
        EsqlFlags flags,
        Configuration configuration,
        TransportVersion minTransportVersion,
        PhysicalPlan plan,
        Predicate<String> fieldName
    ) {
        // first position is the REST filter, the second the query filter
        final List<QueryBuilder> requestFilters = new ArrayList<>();
        final LucenePushdownPredicates ctx = LucenePushdownPredicates.forCanMatch(minTransportVersion, flags);
        plan.forEachDown(FragmentExec.class, fe -> {
            if (fe.esFilter() != null && fe.esFilter().supportsVersion(minTransportVersion)) {
                requestFilters.add(fe.esFilter());
            }
            // detect filter inside the query
            fe.fragment().forEachUp(Filter.class, f -> {
                QueryBuilder builder = relationFilter(f, ctx, fieldName, configuration);
                if (builder != null) {
                    requestFilters.add(builder);
                }
            });
        });

        return Queries.combine(FILTER, requestFilters);
    }

    /**
     * The part of {@code f} a coordinator can skip shards with, when {@code f} filters a relation, or {@code null}.
     */
    @Nullable
    private static QueryBuilder relationFilter(
        Filter f,
        LucenePushdownPredicates ctx,
        Predicate<String> fieldName,
        Configuration configuration
    ) {
        // the only filter that can be pushed down is that on top of the relation
        // reuses the logic from LocalPhysicalPlanOptimizer#PushFiltersToSource
        // but get executed on the logical plan
        if (f.child() instanceof EsRelation == false) {
            return null;
        }
        List<Expression> matches = new ArrayList<>();
        // look only at expressions that contain literals and the target field
        for (var exp : Predicates.splitAnd(f.condition())) {
            var refsBuilder = AttributeSet.builder().addAll(exp.references());
            // remove literals or attributes that match by name
            boolean matchesField = refsBuilder.removeIf(e -> fieldName.test(e.name()));
            // the expression only contains the target reference
            // and the expression is pushable (functions can be fully translated)
            if (matchesField && refsBuilder.isEmpty() && translatable(exp, ctx).finish() == TranslationAware.FinishedTranslatable.YES) {
                matches.add(exp);
            }
        }
        if (matches.isEmpty()) {
            return null;
        }
        Query qlQuery = TRANSLATOR_HANDLER.asQuery(ctx, Predicates.combineAnd(matches));
        QueryBuilder builder = qlQuery.toQueryBuilder();
        if (qlQuery.containsPlan()) {
            builder = new PlanStreamWrapperQueryBuilder(configuration, builder);
        }
        return builder;
    }

    /**
     * The filter the snapshot of {@code plan} skips shards with: the request filter, and the filter on top of each relation, limited
     * to its indices. The request filter is left out when it applies to a view's output, see {@link #integrateEsFilterIntoFragment}.
     */
    @Nullable
    public static QueryBuilder snapshotFilter(
        EsqlFlags flags,
        Configuration configuration,
        TransportVersion minTransportVersion,
        LogicalPlan plan,
        @Nullable QueryBuilder requestFilter
    ) {
        LucenePushdownPredicates ctx = LucenePushdownPredicates.forCanMatch(minTransportVersion, flags);
        Map<EsRelation, QueryBuilder> filters = new IdentityHashMap<>();
        plan.forEachDown(Filter.class, f -> {
            QueryBuilder builder = relationFilter(f, ctx, CoordinatorRewriteContext.SUPPORTED_FIELDS::contains, configuration);
            if (builder != null) {
                filters.put((EsRelation) f.child(), builder);
            }
        });
        BoolQueryBuilder relations = QueryBuilders.boolQuery().minimumShouldMatch(1);
        for (EsRelation relation : snapshotRelations(plan)) {
            QueryBuilder relationFilter = filters.get(relation);
            QueryBuilder indices = QueryBuilders.termsQuery(IndexFieldMapper.NAME, qualifiedIndices(relation));
            relations.should(relationFilter == null ? indices : QueryBuilders.boolQuery().filter(indices).filter(relationFilter));
        }
        boolean viewBranches = plan.anyMatch(
            p -> p instanceof BranchPlan branch && IntStream.range(0, branch.children().size()).anyMatch(branch::isViewBranch)
        );
        QueryBuilder indexFilter = viewBranches && ViewRequestFilterRewriter.supportsRewrite(minTransportVersion) ? null : requestFilter;
        return Queries.combine(FILTER, Arrays.asList(indexFilter, relations));
    }

    /**
     * The relations a snapshot of {@code plan} covers: those read through data node requests.
     */
    public static List<EsRelation> snapshotRelations(LogicalPlan plan) {
        List<EsRelation> relations = new ArrayList<>();
        plan.forEachDown(EsRelation.class, relation -> {
            if (relation.indexMode() != IndexMode.LOOKUP && relation.concreteIndices().isEmpty() == false) {
                relations.add(relation);
            }
        });
        return relations;
    }

    /**
     * The concrete indices of {@code relation}, qualified by their cluster.
     */
    public static Set<String> qualifiedIndices(EsRelation relation) {
        Set<String> indices = new TreeSet<>();
        relation.concreteIndices().forEach((cluster, names) -> {
            for (String name : names) {
                indices.add(RemoteClusterAware.buildRemoteIndexName(cluster.isEmpty() ? null : cluster, name));
            }
        });
        return indices;
    }

    /**
     * Map QL's {@link DataType} to the compute engine's {@link ElementType}, for sortable types only.
     * This specifically excludes spatial data types, which are not themselves sortable.
     */
    public static ElementType toSortableElementType(DataType dataType) {
        if (DataType.isSpatialOrGrid(dataType)) {
            return ElementType.UNKNOWN;
        }
        return toElementType(dataType);
    }

    /**
     * Map QL's {@link DataType} to the compute engine's {@link ElementType}.
     */
    public static ElementType toElementType(DataType dataType) {
        return toElementType(dataType, NONE);
    }

    /**
     * Map QL's {@link DataType} to the compute engine's {@link ElementType}.
     * Under some situations, the same data type might be extracted into a different element type.
     * For example, spatial types can be extracted into doc-values under specific conditions, otherwise they extract as BytesRef.
     */
    public static ElementType toElementType(DataType dataType, MappedFieldType.FieldExtractPreference fieldExtractPreference) {

        return switch (dataType) {
            case LONG, DATETIME, DATE_NANOS, UNSIGNED_LONG, COUNTER_LONG, GEOHASH, GEOTILE, GEOHEX -> ElementType.LONG;
            case INTEGER, COUNTER_INTEGER -> ElementType.INT;
            case DOUBLE, COUNTER_DOUBLE -> ElementType.DOUBLE;
            // unsupported fields are passed through as a BytesRef
            case KEYWORD, TEXT, IP, SOURCE, VERSION, HISTOGRAM, UNSUPPORTED, FLATTENED -> ElementType.BYTES_REF;
            case NULL -> ElementType.NULL;
            case BOOLEAN -> ElementType.BOOLEAN;
            case DOC_DATA_TYPE -> ElementType.DOC;
            case TSID_DATA_TYPE, TIME_SERIES_METADATA_DATA_TYPE -> ElementType.BYTES_REF;
            case NESTED -> ElementType.NULL;
            case GEO_POINT, CARTESIAN_POINT -> fieldExtractPreference == DOC_VALUES ? ElementType.LONG : ElementType.BYTES_REF;
            case GEO_SHAPE, CARTESIAN_SHAPE -> switch (fieldExtractPreference) {
                case EXTRACT_SPATIAL_BOUNDS -> ElementType.INT;
                case EXTRACT_SPATIAL_CENTROID, EXTRACT_SPATIAL_BOUNDS_AND_CENTROID -> ElementType.DOUBLE;
                default -> ElementType.BYTES_REF;
            };
            case PARTIAL_AGG -> ElementType.COMPOSITE;
            case AGGREGATE_METRIC_DOUBLE -> ElementType.AGGREGATE_METRIC_DOUBLE;
            case EXPONENTIAL_HISTOGRAM -> ElementType.EXPONENTIAL_HISTOGRAM;
            case TDIGEST -> ElementType.TDIGEST;
            case DENSE_VECTOR -> ElementType.FLOAT;
            case DATE_RANGE -> ElementType.LONG_RANGE;
            case DOUBLE_RANGE -> ElementType.DOUBLE_RANGE;
            case SHORT, BYTE, DATE_PERIOD, TIME_DURATION, OBJECT, FLOAT, HALF_FLOAT, SCALED_FLOAT -> throw EsqlIllegalArgumentException
                .illegalDataType(dataType);
        };
    }

    /**
     * A non-breaking block factory used to create small pages during the planning
     * TODO: Remove this
     */
    @Deprecated(forRemoval = true)
    public static final BlockFactory NON_BREAKING_BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(new NoopCircuitBreaker("none"))
        .build();

    public static boolean usesScoring(QueryPlan<?> plan) {
        return plan.output().stream().anyMatch(MetadataAttribute::isScoreAttribute);
    }

    /**
     * Checks that the input rows of the plan have been reduced by LIMIT.
     * In the case where non-unary plans are used, such as {@link org.elasticsearch.xpack.esql.plan.logical.MergePlan},
     * we check that the rows from each branch are reduced by LIMIT. The subquery of an {@link IndependentSubqueryJoin} is not
     * such a branch: the rows come from its left side, and a LIMIT in the subquery only limits the subquery.
     */
    public static boolean hasLimitedInput(LogicalPlan plan) {
        while (true) {
            switch (plan) {
                case Limit ignored -> {
                    return true;
                }
                case UnaryPlan unaryPlan -> plan = unaryPlan.child();
                case LookupJoin lookupJoin -> plan = lookupJoin.left();
                case IndependentSubqueryJoin subqueryJoin -> plan = subqueryJoin.left();
                case Row ignored -> {
                    return true;
                }
                case LeafPlan ignored -> {
                    return false;
                }
                default -> {
                    return plan.children().stream().allMatch(PlannerUtils::hasLimitedInput);
                }
            }
        }
    }

    /**
     * The fields {@code plan} reads that some shards may not map. Each shard resolves them to what it holds (see
     * {@link EsqlSearchExecutionContext}).
     */
    public static Set<String> unmappedFieldNames(PhysicalPlan plan) {
        Set<String> names = new HashSet<>();
        Consumer<QueryPlan<?>> collect = p -> {
            p.forEachExpressionDown(FieldAttribute.class, fa -> collectUnmappedFieldName(fa, names));
            for (Attribute attribute : p.output()) {
                if (attribute instanceof FieldAttribute fa) {
                    collectUnmappedFieldName(fa, names);
                }
            }
        };
        plan.forEachDown(p -> {
            collect.accept(p);
            if (p instanceof FragmentExec fragment) {
                fragment.fragment().forEachDown(collect::accept);
            }
        });
        return names;
    }

    /**
     * Adds to {@code names} the fields {@code fa} reads that some shards may not map: the field itself, or those its union type reads
     * where an index does not map it.
     */
    public static void collectUnmappedFieldName(FieldAttribute fa, Set<String> names) {
        if (fa.field() instanceof PotentiallyUnmappedKeywordEsField) {
            names.add(fa.fieldName().string());
        } else if (fa.field() instanceof UnionTypeEsField unionTypes && unionTypes.getUnmappedConversionExpression() != null) {
            // The conversion reads the field where an index does not map it
            unionTypes.getUnmappedConversionExpression().forEachDown(FieldAttribute.class, inner -> names.add(inner.fieldName().string()));
        }
    }
}
