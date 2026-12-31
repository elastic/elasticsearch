/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.elasticsearch.compute.aggregation.Aggregator;
import org.elasticsearch.compute.aggregation.AggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.AggregatorMode;
import org.elasticsearch.compute.aggregation.AllLastBytesRefByLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.FilteredAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.FusedLastBytesRefByLongAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.GroupingAggregator;
import org.elasticsearch.compute.aggregation.WindowAggregatorFunctionSupplier;
import org.elasticsearch.compute.aggregation.blockhash.BlockHash;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.operator.AggregationOperator;
import org.elasticsearch.compute.operator.HashAggregationOperator;
import org.elasticsearch.compute.operator.Operator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.analysis.AnalysisRegistry;
import org.elasticsearch.xpack.esql.EsqlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.InvalidArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.evaluator.EvalMapper;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountApproximate;
import org.elasticsearch.xpack.esql.expression.function.aggregate.First;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Last;
import org.elasticsearch.xpack.esql.expression.function.aggregate.ToPartial;
import org.elasticsearch.xpack.esql.expression.function.grouping.Categorize;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.InsertPartialWindowAggregates;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.ExternalSourceAggregatePushdown;
import org.elasticsearch.xpack.esql.plan.physical.AggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FieldExtractExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;
import org.elasticsearch.xpack.esql.plan.physical.ReadDimsExec;
import org.elasticsearch.xpack.esql.plan.physical.TimeSeriesAggregateExec;
import org.elasticsearch.xpack.esql.plan.physical.TopNExec;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner.LocalExecutionPlannerContext;
import org.elasticsearch.xpack.esql.planner.LocalExecutionPlanner.PhysicalOperation;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.Consumer;
import java.util.stream.Stream;

public abstract class AbstractPhysicalOperationProviders {

    private final FoldContext foldContext;
    private final AnalysisRegistry analysisRegistry;

    AbstractPhysicalOperationProviders(FoldContext foldContext, AnalysisRegistry analysisRegistry) {
        this.foldContext = foldContext;
        this.analysisRegistry = analysisRegistry;
    }

    public abstract PhysicalOperation sourcePhysicalOperation(EsQueryExec esQuery, LocalExecutionPlannerContext context);

    public abstract PhysicalOperation fieldExtractPhysicalOperation(
        FieldExtractExec fieldExtractExec,
        PhysicalOperation source,
        LocalExecutionPlannerContext context
    );

    public abstract PhysicalOperation readDimsPhysicalOperation(
        ReadDimsExec readDimsExec,
        PhysicalOperation source,
        LocalExecutionPlannerContext context
    );

    public AnalysisRegistry analysisRegistry() {
        return analysisRegistry;
    }

    public final PhysicalOperation groupingPhysicalOperation(
        AggregateExec aggregateExec,
        PhysicalOperation source,
        HashAggregationOperator.ParallelConfig parallelConfig,
        boolean allowPartitionedOutput,
        LocalExecutionPlannerContext context
    ) {
        // The layout this operation will produce.
        Layout.Builder layout = new Layout.Builder();
        AggregatorMode aggregatorMode = aggregateExec.getMode();
        var aggregates = aggregateExec.aggregates();

        var sourceLayout = source.layout;

        if (aggregateExec.groupings().isEmpty()) {
            // not grouping
            List<Aggregator.Factory> aggregatorFactories = new ArrayList<>();

            layout.append(aggregateExec.output());

            // create the agg factories
            List<AggFunctionSupplierContext> supplierContexts = new ArrayList<>();
            aggregatesToFactory(
                aggregateExec,
                aggregates,
                aggregatorMode,
                sourceLayout,
                false, // non-grouping
                supplierContexts::add,
                context
            );
            for (AggFunctionSupplierContext s : supplierContexts) {
                aggregatorFactories.add(s.supplier.aggregatorFactory(s.mode, s.channels));
            }

            if (aggregatorFactories.isEmpty() == false) {
                Layout builtLayout = layout.build();
                assert expectedOutputChannels(0, supplierContexts, aggregatorMode, false) == builtLayout.numberOfChannels()
                    : "aggregation layout channels ["
                        + builtLayout.numberOfChannels()
                        + "] do not match operator output ["
                        + expectedOutputChannels(0, supplierContexts, aggregatorMode, false)
                        + "]";
                return source.with(new AggregationOperator.AggregationOperatorFactory(aggregatorFactories, aggregatorMode), builtLayout);
            }
        } else {
            // grouping
            final Operator.OperatorFactory operatorFactory;
            List<GroupingAggregator.Factory> aggregatorFactories = new ArrayList<>();
            List<GroupSpec> groupSpecs = new ArrayList<>(aggregateExec.groupings().size());
            // Look once for a transient Top-N grouping hint pushed onto an ExternalSourceExec by
            // PushTopNIntoExternalSource. The hint may cover one or more grouping keys.
            BlockHash.TopNDef pushedTopN = extractPushedTopN(aggregateExec.child());
            for (Expression group : aggregateExec.groupings()) {
                Attribute groupAttribute = Expressions.attribute(group);
                // In case of `... BY groupAttribute = CATEGORIZE(sourceGroupAttribute)` the actual source attribute is different.
                Attribute sourceGroupAttribute = (aggregatorMode.isInputPartial() == false
                    && group instanceof Alias as
                    && as.child() instanceof Categorize categorize) ? Expressions.attribute(categorize.field()) : groupAttribute;
                if (sourceGroupAttribute == null) {
                    throw new EsqlIllegalArgumentException("Unexpected non-named expression[{}] as grouping in [{}]", group, aggregateExec);
                }
                Layout.ChannelSet groupAttributeLayout = new Layout.ChannelSet(new HashSet<>(), sourceGroupAttribute.dataType());
                groupAttributeLayout.nameIds()
                    .add(group instanceof Alias as && as.child() instanceof Categorize ? groupAttribute.id() : sourceGroupAttribute.id());

                /*
                 * Check for aliasing in aggregates which occurs in two cases (due to combining project + stats):
                 *  - before stats (keep x = a | stats by x) which requires the partial input to use a's channel
                 *  - after  stats (stats by a | keep x = a) which causes the output layout to refer to the follow-up alias
                 */
                // TODO: This is likely required only for pre-8.14 node compatibility; confirm and remove if possible.
                // Since https://github.com/elastic/elasticsearch/pull/104958, it shouldn't be possible to have aliases in the aggregates
                // which the groupings refer to. Except for `BY CATEGORIZE(field)`, which remains as alias in the grouping, all aliases
                // should've become EVALs before or after the STATS.
                for (NamedExpression agg : aggregates) {
                    if (agg instanceof Alias a) {
                        if (a.child() instanceof Attribute attr) {
                            if (sourceGroupAttribute.id().equals(attr.id())) {
                                groupAttributeLayout.nameIds().add(a.id());
                                // TODO: investigate whether a break could be used since it shouldn't be possible to have multiple
                                // attributes pointing to the same attribute
                            }
                            // partial mode only
                            // check if there's any alias used in grouping - no need for the final reduction since the intermediate data
                            // is in the output form
                            // if the group points to an alias declared in the aggregate, use the alias child as source
                            else if (aggregatorMode.isOutputPartial()) {
                                if (sourceGroupAttribute.semanticEquals(a.toAttribute())) {
                                    sourceGroupAttribute = attr;
                                    break;
                                }
                            }
                        }
                    }
                }
                layout.append(groupAttributeLayout);
                Layout.ChannelAndType groupInput = source.layout.get(sourceGroupAttribute.id());
                groupSpecs.add(new GroupSpec(groupInput == null ? null : groupInput.channel(), sourceGroupAttribute, group, pushedTopN));
            }

            if (aggregatorMode.isOutputPartial()) {
                List<Attribute> output = aggregateExec.output();
                for (int i = aggregateExec.groupings().size(); i < output.size(); i++) {
                    layout.append(output.get(i));
                }
            } else {
                for (var agg : aggregates) {
                    if (Alias.unwrap(agg) instanceof AggregateFunction) {
                        layout.append(agg);
                    }
                }
            }
            // create the agg factories
            List<AggFunctionSupplierContext> supplierContexts = new ArrayList<>();
            aggregatesToFactory(
                aggregateExec,
                aggregates,
                aggregatorMode,
                sourceLayout,
                true, // grouping
                supplierContexts::add,
                context
            );
            if (aggregatorMode == AggregatorMode.INITIAL && aggregateExec instanceof TimeSeriesAggregateExec == false) {
                supplierContexts = fuseLastAggregations(supplierContexts);
            }
            for (AggFunctionSupplierContext s : supplierContexts) {
                aggregatorFactories.add(s.supplier.groupingAggregatorFactory(s.mode, s.channels));
            }
            int maxPageSize = context.pageSize(aggregateExec, aggregateExec.estimatedRowSize());
            int aggregationBatchSize = maxPageSize; // TODO pick a more sensible number
            // time-series aggregation
            if (aggregateExec instanceof TimeSeriesAggregateExec ts) {
                operatorFactory = timeSeriesAggregatorOperatorFactory(
                    ts,
                    aggregatorMode,
                    aggregatorFactories,
                    groupSpecs.stream().map(GroupSpec::toHashGroupSpec).toList(),
                    context,
                    aggregationBatchSize,
                    parallelConfig
                );
            } else {
                QueryPragmas pragmas = context.queryPragmas();
                var builder = new HashAggregationOperator.Builder().groups(groupSpecs.stream().map(GroupSpec::toHashGroupSpec).toList())
                    .mode(aggregatorMode)
                    .aggregators(aggregatorFactories)
                    .partialEmit(
                        pragmas.partialAggregationEmitKeysThreshold(context.plannerSettings().partialEmitKeysThreshold()),
                        pragmas.partialAggregationEmitUniquenessThreshold(context.plannerSettings().partialEmitUniquenessThreshold())
                    )
                    .maxPageSize(maxPageSize)
                    .aggregationBatchSize(aggregationBatchSize)
                    .parallelConfig(parallelConfig)
                    .analysisRegistry(analysisRegistry)
                    .allowPartitionedOutput(allowPartitionedOutput)
                    .runCombineEnabled(
                        pragmas.aggregationBlockHashRunCombineEnabled(context.plannerSettings().aggregationBlockHashRunCombineEnabled())
                    );
                HashAggregationOperator.TopAggregation topAggregation = extractTopAggregation(aggregateExec, aggregatorFactories, context);
                if (topAggregation != null) {
                    builder.topAggregation(topAggregation);
                }
                operatorFactory = builder.build();
            }
            Layout builtLayout = layout.build();
            assert expectedOutputChannels(groupSpecs.size(), supplierContexts, aggregatorMode, true) == builtLayout.numberOfChannels()
                : "aggregation layout channels ["
                    + builtLayout.numberOfChannels()
                    + "] do not match operator output ["
                    + expectedOutputChannels(groupSpecs.size(), supplierContexts, aggregatorMode, true)
                    + "]";
            return source.with(operatorFactory, builtLayout);
        }
        throw new EsqlIllegalArgumentException("no operator factory");
    }

    private static int expectedOutputChannels(
        int groupingCount,
        List<AggFunctionSupplierContext> supplierContexts,
        AggregatorMode mode,
        boolean grouping
    ) {
        if (mode.isOutputPartial() == false) {
            return groupingCount + supplierContexts.size();
        }
        int channels = groupingCount;
        for (AggFunctionSupplierContext s : supplierContexts) {
            channels += (grouping ? s.supplier.groupingIntermediateStateDesc() : s.supplier.nonGroupingIntermediateStateDesc()).size();
        }
        return channels;
    }

    /***
     * Creates a standard layout for intermediate aggregations, typically used across exchanges.
     * Puts the group first, followed by each aggregation.
     * <p>
     *     It's similar to the code above (groupingPhysicalOperation) but ignores the factory creation.
     * </p>
     */
    public static List<Attribute> intermediateAttributes(List<? extends NamedExpression> aggregates, List<? extends Expression> groupings) {
        // TODO: This should take CATEGORIZE into account:
        // it currently works because the CATEGORIZE intermediate state is just 1 block with the same type as the function return,
        // so the attribute generated here is the expected one

        List<Attribute> attrs = new ArrayList<>();

        // no groups
        if (groupings.isEmpty()) {
            attrs = Expressions.asAttributes(AggregateMapper.mapNonGrouping(aggregates));
        }
        // groups
        else {
            for (Expression group : groupings) {
                var groupAttribute = Expressions.attribute(group);
                if (groupAttribute == null) {
                    throw new EsqlIllegalArgumentException("Unexpected non-named expression[{}] as grouping", group);
                }
                Set<NameId> grpAttribIds = new HashSet<>();
                grpAttribIds.add(groupAttribute.id());

                /*
                 * Check for aliasing in aggregates which occurs in two cases (due to combining project + stats):
                 *  - before stats (keep x = a | stats by x) which requires the partial input to use a's channel
                 *  - after  stats (stats by a | keep x = a) which causes the output layout to refer to the follow-up alias
                 */
                for (NamedExpression agg : aggregates) {
                    if (agg instanceof Alias a) {
                        if (a.child() instanceof Attribute attr) {
                            if (groupAttribute.id().equals(attr.id())) {
                                grpAttribIds.add(a.id());
                                // TODO: investigate whether a break could be used since it shouldn't be possible to have multiple
                                // attributes
                                // pointing to the same attribute
                            }
                        }
                    }
                }
                attrs.add(groupAttribute);
            }

            attrs.addAll(Expressions.asAttributes(AggregateMapper.mapGrouping(aggregates)));
        }
        return attrs;
    }

    private record AggFunctionSupplierContext(AggregatorFunctionSupplier supplier, List<Integer> channels, AggregatorMode mode) {}

    /**
     * Replaces each run of at least two adjacent {@code LAST(keyword, long)} aggregations over the same sort channel
     * with one aggregator that picks the winning row once per row. It emits the same intermediate blocks in the
     * same order, so the output layout and the later phases do not change. Only adjacent aggregations are merged,
     * which keeps that order. Filtered or windowed aggregations are wrapped in other suppliers and are left alone.
     */
    private static List<AggFunctionSupplierContext> fuseLastAggregations(List<AggFunctionSupplierContext> contexts) {
        List<AggFunctionSupplierContext> fused = new ArrayList<>(contexts.size());
        int start = 0;
        while (start < contexts.size()) {
            AggFunctionSupplierContext first = contexts.get(start);
            int end = start + 1;
            if (isFusableLast(first)) {
                int sortChannel = first.channels().get(1);
                while (end < contexts.size() && isFusableLast(contexts.get(end)) && contexts.get(end).channels().get(1) == sortChannel) {
                    end++;
                }
            }
            if (end - start < 2) {
                fused.add(first);
            } else {
                List<AggFunctionSupplierContext> run = contexts.subList(start, end);
                List<Integer> channels = new ArrayList<>(run.size() + 1);
                run.forEach(c -> channels.add(c.channels().get(0)));
                channels.add(first.channels().get(1));
                fused.add(
                    new AggFunctionSupplierContext(
                        new FusedLastBytesRefByLongAggregatorFunctionSupplier(run.size()),
                        List.copyOf(channels),
                        first.mode()
                    )
                );
            }
            start = end;
        }
        return fused;
    }

    private static boolean isFusableLast(AggFunctionSupplierContext context) {
        return context.supplier() instanceof AllLastBytesRefByLongAggregatorFunctionSupplier && context.channels().size() == 2;
    }

    private static class IntermediateInputs {
        private final List<Attribute> inputAttributes;
        private final boolean grouping;
        private final Map<NameId, Integer> offsetsByAliasId = new HashMap<>();
        private final Map<AggregateFunction, Integer> siblingOffsets = new HashMap<>();

        IntermediateInputs(AggregateExec aggregateExec, boolean grouping) {
            this.inputAttributes = aggregateExec.child().output();
            this.grouping = grouping;
            int nextOffset = aggregateExec.groupings().size(); // skip grouping attributes
            for (NamedExpression ne : aggregateExec.aggregates()) {
                if (ne instanceof Alias alias && alias.child() instanceof AggregateFunction af) {
                    offsetsByAliasId.put(alias.id(), nextOffset);
                    siblingOffsets.putIfAbsent(af, nextOffset);
                    nextOffset += AggregateMapper.intermediateStateDesc(af, grouping).size();
                }
            }
        }

        List<Attribute> inputAttributes(Alias alias, AggregateFunction af) {
            return slice(offsetsByAliasId.get(alias.id()), af);
        }

        List<Attribute> siblingInputAttributes(AggregateFunction sibling) {
            return slice(siblingOffsets.get(sibling), sibling);
        }

        private List<Attribute> slice(Integer offset, AggregateFunction af) {
            if (offset == null) {
                throw new EsqlIllegalArgumentException("no intermediate state for aggregate function [{}]", af);
            }
            int intermediateStateSize = AggregateMapper.intermediateStateDesc(af, grouping).size();
            return inputAttributes.subList(offset, offset + intermediateStateSize);
        }
    }

    private void aggregatesToFactory(
        AggregateExec aggregateExec,
        List<? extends NamedExpression> aggregates,
        AggregatorMode mode,
        Layout layout,
        boolean grouping,
        Consumer<AggFunctionSupplierContext> consumer,
        LocalExecutionPlannerContext context
    ) {
        IntermediateInputs intermediateInputs = mode.isInputPartial() ? new IntermediateInputs(aggregateExec, grouping) : null;
        // extract filtering channels - and wrap the aggregation with the new evaluator expression only during the init phase
        for (NamedExpression ne : aggregates) {
            // a filter can only appear on aggregate function, not on the grouping columns
            if (ne instanceof Alias alias) {
                var child = alias.child();
                if (child instanceof AggregateFunction aggregateFunction) {
                    final List<Attribute> sourceAttr;
                    if (mode.isInputPartial()) {
                        sourceAttr = intermediateInputs.inputAttributes(alias, aggregateFunction);
                    } else {
                        // TODO: this needs to be made more reliable - use casting to blow up when dealing with expressions (e+1)
                        // count supports literals, and first/last support literals in the sort field.
                        boolean constantInputAllowed = aggregateFunction instanceof Count
                            || aggregateFunction instanceof CountApproximate
                            || (aggregateFunction instanceof First first && first.field().foldable() == false)
                            || (aggregateFunction instanceof Last last && last.field().foldable() == false)
                            || aggregateFunction.fields().stream().noneMatch(Expression::foldable);
                        if (constantInputAllowed == false) {
                            throw new InvalidArgumentException(
                                "Does not support yet aggregations over constants - [{}]",
                                aggregateFunction.sourceText()
                            );
                        }
                        sourceAttr = aggregateFunction.aggregateInputReferences(aggregateExec.child()::output);
                    }

                    List<Integer> inputChannels = sourceAttr.stream().map(attr -> layout.get(attr.id()).channel()).toList();
                    assert inputChannels.stream().allMatch(i -> i >= 0) : inputChannels;

                    // apply the filter only in the initial phase - as the rest of the data is already filtered
                    AggregatorFunctionSupplier aggSupplier;
                    if (aggregateFunction.hasFilter() && mode.isInputPartial() == false) {
                        ExpressionEvaluator.Factory evalFactory = EvalMapper.toEvaluator(
                            foldContext,
                            aggregateFunction.filter(),
                            layout,
                            context.shardContexts(),
                            analysisRegistry
                        );
                        // A filtered ToPartial must filter the rows folded into its intermediate state, i.e. wrap the
                        // inner aggregate's supplier rather than ToPartial itself (ToPartial drives the aggregator only
                        // through the mode-aware *Factory methods, which the plain filter wrapper does not implement).
                        aggSupplier = aggregateFunction instanceof ToPartial toPartial
                            ? toPartial.supplierWithInnerFilter(evalFactory)
                            : new FilteredAggregatorFunctionSupplier(supplier(aggregateFunction), evalFactory);
                    } else {
                        aggSupplier = supplier(aggregateFunction);
                    }
                    // apply the window only in the phase that emits final values: it merges the per-bucket states of
                    // the buckets the window covers. A window that is not an exact multiple of the bucket also merges
                    // the boundary bucket's state from its partial sibling aggregate - see InsertPartialWindowAggregates.
                    if (mode.isOutputPartial() == false && aggregateFunction.hasWindow()) {
                        Duration windowInterval = (Duration) aggregateFunction.window().fold(foldContext);
                        Duration remainder = aggregateExec instanceof TimeSeriesAggregateExec ts
                            ? InsertPartialWindowAggregates.windowRemainder(aggregateFunction, ts.timeBucket(), foldContext)
                            : null;
                        if (remainder == null) {
                            aggSupplier = new WindowAggregatorFunctionSupplier(aggSupplier, windowInterval);
                        } else {
                            AggregateFunction sibling = InsertPartialWindowAggregates.findPartialSibling(
                                aggregates,
                                aggregateFunction,
                                remainder,
                                foldContext
                            );
                            if (sibling == null) {
                                // InsertPartialWindowAggregates plants the sibling on the coordinator before local
                                // execution planning. A time-series aggregate always maps to the FINAL-over-fragment
                                // shape the rule matches, so a missing sibling is a planner bug. Failing beats the
                                // plain-window merge, which would silently truncate the window to whole buckets.
                                throw new EsqlIllegalArgumentException(
                                    "no partial aggregate planned for window [{}] over a non-multiple time bucket in [{}]",
                                    aggregateFunction.window().sourceText(),
                                    aggregateFunction.sourceText()
                                );
                            }
                            AggregatorFunctionSupplier partialSupplier;
                            if (mode.isInputPartial()) {
                                // full state channels followed by the sibling's state channels. The sibling's state
                                // arrives pre-filtered to the trailing remainder of each bucket
                                List<Attribute> partialAttrs = intermediateInputs.siblingInputAttributes(sibling);
                                List<Integer> partialChannels = partialAttrs.stream().map(attr -> layout.get(attr.id()).channel()).toList();
                                inputChannels = Stream.concat(inputChannels.stream(), partialChannels.stream()).toList();
                                partialSupplier = supplier(aggregateFunction);
                            } else {
                                // raw input (single phase): the partial side filters the trailing remainder rows itself
                                partialSupplier = new FilteredAggregatorFunctionSupplier(
                                    supplier(aggregateFunction),
                                    EvalMapper.toEvaluator(foldContext, sibling.filter(), layout, context.shardContexts(), analysisRegistry)
                                );
                            }
                            aggSupplier = new WindowAggregatorFunctionSupplier(aggSupplier, partialSupplier, windowInterval, remainder);
                        }
                    }
                    consumer.accept(new AggFunctionSupplierContext(aggSupplier, inputChannels, mode));
                }
            }
        }
    }

    private static AggregatorFunctionSupplier supplier(AggregateFunction aggregateFunction) {
        if (aggregateFunction instanceof ToAggregator delegate) {
            return delegate.supplier();
        }
        throw new EsqlIllegalArgumentException("aggregate functions must extend ToAggregator");
    }

    /**
     * The input configuration of this group.
     *
     * @param channel The source channel of this group
     * @param attribute The attribute, source of this group
     * @param expression The expression being used to group
     */
    private record GroupSpec(Integer channel, Attribute attribute, Expression expression, @Nullable BlockHash.TopNDef topNDef) {
        BlockHash.GroupSpec toHashGroupSpec() {
            if (channel == null) {
                throw new EsqlIllegalArgumentException("planned to use ordinals but tried to use the hash instead");
            }
            return new BlockHash.GroupSpec(
                channel,
                elementType(),
                Alias.unwrap(expression) instanceof Categorize categorize ? categorize.categorizeDef() : null,
                topNDef
            );
        }

        ElementType elementType() {
            return PlannerUtils.toElementType(attribute.dataType());
        }
    }

    /**
     * Walks down the child subtree of an {@link AggregateExec} looking for an {@link ExternalSourceExec}
     * whose transient {@link ExternalSourceExec#pushedTopN()} hint is set. Delegates the wrapper-shape
     * traversal to {@link ExternalSourceAggregatePushdown#findExternalSource(PhysicalPlan)} so the local
     * execution plan honours the same rewrites the optimizer already validated against.
     * Returns {@code null} when no external source (or no Top-N hint) is found.
     */
    @Nullable
    private static BlockHash.TopNDef extractPushedTopN(PhysicalPlan child) {
        ExternalSourceExec ext = ExternalSourceAggregatePushdown.findExternalSource(child);
        return ext == null ? null : ext.pushedTopN();
    }

    /**
     * Extract the TopN that follows the aggregation, for example: {@code FROM .. | STATS c=COUNT(*), AVG(f) BY k | SORT c | LIMIT 10}.
     * It's hard for the current optimization rules to keep these two nodes, {@link TopNExec} and {@link AggregateExec}, in sync as they
     * can be rewritten independently; hence we detect the relation here instead, at the last step, when creating operators.
     */
    private static HashAggregationOperator.TopAggregation extractTopAggregation(
        AggregateExec aggregateExec,
        List<GroupingAggregator.Factory> aggregatorFactories,
        LocalExecutionPlannerContext context
    ) {
        if (aggregateExec.getMode().isOutputPartial()) {
            return null;
        }
        TopNExec topN = context.lastVisitedTopN().get();
        if (topN == null || topN.order().isEmpty()) {
            return null;
        }
        PhysicalPlan child = topN.child();
        while (child != aggregateExec) {
            if (child instanceof EvalExec eval) {
                child = eval.child();
            } else if (child instanceof ProjectExec project) {
                child = project.child();
            } else {
                return null;
            }
        }
        if (topN.limit().foldable() == false) {
            return null;
        }
        int limit = -1;
        if (topN.limit().fold(context.foldCtx()) instanceof Number number) {
            try {
                limit = Math.toIntExact(number.longValue());
            } catch (Exception e) {
                return null;
            }
        }
        if (limit < 0) {
            return null;
        }
        Order order = topN.order().getFirst();
        boolean hasTieBreaker = topN.order().size() > 1;
        Attribute sortAttribute = Expressions.attribute(order.child());
        if (sortAttribute == null) {
            return null;
        }
        int aggregatorIndex = 0;
        for (NamedExpression aggregate : aggregateExec.aggregates()) {
            Expression unwrapped = Alias.unwrap(aggregate);
            if (unwrapped instanceof AggregateFunction == false) {
                continue;
            }
            if (aggregate.toAttribute().semanticEquals(sortAttribute)) {
                if (aggregatorIndex >= aggregatorFactories.size()
                    || aggregatorFactories.get(aggregatorIndex).supportsTopAggregation() == false) {
                    return null;
                }
                return new HashAggregationOperator.TopAggregation(
                    aggregatorIndex,
                    order.direction() == Order.OrderDirection.ASC,
                    limit,
                    hasTieBreaker
                );
            }
            aggregatorIndex++;
        }
        return null;
    }

    public abstract Operator.OperatorFactory timeSeriesAggregatorOperatorFactory(
        TimeSeriesAggregateExec ts,
        AggregatorMode aggregatorMode,
        List<GroupingAggregator.Factory> aggregatorFactories,
        List<BlockHash.GroupSpec> groupSpecs,
        LocalExecutionPlannerContext context,
        int maxPageSize,
        HashAggregationOperator.ParallelConfig parallelConfig
    );
}
