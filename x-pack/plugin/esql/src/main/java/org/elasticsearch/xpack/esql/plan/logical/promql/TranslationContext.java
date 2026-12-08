/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.common.time.DateUtils;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.core.QlIllegalArgumentException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.Nullability;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AbsentOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.CountOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.PresentOverTime;
import org.elasticsearch.xpack.esql.expression.function.aggregate.TimeSeriesAggregateFunction;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.grouping.TStep;
import org.elasticsearch.xpack.esql.expression.function.grouping.TimeSeriesWithout;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDatetime;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.AbstractTimeSeriesMetadataFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataFilter;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataPath;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataSet;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Add;
import org.elasticsearch.xpack.esql.expression.predicate.operator.arithmetic.Sub;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThanOrEqual;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;
import org.elasticsearch.xpack.esql.index.IndexResolution;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.parser.promql.PromqlLogicalPlanBuilder;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.DistinctBy;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.AntiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult.Kind;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryOperator;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinarySet;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.type.EsqlDataTypeConverter;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.expression.predicate.Predicates.combineAndNullable;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlLabels.PROMETHEUS_LABELS_PREFIX;
import static org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch.Joining;

/**
 * Shared state and assembly helpers for one PromQL translation. Nodes own their lowering, while this context
 * keeps the aggregation boundaries, the label container helpers and the command finalization.
 */
public record TranslationContext(
    PromqlCommand cmd,
    AnalyzerContext analyzer,
    /* Alias for the step bucket expression used in all aggregation groupings. May be null for empty indices. */
    Alias stepBucketAlias,
    /* The current evaluation time (default: @timestamp). */
    Expression time,
    /* The roots of the label names in the queried indices, see AbstractTimeSeriesMetadataFunction#roots. */
    List<String> roots,
    /* The operators found to join their operands: one set for the whole translation. */
    Set<VectorBinaryOperator> joiningOperators
) {
    // Sentinel bounds for open-ended range queries (PROMQL step=X without explicit start/end): TStep requires explicit bounds,
    // so pass the widest representable range. EPOCH/MAX_MILLIS_BEFORE_9999 avoid time boundary handling in the engine.
    private static final Instant EPOCH_MIN = Instant.EPOCH;
    private static final Instant EPOCH_MAX = Instant.ofEpochMilli(DateUtils.MAX_MILLIS_BEFORE_9999);

    /** The name of a key keeping labels of the series' container, which a table of label columns groups by. */
    private static final String KEY = "promql_key";

    /** The prefix of the names of the columns the translation derives: the command's output column cannot take one. */
    private static final String RESERVED = "$prom_";

    /**
     * The name of a key derived from a label container to group by, as Prometheus calls the labels a node matches or ranks
     * within a signature. A key is not a label container: it stands beside the one it derives from until the node is done.
     */
    public static final String SIGNATURE = RESERVED + "sig";

    /** The name of the label container of all the labels of a series, under which the branches of a union line up. */
    public static final String LABELS = RESERVED + "labels";

    /** The name of the series key of a collapse on a node that predates the label container functions; see {@link #collapseSeries}. */
    public static final String SERIES_BELOW_FUNCTIONS = RESERVED + "series";

    /**
     * Whether {@code name} is a column the translation keeps to itself: the label container, or a column it derives. A label
     * written as a column of that name, as a relabel writes its destination, would take its place.
     */
    public static boolean isReserved(String name) {
        return MetadataAttribute.isTimeSeriesAttributeName(name) || name.startsWith(RESERVED);
    }

    /** The translation of a command, its operators found to join nowhere yet. */
    public TranslationContext(PromqlCommand cmd, AnalyzerContext analyzer) {
        this(
            cmd,
            analyzer,
            null,
            null,
            AbstractTimeSeriesMetadataFunction.roots(analyzer.indexResolution().values()),
            Collections.newSetFromMap(new IdentityHashMap<>())
        );
    }

    /**
     * {@code result} as a node dropping the metric name exposes it: its label container leaves {@code __name__} out. The name
     * may be all that kept two series apart - a label of its own, as a relabel writes one and a by (__name__) outputs one, or the
     * names of the branches of a union of metrics among {@code operands} - and two series left with one label set fail the
     * query, as in Prometheus.
     */
    public IntermediateResult withoutMetricName(IntermediateResult result, List<LogicalPlan> operands) {
        boolean ownLabel = result.kind().afterInitialAggregation
            && operands.stream()
                .anyMatch(operand -> mapFinite(operand.output()).contains(LabelMatcher.NAME) || PromqlCommand.holdsUnionOfMetrics(operand));
        IntermediateResult table = ownLabel ? unique(result, List.of(LabelMatcher.NAME)) : result;
        // where no series of the query holds a metric name there is none to drop; each branch of a union of metrics writes its own
        boolean named = dropsMetricName() || operands.stream().anyMatch(PromqlCommand::holdsUnionOfMetrics);
        Expression container = named ? without(table.container(), List.of(LabelMatcher.NAME)) : table.container();
        return table.with(table.plan(), container, table.value());
    }

    /**
     * Whether results drop the metric name as Prometheus does: only a source storing it as a dimension holds one to drop, or
     * the series of a query whose relabel writes one, as an {@code or} matches its branches on the labels without it.
     */
    public boolean dropsMetricName() {
        return cmd.storesMetricName() || cmd.writesMetricName();
    }

    /**
     * Whether {@code operator} is known to join its operands. An operator composed over an aggregate its operands share learns
     * only from its translated operands that they share none, and the join it falls back to translates them again. Each operator
     * below meets the same question in each of the two translations, so without this memory every operator of a chain translates
     * its operand twice and the work doubles with each operand.
     */
    public boolean joins(VectorBinaryOperator operator) {
        return joiningOperators.contains(operator);
    }

    /** Remembers that {@code operator} joins its operands, see {@link #joins}. */
    public void joining(VectorBinaryOperator operator) {
        joiningOperators.add(operator);
    }

    /**
     * Dispatches to the node that owns the translation. The source relation is the leaf of the produced ES|QL subtree;
     * requirements travel down the PromQL tree and intermediate results travel back up.
     */
    public IntermediateResult translate(LogicalPlan node) {
        if (node instanceof PromqlPlan promql) {
            return promql.translate(this);
        }
        throw new QlIllegalArgumentException("Unsupported PromQL plan node: {}", node);
    }

    public Configuration configuration() {
        return analyzer.configuration();
    }

    /**
     * The labels a {@code without (labels)} leaves out: the listed ones and the metric name, which Prometheus drops from every
     * {@code without} grouping, where it is held: the source stores it, or the branches of an {@code or} below write it.
     */
    public List<String> withoutLabels(List<String> labels) {
        if (labels.contains(LabelMatcher.NAME)) {
            return labels;
        }
        return Stream.concat(labels.stream(), Stream.of(LabelMatcher.NAME)).toList();
    }

    public Attribute stepAttr() {
        return stepBucketAlias != null ? stepBucketAlias.toAttribute() : cmd.stepAttribute();
    }

    /**
     * The step a function of the evaluation time, as {@code time()}, reads. A branch translated on its own defines its step
     * under an id of its own, so it is the step of this branch. The reference is typed whether or not the step is bound yet, as the
     * functions reading it ask for its type.
     */
    public Attribute evaluationStep() {
        Attribute step = cmd.stepAttribute();
        return stepBucketAlias != null ? step.withId(stepBucketAlias.id()) : step;
    }

    /** Translates one merge branch with its own step bucket and evaluation time. */
    public IntermediateResult translateIntermediate(LogicalPlan branch, NameId stepId, NameId valueId) {
        Expression branchTime = cmd.collectEvaluationTimestampForBranch(branch);
        Alias step = canCreateStepBucket() ? emitStepBucketExpression(stepId, branchTime, branch) : null;
        var run = new TranslationContext(cmd, analyzer, step, branchTime, roots, joiningOperators);
        return run.translateIntermediate(branch, valueId);
    }

    /** Finishes the command, including independently translated union branches and the declared output projection. */
    public LogicalPlan translateFinal() {
        if (cmd.valueColumnName().startsWith(RESERVED)) {
            // A column the translation derives stands beside the value while a node works: a value of its name would shadow it.
            throw new VerificationException("column name [{}] is reserved [{}]", cmd.valueColumnName(), cmd.sourceText());
        }
        if (cmd.promqlPlan() instanceof VectorBinaryOperator op) {
            VectorMatch match = op.match();
            if (match.filter() != VectorMatch.Filter.NONE || match.grouping() != Joining.NONE) {
                return doTranslateFinal(op.translateMatched(this), false);
            }
        }

        // `or` is the only set operator that adds rows (more series), requiring a top-level multi-branch `UnionAll` that
        // cannot compose as a single-value sub-expression.
        // PromQL `or` is left-associative, so flatten the top-level chain into independent branches.
        var branches = new ArrayList<LogicalPlan>();
        if (cmd.flattensUnion()) {
            flattenUnion(cmd.promqlPlan(), branches);
        }

        if (branches.size() <= 1) {
            IntermediateResult intermediateResult = translateIntermediate(cmd.promqlPlan(), cmd.stepId(), cmd.valueId());
            return doTranslateFinal(intermediateResult, intermediateResult.kind().constant);
        }
        // Compile every branch as its own module (own step/value ids, own shifted evaluation timestamp), then link.
        var union = doTranslateUnion(branches, branches.stream().map(b -> translateIntermediate(b, new NameId(), new NameId())).toList());
        return doTranslateFinal(union, false);
    }

    /* Shared by every `final` translation root */
    private LogicalPlan doTranslateFinal(IntermediateResult table, boolean localRelation) {
        LogicalPlan plan = emitNullsFilter(cmd.source(), emitFinalProjection(table), cmd.valueAttribute());
        return localRelation ? plan : emitByStepFilter(plan);
    }

    /**
     * The union of independently translated branches. Every branch lines up as its value, its step and its label container,
     * with the metric name its series carry where it stores none: a series has the same columns whichever branch it comes
     * from. A series groups by its step and its signature, every label it has without the metric name, as Prometheus' or
     * leaves it out, and the lowest branch stays. A branch without series, as absent of a constant, adds none.
     */
    private IntermediateResult doTranslateUnion(List<LogicalPlan> branches, List<IntermediateResult> intermediateResults) {
        // Already validated against max_branch_count_per_merge by PromqlCommand.verify.
        int maxBranches = analyzer.maxBranchCountPerMerge();
        assert intermediateResults.size() <= maxBranches
            : "invariant: merge branch count ["
                + intermediateResults.size()
                + "] must be <= the max_branch_count_per_merge limit ["
                + maxBranches
                + "]";
        var source = cmd.source();
        var branchPlans = new ArrayList<LogicalPlan>(intermediateResults.size());
        boolean someHoldSeries = branches.stream().anyMatch(branch -> holdsNoSeries(branch) == false);
        boolean legacy = belowLabelContainerFunctions();
        for (int i = 0; i < intermediateResults.size(); i++) {
            var ir = intermediateResults.get(i);
            if (someHoldSeries && holdsNoSeries(branches.get(i))) {
                continue;
            }
            // A node that predates the label container functions lines the branches up on their own labels, as before them.
            Alias labels = new Alias(source, LABELS, legacy ? labels(ir) : withMetricName(labels(ir), branches.get(i)));
            Alias branchTag = new Alias(source, cmd.branchColumnName(), new Literal(source, i, DataType.INTEGER));
            // Drop null-valued rows per branch so an absent left side does not shadow a present right side.
            LogicalPlan plan = new Eval(source, emitNullsFilter(source, ir.plan(), ir.valueColumn()), List.of(labels, branchTag));
            // An explicit projection pins the page layout to the branch output (see #158164).
            branchPlans.add(new Project(source, plan, List.of(ir.valueColumn(), ir.step(), labels.toAttribute(), branchTag.toAttribute())));
        }
        List<Attribute> unionOutput = VectorBinarySet.unionOutputByName(branchPlans);
        Attribute value = unionOutput.get(0);
        Attribute step = unionOutput.get(1);
        Attribute labels = unionOutput.get(2);
        Attribute branchAttr = unionOutput.get(3);
        // below the label container functions the dedup keys on every label, as it did before them
        Alias signature = new Alias(source, SIGNATURE, legacy ? labels : unset(labels, Stream.of(LabelMatcher.NAME)));
        LogicalPlan plan = matchKey(new Eval(source, new UnionAll(source, branchPlans, unionOutput), List.of(signature)), signature);
        Attribute key = plan instanceof PackDims pack ? pack.packed() : container(signature);
        var order = new Order(source, branchAttr, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        plan = new TopNBy(source, plan, List.of(order), new Literal(source, 1, DataType.INTEGER), List.of(step, key));
        plan = new Project(source, plan, List.of(value, step, labels));
        return new IntermediateResult(plan, labels, value, step, null, Kind.AFTER_INITIAL_AGGREGATE);
    }

    /**
     * Whether {@code branch} has no series at any step, as {@code absent} of a constant has none. Its translation still lines
     * up as a column layout of its own, under the command's value and step, which would become the union's.
     */
    private static boolean holdsNoSeries(LogicalPlan branch) {
        return branch instanceof AbsentFunction absent && absent.holdsNoSeries();
    }

    /**
     * Translates independent query fragment into intermediate result (IR).
     * Think of IR as table
     */
    private IntermediateResult translateIntermediate(LogicalPlan branch, NameId valueId) {
        IntermediateResult ir = doTranslateTryInline(translate(branch));

        var plan = ir.plan();
        var value = ir.value();
        var container = ir.container();
        // A vector match self-filters each operand's own source with that operand's own @timestamp; a combined outer
        // source-time filter would push one operand's @timestamp across both sources - skip over HashJoin. An `absent`
        // anti join reads the source only through its independently translated presence side, which filters itself.
        boolean selfFiltered = plan.anyMatch(p -> p instanceof HashJoin || p instanceof AntiJoin);
        Expression timeFilter = selfFiltered ? null : emitBySrcTimeFilter(branch);
        var filter = combineAndNullable(Arrays.asList(ir.pendingFilter(), timeFilter));
        if (filter != null) {
            plan = pushDownSrcTimestampFilter(plan, filter);
        }

        if (ir.kind().constant == false) {
            // TimeSeriesAggregate always applies because InstantSelectors adds implicit last_over_time().
            // TODO: with metric references without last_over_time, a plain Aggregate could do (#141501 discussion).
            if (ir.kind().afterInitialAggregation == false) {
                IntermediateResult collapsed = collapse(ir.with(plan, ir.container(), value), ir.container(), value);
                plan = collapsed.plan();
                value = collapsed.value();
                container = collapsed.container();
            }
        }

        // The value column definition: the translateIntermediate's value expression cast to double under the caller's id.
        Alias valueAlias = emitValueDoubleCastExpression(value, valueId);
        plan = new Eval(cmd.source(), plan, List.of(valueAlias));
        // An `absent` anti join already filters its presence side, and its steps side lists only the evaluation steps.
        if (ir.kind().constant == false && plan.anyMatch(p -> p instanceof AntiJoin) == false) {
            plan = pushDownEvaluationTimestampFilter(plan, branch);
        }

        Kind kind = ir.kind().constant ? Kind.CONSTANT : Kind.AFTER_INITIAL_AGGREGATE;
        return new IntermediateResult(plan, container, valueAlias.toAttribute(), ir.step(), null, kind);
    }

    /** Folds a branch whose value depends on nothing but the step column into a compile-time step/value relation. */
    private IntermediateResult doTranslateTryInline(IntermediateResult result) {
        Attribute stepAttr = evaluationStep();
        if (result.kind().constant
            || cmd.start().value() == null
            || result.value().references().stream().allMatch(ref -> ref.semanticEquals(stepAttr)) == false) {
            return result;
        }
        var plan = PromqlLogicalPlanBuilder.buildLocalRelation(cmd);
        var step = plan.output().getFirst();
        var value = result.value().transformUp(Attribute.class, attr -> attr.semanticEquals(stepAttr) ? step : attr);
        return new IntermediateResult(plan, result.container(), value, step, result.pendingFilter(), Kind.CONSTANT);
    }

    /**
     * Expressions compose lazily up the tree until they cross an aggregation boundary: once the plan below is
     * aggregated, the expression must materialize as the value column (an Eval) so parents reference it by attribute.
     */
    public IntermediateResult eval(IntermediateResult t, Expression value) {
        if (t.kind().afterInitialAggregation == false) {
            return t.with(t.plan(), t.container(), value);
        }
        Alias alias = new Alias(value.source(), cmd.valueColumnName(), value);
        return t.with(new Eval(cmd.source(), t.plan(), List.of(alias)), t.container(), alias.toAttribute());
    }

    /**
     * The initial aggregate: a raw table collapsed to one row per step and value of {@code key}, its label container, by the
     * innermost {@link TimeSeriesAggregate}, {@code function} applied in it, and of the containers {@code keys} besides. Without a
     * key the table collapses to a row per step. Passing the table's own value collapses it as is.
     */
    public IntermediateResult collapse(IntermediateResult input, Expression key, Expression function, Alias... keys) {
        return collapse(input, key, key == null ? null : containerName(key), function, keys);
    }

    /**
     * The collapse of a raw table to one row per series, which a relabel writes the label of. A node that predates the label
     * container functions groups it by the labels read off the series alone, as before them: the scalarize rule drops the series
     * key nothing reads.
     */
    public IntermediateResult collapseSeries(IntermediateResult input) {
        boolean droppable = belowLabelContainerFunctions() && input.container() instanceof TimeSeriesWithout;
        String name = droppable ? SERIES_BELOW_FUNCTIONS : input.container() == null ? null : containerName(input.container());
        return collapse(input, input.container(), name, input.value());
    }

    private IntermediateResult collapse(IntermediateResult input, Expression key, String keyName, Expression function, Alias... keys) {
        assert input.kind().afterInitialAggregation == false : "invariant: a collapse takes a raw table";
        Source source = cmd.promqlPlan().source();
        Expression agg = function;
        // TranslateTimeSeriesAggregate splits this node into two phases, replacing inner TimeSeriesAggregateFunctions
        // (e.g. LastOverTime) with references to phase-1 results; the phase-2 expression must remain a valid
        // AggregateFunction inside the Aggregate node:
        // Sum(LastOverTime(m)) -> Sum(ref) -- Sum survives, no wrap needed
        // LastOverTime(m) -> ref -- bare ref, needs Values(ref)
        // Mul(LastOverTime(m), 8) -> Mul(ref, 8) -- not an agg, needs Values(Mul(ref,8))
        // Guarded by the key because without any series grouping (e.g. constants like vector(5))
        // TranslateTimeSeriesAggregate passes Literals straight to phase 1.
        if (key != null && ((agg instanceof AggregateFunction == false) || (agg instanceof TimeSeriesAggregateFunction))) {
            agg = new Values(agg.source(), agg);
        }
        Alias value = new Alias(function.source(), cmd.valueColumnName(), agg);
        List<Alias> grouped = new ArrayList<>();
        if (key != null) {
            grouped.add(new Alias(source, keyName, key));
        }
        grouped.addAll(Arrays.asList(keys));
        LogicalPlan collapse = new TimeSeriesAggregate(
            source,
            input.plan(),
            groupings(stepBucketAlias, grouped),
            aggregates(value, input.step(), grouped.stream().map(TranslationContext::container).toList()),
            null,
            time,
            TimeSeriesAggregate.Origin.PROMQL_COMMAND,
            false
        );
        Attribute container = key == null ? null : container(grouped.getFirst());
        return new IntermediateResult(
            collapse,
            container,
            value.toAttribute(),
            input.step(),
            input.pendingFilter(),
            Kind.AFTER_INITIAL_AGGREGATE
        );
    }

    /**
     * An aggregate over a collapsed table: regrouped by step and the value of {@code key}, its label container, and by
     * {@code columns} of the table, with {@code function} as the value. Without a key it regroups by step alone.
     */
    public IntermediateResult regroup(IntermediateResult input, Expression key, Expression function, Attribute... columns) {
        assert input.kind().afterInitialAggregation : "invariant: a regroup takes a collapsed table";
        Source source = cmd.source();
        Expression agg = function instanceof AggregateFunction ? function : new Values(function.source(), function);
        Alias value = new Alias(function.source(), cmd.valueColumnName(), agg);
        List<Alias> keys = key == null ? List.of() : List.of(new Alias(source, containerName(key), key));
        var grouped = new ArrayList<NamedExpression>(keys);
        grouped.addAll(Arrays.asList(columns));
        Attribute step = input.step();
        LogicalPlan plan = new Aggregate(
            source,
            input.plan(),
            groupings(step, grouped),
            aggregates(value, step, grouped.stream().map(e -> e instanceof Alias alias ? container(alias) : e.toAttribute()).toList())
        );
        Attribute container = keys.isEmpty() ? null : container(keys.getFirst());
        return new IntermediateResult(plan, container, value.toAttribute(), step, input.pendingFilter(), Kind.AFTER_INITIAL_AGGREGATE);
    }

    /**
     * The name a table's label container {@code key} takes: the one of the container it regroups by, or {@code _timeseries},
     * unless it keeps some labels alone, which the scalarize rule reads as the columns of those labels and drops where nothing
     * reads it whole.
     */
    private static String containerName(Expression key) {
        if (key instanceof Attribute container) {
            return container.name();
        }
        return key instanceof TimeSeriesMetadataFilter filter && filter.exclude() == false
            ? TemporaryNameGenerator.locallyUniqueTemporaryName(KEY)
            : MetadataAttribute.TIMESERIES;
    }

    /** The series of a raw table: the label container of all their labels, which a collapse groups by. */
    public Expression series() {
        return new TimeSeriesWithout(cmd.source(), List.of());
    }

    /**
     * {@code container} leaving {@code labels} out as well; null without labels. The series' own container leaves them out of
     * the series it groups by, and a node dropping the metric name leaves it out of a relation that holds it: one mapping no
     * {@code __name__} holds it for no series, and the container keeps its identity there.
     */
    public Expression without(Expression container, Collection<String> labels) {
        if (container == null || labels.isEmpty()) {
            return container;
        }
        if (container instanceof TimeSeriesWithout raw) {
            var excluded = new ArrayList<>(raw.children());
            for (String label : labels) {
                Attribute resolved = find(cmd.child().output(), label);
                if (resolved == null && LabelMatcher.NAME.equals(label)) {
                    continue;
                }
                Expression left = resolved != null ? resolved : mapToRef(label);
                if (excluded.stream().noneMatch(e -> e instanceof Attribute a && mapFinite(a).equals(label))) {
                    excluded.add(left);
                }
            }
            return new TimeSeriesWithout(raw.source(), excluded);
        }
        return unset(container, labels.stream());
    }

    /** {@code container} keeping {@code labels} alone. */
    public Expression keep(Expression container, Collection<String> labels) {
        List<Expression> names = labels.stream()
            .map(this::labelName)
            .distinct()
            .<Expression>map(l -> Literal.keyword(cmd.source(), l))
            .toList();
        return new TimeSeriesMetadataFilter(
            cmd.source(),
            container == null ? Literal.keyword(cmd.source(), "{}") : container,
            names,
            false,
            roots
        );
    }

    /** {@code container} with {@code label} written as {@code value}, as the source holds it. */
    public Expression set(Expression container, String label, Expression value) {
        Literal key = Literal.keyword(cmd.source(), labelName(label));
        Expression labels = container == null ? Literal.keyword(cmd.source(), "{}") : withoutWrite(container, key);
        return new TimeSeriesMetadataSet(cmd.source(), labels, key, value, labelPath(label), roots);
    }

    /** {@code container} without an earlier write of {@code key} among the writes on top of it, which a new write of it hides. */
    private static Expression withoutWrite(Expression container, Literal key) {
        if (container instanceof TimeSeriesMetadataSet set) {
            Expression below = withoutWrite(set.children().getFirst(), key);
            return set.key().equals(key) ? below
                : below == set.children().getFirst() ? set
                : set.replaceChildren(List.of(below, set.key(), set.value()));
        }
        return container;
    }

    /** The value of {@code label} of the series of {@code container}, null where they have none. */
    public Expression read(Expression container, String label) {
        if (container == null) {
            return new Literal(cmd.source(), null, DataType.KEYWORD);
        }
        Literal key = Literal.keyword(cmd.source(), labelName(label));
        if (container instanceof TimeSeriesMetadataSet set && set.key().equals(key) && set.value() instanceof Attribute written) {
            // the label just written is the column written
            return written;
        }
        return new TimeSeriesMetadataPath(cmd.source(), container, key, roots);
    }

    /** The label container of a finished table: an empty one where its series have no labels. */
    public Expression labels(IntermediateResult table) {
        return table.container() == null ? Literal.keyword(cmd.source(), "{}") : table.container();
    }

    /**
     * {@code labels} of the series of {@code branch}, an operand of an {@code or}, with the metric name they carry in Prometheus:
     * the operands of one {@code or} carry different ones, which a source storing none, as where the metric is a field, does
     * not hold. Unchanged where the name is not known, as where the branch drops it or its own labels hold one.
     */
    public Expression withMetricName(Expression labels, LogicalPlan branch) {
        String name = PromqlLabels.metricName(branch);
        return name == null ? labels : VectorBinaryOperator.withMetricName(this, labels, name);
    }

    /**
     * The keys of the source field holding {@code label}, the path a label written into a label container takes so that it reads
     * as the source holds it. A passthrough object holds its fields by their names below it, dots and all, as the synthetic
     * source writes them, and every other object nests at each dot: remote write keeps {@code pod} at {@code [labels, pod]}.
     * The root aliases of a passthrough object are not source fields, so the longest field name holding the label is the one.
     * A label no dimension holds, as a relabel writes one, is a field of its own name.
     */
    public List<String> labelPath(String label) {
        String name = labelName(label);
        String field = null;
        for (Attribute attribute : cmd.child().output()) {
            if (attribute instanceof FieldAttribute dimension
                && dimension.isDimension()
                && labelName(dimension.fieldName().string()).equals(name)
                && (field == null || dimension.fieldName().string().length() > field.length())) {
                field = dimension.fieldName().string();
            }
        }
        if (field == null) {
            return List.of(name);
        }
        List<String> keys = List.of(field.split("\\."));
        for (IndexResolution resolution : analyzer.indexResolution().values()) {
            if (resolution.isValid() == false) {
                continue;
            }
            Map<String, EsField> mapping = resolution.get().mapping();
            for (int i = 0; i < keys.size() - 1 && mapping.get(keys.get(i)) instanceof EsField object; i++) {
                if (object.isPassthrough()) {
                    var path = new ArrayList<>(keys.subList(0, i + 1));
                    path.add(String.join(".", keys.subList(i + 1, keys.size())));
                    return path;
                }
                mapping = object.getProperties();
            }
        }
        return keys;
    }

    /**
     * How Prometheus fails a {@code group_left} or {@code group_right} match that leaves two series of one match group with
     * one label set.
     */
    public static final String DUPLICATE_MATCH = "multiple matches for labels: grouping labels must ensure unique matches";

    /** How Prometheus fails a vector holding one label set twice, as a relabel or a dropped metric name may leave it. */
    public static final String DUPLICATE_LABELSET = "vector cannot contain metrics with the same labelset";

    /**
     * Whether a node of the cluster predates the label container functions. Every plan such a cluster runs has to be the one it
     * ran before them, and the nodes below left out what only the functions can express: a code path that has no form without
     * them is kept under this condition, in this class and nowhere else, so that it goes in one piece when those nodes leave the
     * version window.
     */
    public boolean belowLabelContainerFunctions() {
        return analyzer.minimumVersion().supports(AbstractTimeSeriesMetadataFunction.ENABLE_TSMETADATA_FN) == false;
    }

    /**
     * {@code plan} keyed by the signature {@code signature}, as a side of a join matches on or a union dedups on. A node that
     * predates the label container functions keys by a pack of it, a value a multivalued label is one value of, as before them:
     * the scalarize rule reads the labels of the signature into the pack. Otherwise the signature, one value, is the key.
     */
    public LogicalPlan matchKey(LogicalPlan plan, Alias signature) {
        if (belowLabelContainerFunctions() == false) {
            return plan;
        }
        Attribute packed = new ReferenceAttribute(cmd.source(), null, PackDims.PACKED_FIELD_NAME, DataType.KEYWORD);
        return new PackDims(cmd.source(), plan, List.of(signature.toAttribute()), packed);
    }

    /**
     * {@code plan} failing the query with {@code message} where two of its series share a label set at a step, as Prometheus
     * fails a result vector holding one label set twice, with Prometheus' own text for the node that checks:
     * {@link #DUPLICATE_MATCH} for a match, {@link #DUPLICATE_LABELSET} for a relabel or a dropped metric name. {@code labels}
     * are the columns the label set reads from. A node that predates the label container functions never ran the check: a
     * cluster holding one answers without it, as before.
     */
    public LogicalPlan uniqueSeries(Source source, LogicalPlan plan, Attribute step, List<Attribute> labels, String message) {
        if (belowLabelContainerFunctions()) {
            return plan;
        }
        // Binary, not keyword: a sort the optimizer pushes below the result's projection carries it along. Named apart from
        // a join key packed below.
        Attribute packed = PackDims.newPackedAttribute(
            source,
            TemporaryNameGenerator.locallyUniqueTemporaryName(PackDims.PACKED_FIELD_NAME)
        );
        var keys = new ArrayList<Attribute>(List.of(step));
        keys.addAll(labels);
        return new DistinctBy(source, new PackDims(source, plan, keys, packed), packed, true, message);
    }

    /**
     * {@code table} failing the query where two of its series share a label set at a step, as Prometheus fails a vector
     * holding one label set twice.
     */
    public IntermediateResult unique(IntermediateResult table) {
        return unique(table, List.of());
    }

    /**
     * {@code table} failing the query where two of its series share a label set at a step once {@code dropped} labels leave
     * it. A row without a value is no series and leaves the table here, before the check reads it: an operator folded over two
     * metrics holds one for each series of one metric alone.
     */
    private IntermediateResult unique(IntermediateResult table, List<String> dropped) {
        Source source = cmd.source();
        LogicalPlan plan = new Filter(source, table.plan(), new IsNotNull(source, table.value()));
        Alias key = new Alias(source, SIGNATURE, without(labels(table), dropped));
        plan = new Eval(source, plan, List.of(key));
        Attribute keyColumn = container(key);
        // The keys the check derives are no columns of the table: a union above would group its branches by them.
        LogicalPlan unique = uniqueSeries(source, plan, table.step(), List.of(keyColumn), DUPLICATE_LABELSET);
        return unique == plan ? table : table.with(new Project(source, unique, table.plan().output()), table.container(), table.value());
    }

    /** The keyword column an alias of {@code plan} defines under {@code id}; null where none does. */
    private static Attribute written(LogicalPlan plan, NameId id) {
        List<Alias> definitions = new ArrayList<>();
        plan.forEachExpressionDown(Alias.class, alias -> {
            if (alias.id().equals(id)) {
                definitions.add(alias);
            }
        });
        return definitions.isEmpty() ? null : container(definitions.getFirst());
    }

    /**
     * The keyword column {@code alias} defines, a label container or a label's value, under its id even while what it reads is
     * unresolved: an attribute taken from an unresolved alias is never bound again once a join, a pack or a projection holds it.
     */
    public static Attribute container(Alias alias) {
        if (alias.resolved()) {
            return alias.toAttribute();
        }
        return new ReferenceAttribute(alias.source(), null, alias.name(), DataType.KEYWORD, Nullability.TRUE, alias.id(), true);
    }

    /**
     * The double column {@code alias} defines, under its id even while its value is unresolved: an attribute taken from an
     * unresolved alias is never bound again once a join or a projection holds it.
     */
    public static Attribute pinned(Alias alias) {
        if (alias.resolved()) {
            return alias.toAttribute();
        }
        return new ReferenceAttribute(alias.source(), null, alias.name(), DataType.DOUBLE, Nullability.TRUE, alias.id(), true);
    }

    /**
     * {@code packing} leaving {@code labels} out as well: the label container of the remaining labels, {@code packing} itself
     * when there are none.
     */
    private Expression unset(Expression packing, Stream<String> labels) {
        List<Expression> names = labels.map(this::labelName)
            .distinct()
            .sorted()
            .<Expression>map(label -> Literal.keyword(packing.source(), label))
            .toList();
        return names.isEmpty() ? packing : new TimeSeriesMetadataFilter(packing.source(), packing, names, true, roots);
    }

    /**
     * The PromQL label {@code name} names: {@code foo}, {@code labels.foo} and {@code attributes.foo} are one label {@code foo},
     * as the label container functions match it at the root and below any of the {@link #roots}.
     */
    public String labelName(String name) {
        return AbstractTimeSeriesMetadataFunction.labelName(name, roots);
    }

    /**
     * Projects the table to the command's declared output: its value and step, re-aliased under the declared ids, each label the
     * command declares read out of the table's label container, and {@code _timeseries}, the container of every other label: a
     * label the command outputs as a column of its own is left out of it, so each label shows once. A sort_by_label key is a
     * column only to sort by.
     */
    private LogicalPlan emitFinalProjection(IntermediateResult table) {
        LogicalPlan plan = table.plan();
        var sortKeys = new HashSet<String>();
        for (SortByLabelFunction sort : cmd.promqlPlan().collect(SortByLabelFunction.class)) {
            sort.usableSortLabels().forEach(label -> sortKeys.add(mapFinite(label)));
        }
        var promoted = new TreeSet<String>();
        for (Attribute attribute : cmd.output()) {
            if (isLabel(attribute) && sortKeys.contains(mapFinite(attribute)) == false) {
                promoted.add(mapFinite(attribute));
            }
        }
        var projected = new ArrayList<NamedExpression>();
        var evals = new ArrayList<Alias>();
        for (Attribute attribute : cmd.output()) {
            Expression column;
            if (attribute.name().equals(cmd.valueColumnName())) {
                column = table.value();
            } else if (attribute.name().equals(cmd.stepColumnName())) {
                column = table.step();
            } else if (MetadataAttribute.isTimeSeriesAttributeName(attribute.name())) {
                column = without(labels(table), promoted);
            } else {
                // a label a node wrote as a column of its own, as a relabel or count_values does, is that column
                Attribute written = find(plan.output(), mapFinite(attribute));
                if (written != null && written.resolved() == false) {
                    // a column found by the name of an alias still unresolved: the alias defines it under its own id
                    written = written(plan, attribute.id());
                }
                column = written != null && written.id().equals(attribute.id()) ? written : read(table.container(), mapFinite(attribute));
                var converter = attribute.resolved() && attribute.dataType() != DataType.KEYWORD
                    ? EsqlDataTypeConverter.converterFunctionFactory(attribute.dataType())
                    : null;
                if (column instanceof TimeSeriesMetadataPath && converter != null) {
                    // the container holds the text of a label; the command declares it of the type the source stores it as
                    column = converter.apply(attribute.source(), column, configuration());
                }
            }
            if (column instanceof Attribute existing && existing.id().equals(attribute.id())) {
                // a column under the declared id already: renamed where it carries another name or is internal, never defined again
                boolean declared = existing.name().equals(attribute.name()) && existing.synthetic() == attribute.synthetic();
                projected.add(declared ? existing : new Alias(attribute.source(), attribute.name(), existing, attribute.id()));
            } else {
                Alias alias = new Alias(attribute.source(), attribute.name(), column, attribute.id());
                evals.add(alias);
                projected.add(alias.toAttribute());
            }
        }
        if (evals.isEmpty() == false) {
            plan = new Eval(cmd.source(), plan, evals);
        }
        return new Project(cmd.source(), plan, projected);
    }

    /** Whether the command outputs {@code attribute} as a label of its own: not its value, step or label container. */
    private boolean isLabel(Attribute attribute) {
        String name = attribute.name();
        return name.equals(cmd.valueColumnName()) == false
            && name.equals(cmd.stepColumnName()) == false
            && MetadataAttribute.isTimeSeriesAttributeName(name) == false;
    }

    /** Keeps only steps within the query range; steps are anchored at {@code start} and offset-independent. */
    private LogicalPlan emitByStepFilter(LogicalPlan plan) {
        var source = cmd.source();
        var step = cmd.stepAttribute();
        var start = cmd.start();
        var end = cmd.end();
        var lo = new GreaterThanOrEqual(source, step, start.value() != null ? start : Literal.dateTime(source, EPOCH_MIN));
        var hi = new LessThanOrEqual(source, step, end.value() != null ? end : Literal.dateTime(source, EPOCH_MAX));
        return new Filter(source, plan, new And(source, lo, hi));
    }

    /**
     * The source-time pushdown predicate. Expressed over the <b>raw</b> source timestamp (not the offset-shifted
     * evaluation timestamp) so it can push down to the index; the branch offset is instead folded into the bounds.
     * Expressing it over the shifted timestamp while also adjusting the bounds would apply the offset twice.
     */
    private Expression emitBySrcTimeFilter(LogicalPlan branch) {
        if (cmd.start().value() == null || cmd.end().value() == null) {
            return null;
        }
        var source = cmd.source();
        var offset = cmd.collectFirstOffsetForBranch(branch);
        var timestamp = cmd.timestamp();
        var window = cmd.sourceFilterWindow(windowed(branch));
        var lo = new Sub(source, cmd.start(), Literal.timeDuration(source, window.plus(offset)), configuration());
        var hi = new Sub(source, cmd.end(), Literal.timeDuration(source, offset), configuration());
        return new And(source, new GreaterThanOrEqual(source, timestamp, lo), new LessThanOrEqual(source, timestamp, hi));
    }

    /** Adds an Eval on top of the source relation materializing the evaluation timestamp (@timestamp + offset). */
    private LogicalPlan pushDownEvaluationTimestampFilter(LogicalPlan plan, LogicalPlan branch) {
        if (time instanceof ReferenceAttribute ref && cmd.timestampColumnName().equals(ref.name())) {
            Expression base = cmd.timestamp();
            if (base.dataType() == DataType.DATE_NANOS) {
                base = new ToDatetime(base.source(), base, configuration());
            }
            var offset = cmd.collectFirstOffsetForBranch(branch);
            var shifted = offset.isZero() ? base : new Add(cmd.source(), base, Literal.timeDuration(cmd.source(), offset), configuration());
            var time = new Alias(cmd.source(), cmd.timestampColumnName(), shifted, ref.id());
            return plan.transformUp(node -> node == cmd.child(), node -> new Eval(cmd.source(), node, List.of(time)));
        }
        return plan;
    }

    /** Pushes the label filter down to the EsRelation, combining with an existing relation filter. */
    private LogicalPlan pushDownSrcTimestampFilter(LogicalPlan plan, Expression filterCondition) {
        return plan.transformUp(LogicalPlan.class, p -> {
            if (p instanceof Filter f && f.child() instanceof EsRelation) {
                return new Filter(f.source(), f.child(), new And(f.source(), f.condition(), filterCondition));
            } else if (p instanceof EsRelation) {
                return new Filter(cmd.source(), p, filterCondition);
            }
            return p;
        });
    }

    /** The value column definition: the translateIntermediate's value expression, cast to double unless it provably is one. */
    private Alias emitValueDoubleCastExpression(Expression valueExpr, NameId valueId) {
        if ((valueExpr instanceof Attribute == false && valueExpr.resolved() && valueExpr.dataType() == DataType.DOUBLE) == false) {
            valueExpr = new ToDouble(cmd.source(), valueExpr);
        }
        return new Alias(cmd.source(), cmd.valueColumnName(), valueExpr, valueId);
    }

    /**
     * The {@code step} bucket for a branch: the {@link TStep} grouping key shared across all aggregation groupings,
     * derived from the (possibly offset-shifted) evaluation timestamp - so an {@code offset} shifts which samples
     * fall into each fixed output bucket without moving the buckets. {@code stepId} names the synthetic column.
     * The bucket of an instant query is the window the selectors of {@link #windowed} read.
     */
    private Alias emitStepBucketExpression(NameId stepId, Expression time, LogicalPlan branch) {
        Expression size;
        Expression start;
        Expression end;
        if (cmd.isInstantQuery()) {
            size = Literal.timeDuration(cmd.source(), cmd.resolveInstantQueryWindow(windowed(branch)));
            start = new Sub(cmd.source(), cmd.start(), size, configuration());
            end = cmd.end();
        } else {
            size = cmd.resolveTimeBucketSize();
            start = cmd.start().value() != null ? cmd.start() : Literal.dateTime(cmd.source(), EPOCH_MIN);
            end = cmd.end().value() != null ? cmd.end() : Literal.dateTime(cmd.source(), EPOCH_MAX);
        }
        var tstep = new TStep(size.source(), size, start, end, time, configuration());
        return new Alias(tstep.source(), cmd.stepColumnName(), tstep, stepId);
    }

    /**
     * The plan whose selectors give the window a {@code branch} reads. An instant query evaluates every branch on its own, as
     * Prometheus does: a range selector of one operand neither widens nor narrows what another looks back for. Otherwise the
     * branches share the widest window of the command.
     */
    private LogicalPlan windowed(LogicalPlan branch) {
        return cmd.isInstantQuery() ? branch : cmd.promqlPlan();
    }

    private boolean canCreateStepBucket() {
        if (cmd.timestamp() == null || cmd.timestamp().resolved() == false) {
            return cmd.isRangeQuery() == false || cmd.buckets() == null || cmd.buckets().value() == null;
        }
        return true;
    }

    private static List<Expression> groupings(Expression step, List<? extends NamedExpression> keys) {
        var groupings = new ArrayList<Expression>(keys.size() + 1);
        groupings.add(step);
        groupings.addAll(keys);
        return groupings;
    }

    private static List<NamedExpression> aggregates(NamedExpression value, Attribute step, List<? extends NamedExpression> keys) {
        var aggregates = new ArrayList<NamedExpression>(keys.size() + 2);
        aggregates.add(value);
        aggregates.add(step);
        aggregates.addAll(keys);
        return aggregates;
    }

    /**
     * Flattens a left-associative top-level {@code or} chain into branches; branch 0 has the highest precedence. An {@code or}
     * with matching modifiers matches on its own labels, so it is a branch of its own.
     */
    private static void flattenUnion(LogicalPlan node, List<LogicalPlan> branches) {
        if (node instanceof VectorBinarySet setOp && setOp.op() == VectorBinarySet.SetOp.UNION && setOp.match() == VectorMatch.NONE) {
            flattenUnion(setOp.left(), branches);
            flattenUnion(setOp.right(), branches);
        } else {
            branches.add(node);
        }
    }

    /** PromQL drops series with missing data: filter out rows whose value is null (null label columns are valid). */
    private static LogicalPlan emitNullsFilter(Source source, LogicalPlan plan, Attribute value) {
        return new Filter(source, plan, new IsNotNull(value.source(), value));
    }

    // -- core --

    /**
     * The single value flowing through the compiler: a table - an ESQL plan together with its value, its step and its label
     * container. The container is an expression parents compose, as the value is: a raw table's is the series' own,
     * {@link TimeSeriesWithout} of the labels it leaves out, which the collapse groups by; an aggregated table's reads its
     * {@code _timeseries} column. Every node reads the labels it needs out of it with {@link TimeSeriesMetadataPath}, keeps or
     * leaves labels out with {@link TimeSeriesMetadataFilter} and writes them with {@link TimeSeriesMetadataSet}; the scalarize
     * rule turns what it can into columns. A table without labels, as a scalar, has none.
     */
    public record IntermediateResult(
        /* Output ESQL plan: the source relation (cmd.child()) with this node's operators stacked on top. */
        LogicalPlan plan,
        /* The label container of the table's series, null where they have none. */
        Expression container,
        /* This node's numeric value: an expression mid-descent, a defined column once aggregated. */
        Expression value,
        /* The step column. */
        Attribute step,
        /* Label matcher predicate; flows up until pushed to the relation or folded into an aggregate filter. */
        Expression pendingFilter,
        /* The translator tracks what it built instead of inspecting the plan. */
        Kind kind
    ) {
        /** The lifecycle of an intermediate result. A constant is always a finished (aggregation-free) local relation. */
        public enum Kind {
            BEFORE_INITIAL_AGGREGATE(false, false),
            AFTER_INITIAL_AGGREGATE(true, false),
            CONSTANT(true, true);

            /** A local relation needs no source filtering or aggregation. */
            public final boolean constant;
            /** Value expressions above this boundary must materialize before being consumed. */
            public final boolean afterInitialAggregation;

            Kind(boolean afterInitialAggregation, boolean constant) {
                this.afterInitialAggregation = afterInitialAggregation;
                this.constant = constant;
            }
        }

        /** A raw input whose value may still contain per-series aggregate expressions. */
        public IntermediateResult(LogicalPlan plan, Expression container, Expression value, Attribute step) {
            this(plan, container, value, step, null, Kind.BEFORE_INITIAL_AGGREGATE);
        }

        /** A raw input carrying a selector predicate until source filtering or aggregate assembly consumes it. */
        public IntermediateResult(LogicalPlan plan, Expression container, Expression value, Attribute step, Expression selectorFilter) {
            this(plan, container, value, step, selectorFilter, Kind.BEFORE_INITIAL_AGGREGATE);
        }

        /** This table rebuilt around a new plan, container and value, keeping its other properties. */
        public IntermediateResult with(LogicalPlan plan, Expression container, Expression value) {
            return new IntermediateResult(plan, container, value, step, pendingFilter, kind);
        }

        /** The value as a defined column; only valid on a finished table. */
        public Attribute valueColumn() {
            return (Attribute) value;
        }
    }

    // -- helpers --

    /** Canonical label names in declaration order, without duplicates. */
    public static List<String> mapFinite(Collection<? extends Attribute> attributes) {
        return attributes.stream().map(TranslationContext::mapFinite).distinct().toList();
    }

    /** Label names ignore the physical field prefix used for Prometheus passthrough dimensions. */
    public static String mapFinite(Attribute attribute) {
        String name = attribute instanceof FieldAttribute field ? field.fieldName().string() : attribute.name();
        return name.startsWith(PROMETHEUS_LABELS_PREFIX) ? name.substring(PROMETHEUS_LABELS_PREFIX.length()) : name;
    }

    /** A missing label's reference, subsequently defined as null by its consumer. */
    public static Attribute mapToRef(String name) {
        return new ReferenceAttribute(Source.EMPTY, name, DataType.KEYWORD);
    }

    /** A null-valued column under the attribute's own name and id, typed like the attribute (keyword when unresolved). */
    public static Alias emitNullExpression(Attribute attribute) {
        var nullLiteral = new Literal(attribute.source(), null, attribute.resolved() ? attribute.dataType() : DataType.KEYWORD);
        return new Alias(attribute.source(), attribute.name(), nullLiteral, attribute.id());
    }

    /**
     * Finds a canonical label, preferring its backing field to a same-named bare reference. A metric field is not a label,
     * as a grouping by one drops it: where a metric takes a label's bare name, which the passthrough mapping of Prometheus
     * remote write lets it, the label is its dimension, and without one no series carries it.
     */
    public static Attribute find(List<Attribute> attributes, String label) {
        Attribute bareMatch = null;
        for (Attribute attribute : attributes) {
            if (mapFinite(attribute).equals(label) && (attribute instanceof FieldAttribute field && field.isMetric()) == false) {
                if (attribute.name().equals(label) == false) {
                    return attribute;
                }
                bareMatch = attribute;
            }
        }
        return bareMatch;
    }

    /**
     * A count is at least 1 for an element: {@code count} counts a group's series, {@code count_over_time} a series'
     * samples in the window, and a group or series with none is no element. Maps a count of 0 to null so the element
     * drops like any other without a value.
     */
    public static Expression zeroCountAsNull(Expression count) {
        Expression empty = new Equals(count.source(), count, new Literal(count.source(), 0L, DataType.LONG));
        return new Case(count.source(), empty, List.of(Literal.NULL, count));
    }

    /**
     * A range function over a series without a sample in the window has no element in Prometheus. A series can still
     * reach the aggregate without one: its rows carry only other fields, or an operand's matchers reject them inside an
     * aggregate shared with another operand. There {@code count_over_time} reads 0 and {@code present_over_time} false;
     * both map to null so the element drops like any other without a value.
     * <p>
     * {@code absent_over_time} is the mirror: it has an element only for a series without a sample, so only true stays.
     * A series the operand never selects reads true too - its matchers reject every row, or only another operand's metric
     * has values - so true stays only for a series the operand selects.
     */
    public static Expression emptyRangeAsNull(Expression function, Expression time) {
        if (function instanceof CountOverTime) {
            return zeroCountAsNull(function);
        }
        if (function instanceof PresentOverTime present) {
            return new Case(present.source(), present, List.of(Literal.TRUE, Literal.NULL));
        }
        if (function instanceof AbsentOverTime absent) {
            Expression absentFromSelected = new And(absent.source(), selectedBy(absent, time), absent);
            return new Case(absent.source(), absentFromSelected, List.of(Literal.TRUE, Literal.NULL));
        }
        return function;
    }

    /**
     * Whether the operand of {@code absent} reads a row of the series in the window; the operand's matchers apply once its
     * filter attaches to its time-series functions. A metric selector selects a series only where the metric has a value:
     * rows are read for every metric the aggregate references
     * ({@link org.elasticsearch.xpack.esql.optimizer.rules.logical.local.IgnoreNullMetrics}), so a row without a value of
     * this one can come from another operand's metric. For a metric field {@code absent} therefore never stays true.
     */
    private static Expression selectedBy(AbsentOverTime absent, Expression time) {
        if (absent.field() instanceof Attribute field && field.resolved() && field.isMetric()) {
            return new Not(absent.source(), absent);
        }
        return new PresentOverTime(absent.source(), time, Literal.TRUE, absent.window());
    }
}
