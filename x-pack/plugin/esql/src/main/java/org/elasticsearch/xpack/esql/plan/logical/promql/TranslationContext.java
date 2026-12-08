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
import org.elasticsearch.xpack.esql.core.expression.Expressions;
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
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToString;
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
import org.elasticsearch.xpack.esql.plan.logical.UnpackDims;
import org.elasticsearch.xpack.esql.plan.logical.join.AntiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult.Kind;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryComparison;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryOperator;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinarySet;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LiteralSelector;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Stream;

import static org.elasticsearch.xpack.esql.expression.predicate.Predicates.combineAndNullable;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlLabels.PROMETHEUS_LABELS_PREFIX;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.intersect;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.open;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.project;
import static org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch.Joining;

/**
 * Shared state and assembly helpers for one PromQL translation. Nodes own their lowering, while this context
 * preserves the existing schema bookkeeping, aggregation boundaries, and command finalization.
 */
public record TranslationContext(
    PromqlCommand cmd,
    AnalyzerContext analyzer,
    /* Alias for the step bucket expression used in all aggregation groupings. May be null for empty indices. */
    Alias stepBucketAlias,
    /* The columns the result subtree MUST expose. */
    TranslationSchema required,
    /* The current evaluation time (default: @timestamp). */
    Expression time,
    /* The roots of the label names in the queried indices, see AbstractTimeSeriesMetadataFunction#roots. */
    List<String> roots,
    /* The operators found to join their operands, by the columns required of them: one map for the whole translation. */
    Map<VectorBinaryOperator, Set<TranslationSchema>> joiningOperators
) {
    // Sentinel bounds for open-ended range queries (PROMQL step=X without explicit start/end): TStep requires explicit bounds,
    // so pass the widest representable range. EPOCH/MAX_MILLIS_BEFORE_9999 avoid time boundary handling in the engine.
    private static final Instant EPOCH_MIN = Instant.EPOCH;
    private static final Instant EPOCH_MAX = Instant.ofEpochMilli(DateUtils.MAX_MILLIS_BEFORE_9999);

    /** The prefix of the names of the columns the translation derives: the command's output column cannot take one. */
    private static final String RESERVED = "$prom_";

    /**
     * The name of a key derived from a label container to group by, as Prometheus calls the labels a node matches or ranks
     * within a signature. A key is not a label container: it stands beside the one it derives from until the node is done.
     */
    public static final String SIGNATURE = RESERVED + "sig";

    /** The name of the label container of all the labels of a series, under which the branches of a union line up. */
    private static final String LABELS = RESERVED + "labels";

    /**
     * Whether {@code name} is a column the translation keeps to itself where it uses the label container functions: the label
     * container, or a column it derives. A label written as a column of that name, as a relabel writes its destination,
     * would take its place.
     */
    public static boolean isReserved(String name) {
        return MetadataAttribute.isTimeSeriesAttributeName(name) || name.startsWith(RESERVED);
    }

    /** The command exposes every label of the result series: the full open label space. */
    public TranslationContext(PromqlCommand cmd, AnalyzerContext analyzer) {
        this(
            cmd,
            analyzer,
            null,
            open(),
            null,
            AbstractTimeSeriesMetadataFunction.roots(analyzer.indexResolution().values()),
            new IdentityHashMap<>()
        );
    }

    /**
     * The translation of a child whose result drops the metric name, as most Prometheus functions and operators do: every
     * packing the enclosing translation requires leaves {@code __name__} out, and a {@code __name__} it requires by name reads
     * as absent. With the label container functions on every source: where it stores no name the branches of an {@code or}
     * write the one they read where it is required, as Prometheus' series carry it.
     */
    public TranslationContext withoutMetricName() {
        if (enableTsMetaFunctions() == false) {
            return this;
        }
        return withRequired(TranslationSchema.subtract(required, List.of(LabelMatcher.NAME)));
    }

    /**
     * A child's {@code result} as the node dropping the metric name exposes it: the {@code __name__} column and every packing
     * holding {@code __name__} leave its schema, whatever the child kept to compute its value - a {@code topk} below ranks by
     * the full series identity. The upward counterpart of {@link #withoutMetricName()}.
     */
    public IntermediateResult withoutMetricName(IntermediateResult result) {
        return withoutMetricName(result, List.of());
    }

    /**
     * {@link #withoutMetricName(IntermediateResult)} for a node dropping the name of the series of {@code operands}: where one
     * holds a union of different metrics, each branch's series carry their own name, which may be all that keeps two of them
     * apart, as a name of its own does.
     */
    public IntermediateResult withoutMetricName(IntermediateResult result, List<LogicalPlan> operands) {
        if (enableTsMetaFunctions() == false) {
            return result;
        }
        TranslationSchema schema = intersect(result.schema(), List.of(LabelMatcher.NAME));
        assert result.schema().isOpen() == false || required.isOpen() == false || schema.isOpen()
            : "invariant: a child translated without the metric name must carry a packing without it when one is required, got "
                + result.schema();
        // A metric name that is a label of its own, as a relabel writes one and a by (__name__) outputs one, or the names of the
        // branches of a union of metrics, may be all that kept two series apart, which then share a label set. The check reads
        // the labels the table holds, before it is narrowed to the ones the enclosing translation asks for.
        boolean ownLabel = result.kind().afterInitialAggregation
            && (result.schema().labels().contains(LabelMatcher.NAME) || operands.stream().anyMatch(PromqlCommand::holdsUnionOfMetrics));
        return reshape(ownLabel ? unique(result, List.of(LabelMatcher.NAME)) : result, schema);
    }

    /**
     * {@code table} under the narrower {@code schema}. With the label container functions a table carries one label container,
     * the finest packing of its schema: when the finest packing changes, the container is rewritten to leave the further labels
     * out and replaces the one it came from, and when no packing is left it is dropped. A raw table has no container yet; its
     * collapse builds the right one.
     */
    private IntermediateResult reshape(IntermediateResult table, TranslationSchema schema) {
        Set<String> from = table.schema().finestSkip();
        Set<String> to = schema.finestSkip();
        Attribute container = from == null ? null : packed(table, from);
        if (enableTsMetaFunctions() == false || container == null || to != null && to.equals(from)) {
            return table.with(table.plan(), schema, table.value());
        }
        if (to == null) {
            var output = new ArrayList<NamedExpression>(table.plan().output());
            output.remove(container);
            return table.with(new Project(cmd.source(), table.plan(), output), schema, table.value());
        }
        NamedExpression packing = packing(table, to);
        assert packing instanceof Alias : "invariant: packing " + to + " must be derived from the container " + from;
        LogicalPlan plan = new Eval(cmd.source(), table.plan(), List.of((Alias) packing));
        var output = new ArrayList<NamedExpression>(plan.output());
        output.remove(container);
        return table.with(new Project(cmd.source(), plan, output), schema, table.value());
    }

    /**
     * Whether results drop the metric name as Prometheus does: only a source storing it as a dimension holds one to drop, or
     * the series of a query whose relabel writes one, and only with the label container functions, as an {@code or} matches
     * its branches on the labels without it.
     */
    public boolean dropsMetricName() {
        return (cmd.storesMetricName() || cmd.writesMetricName()) && enableTsMetaFunctions();
    }

    /** Translate an independent child without changing the enclosing branch's timing or aggregation state. */
    public TranslationContext withRequired(TranslationSchema childRequired) {
        return new TranslationContext(cmd, analyzer, stepBucketAlias, childRequired, time, roots, joiningOperators);
    }

    /**
     * Whether {@code operator} is known to join its operands under the columns required here. An operator composed over an
     * aggregate its operands share learns only from its translated operands that they share none, and the join it falls back to
     * translates them again, as pipelines of their own. Each operator below meets the same question in each of the two
     * translations, so without this memory every operator of a chain translates its operand twice and the work doubles with
     * each operand. The outcome depends on the operator and on the columns required of it alone.
     */
    public boolean joins(VectorBinaryOperator operator) {
        return joiningOperators.getOrDefault(operator, Set.of()).contains(required);
    }

    /** Remembers that {@code operator} joins its operands under the columns required here, see {@link #joins}. */
    public void joining(VectorBinaryOperator operator) {
        joiningOperators.computeIfAbsent(operator, o -> new HashSet<>()).add(required);
    }

    /**
     * Dispatches to the node that owns the translation. The source relation is the leaf of the produced ES|QL subtree;
     * requirements travel down the PromQL tree and intermediate results travel back up.
     */
    public IntermediateResult translate(LogicalPlan node) {
        if (node instanceof PromqlPlan promql) {
            IntermediateResult table = promql.translate(this);
            assert enableTsMetaFunctions() == false || labelContainers(table.plan()).size() <= 1
                : "invariant: a table carries at most one label container, got " + labelContainers(table.plan()) + " from " + node;
            return table;
        }
        throw new QlIllegalArgumentException("Unsupported PromQL plan node: {}", node);
    }

    public Configuration configuration() {
        return analyzer.configuration();
    }

    /**
     * The labels a {@code without (labels)} over {@code child} leaves out: the listed ones and the metric name, which
     * Prometheus drops from every {@code without} grouping, where the child can hold one: the source stores it, the child
     * outputs a label of that name, or, with the label container functions, the branches of an {@code or} below write it.
     */
    public List<String> withoutLabels(List<String> labels, LogicalPlan child) {
        boolean holdsMetricName = cmd.storesMetricName()
            || enableTsMetaFunctions()
            || child.output().stream().anyMatch(attribute -> LabelMatcher.NAME.equals(mapFinite(attribute)));
        if (holdsMetricName == false || labels.contains(LabelMatcher.NAME)) {
            return labels;
        }
        return Stream.concat(labels.stream(), Stream.of(LabelMatcher.NAME)).toList();
    }

    /**
     * Whether the translation may read and rewrite labels in a {@code _timeseries} with the label container functions: only
     * in a snapshot build, and only when every node knows them. See {@link PromqlCommand#enableTsMetaFunctions}.
     */
    public boolean enableTsMetaFunctions() {
        return PromqlCommand.enableTsMetaFunctions(analyzer.minimumVersion());
    }

    public Attribute stepAttr() {
        return stepBucketAlias != null ? stepBucketAlias.toAttribute() : cmd.stepAttribute();
    }

    /**
     * The step a function of the evaluation time, as {@code time()}, reads. A branch translated on its own defines its step
     * under an id of its own, so with the label container functions it is the step of this branch; without them it is the
     * command's, which only the top branch defines. The reference is typed whether or not the step is bound yet, as the
     * functions reading it ask for its type.
     */
    public Attribute evaluationStep() {
        Attribute step = cmd.stepAttribute();
        return enableTsMetaFunctions() && stepBucketAlias != null ? step.withId(stepBucketAlias.id()) : step;
    }

    /** Translates one merge branch with its own step bucket and evaluation time. */
    public IntermediateResult translateIntermediate(LogicalPlan branch, NameId stepId, NameId valueId) {
        Expression branchTime = cmd.collectEvaluationTimestampForBranch(branch);
        Alias step = canCreateStepBucket() ? emitStepBucketExpression(stepId, branchTime, branch) : null;
        var run = new TranslationContext(cmd, analyzer, step, required, branchTime, roots, joiningOperators);
        return run.translateIntermediate(branch, valueId);
    }

    /** Finishes the command, including independently translated union branches and the declared output projection. */
    public LogicalPlan translateFinal() {
        if (enableTsMetaFunctions() && cmd.valueColumnName().startsWith(RESERVED)) {
            // A column the translation derives stands beside the value while a node works: a value of its name would shadow it.
            throw new VerificationException("column name [{}] is reserved [{}]", cmd.valueColumnName(), cmd.sourceText());
        }
        if (cmd.promqlPlan() instanceof VectorBinaryOperator op) {
            VectorMatch match = op.match();
            if (match.filter() != VectorMatch.Filter.NONE || match.grouping() != Joining.NONE) {
                IntermediateResult matched = op.translateMatched(this);
                return doTranslateFinal(emitTimeSeriesAlias(matched, new NameId()), false);
            }
        }

        // `or` is the only set operator that adds rows (more series), requiring a top-level multi-branch `UnionAll` that
        // cannot compose as a single-value sub-expression.
        // PromQL `or` is left-associative, so flatten the top-level chain into independent branches.
        var branches = new ArrayList<LogicalPlan>();
        if (cmd.flattensUnion(enableTsMetaFunctions())) {
            flattenUnion(cmd.promqlPlan(), branches);
        }

        if (branches.size() <= 1) {
            IntermediateResult intermediateResult = translateIntermediate(cmd.promqlPlan(), cmd.stepId(), cmd.valueId());
            // A fresh id: the command projection binds the declared _timeseries to it by name.
            LogicalPlan plan = emitTimeSeriesAlias(intermediateResult, new NameId());
            return doTranslateFinal(plan, intermediateResult.kind().constant);
        }
        // Compile every branch as its own module (own step/value ids, own shifted evaluation timestamp), then link.
        var intermediateResultPlan = doTranslateUnion(
            branches,
            branches.stream().map(b -> translateIntermediate(b, new NameId(), new NameId())).toList()
        );
        return doTranslateFinal(intermediateResultPlan, false);
    }

    /* Shared by every `final` translation root */
    private LogicalPlan doTranslateFinal(LogicalPlan plan, boolean localRelation) {
        plan = emitNullsFilter(cmd.source(), emitFinalProjection(plan), cmd.valueAttribute());
        return localRelation ? plan : emitByStepFilter(plan);
    }

    /**
     * The label containers {@code plan} outputs. With the label container functions a table carries one, as
     * {@code _timeseries}: a node changing its labels replaces it rather than adding another. A label container is
     * {@code _timeseries} or a value derived from one by leaving labels out of it or writing labels into it. A node may hold
     * more of them while it works, as a key to group by or the containers of the operands it joins, but not in its result.
     */
    private static List<Attribute> labelContainers(LogicalPlan plan) {
        Set<NameId> derived = new HashSet<>();
        plan.forEachUp(node -> node.forEachExpression(Alias.class, alias -> {
            if (isLabelContainer(alias.child(), derived)) {
                derived.add(alias.id());
            }
        }));
        return plan.output().stream().filter(attribute -> isLabelContainer(attribute, derived)).toList();
    }

    private static boolean isLabelContainer(Expression expression, Set<NameId> containers) {
        return switch (expression) {
            case Attribute attribute -> containers.contains(attribute.id()) || MetadataAttribute.isTimeSeriesAttribute(attribute);
            case TimeSeriesWithout without -> true;
            case TimeSeriesMetadataFilter filter -> true;
            case TimeSeriesMetadataSet set -> true;
            default -> false;
        };
    }

    /**
     * A finished table exposes its packing under the canonical {@code _timeseries} name. Packings travel under
     * their derived names so nodes can tell them apart; the one surviving at a root is whatever the enclosing
     * regroups left, and the command declares it as {@code _timeseries}. With the label container functions it is
     * the label container of the labels not output as columns, in the form the source holds it, and the table already
     * carries it as {@code _timeseries}.
     */
    private LogicalPlan emitTimeSeriesAlias(IntermediateResult table, NameId id) {
        Set<String> skip = table.schema().finestSkip();
        if (skip == null || (skip.isEmpty() && enableTsMetaFunctions() == false)) {
            return table.plan();
        }
        Attribute packed = packed(table, skip);
        assert packed != null : "invariant: packing " + skip + " must be carried by the finished table, got " + table.plan().output();
        Expression value = packed;
        if (enableTsMetaFunctions()) {
            // A label the table outputs as a column of its own is left out of _timeseries, so each label shows once; a
            // sort_by_label key is a column only to sort by. A label the command outputs that the table holds in its packing
            // alone stays there.
            var sortKeys = new HashSet<String>();
            for (SortByLabelFunction sort : cmd.promqlPlan().collect(SortByLabelFunction.class)) {
                sort.usableSortLabels().forEach(label -> sortKeys.add(mapFinite(label)));
            }
            var promoted = new TreeSet<String>();
            for (Attribute attribute : cmd.output()) {
                String name = attribute.name();
                String label = mapFinite(attribute);
                if (MetadataAttribute.isTimeSeriesAttributeName(name) == false
                    && name.equals(cmd.valueColumnName()) == false
                    && name.equals(cmd.stepColumnName()) == false
                    && skip.contains(label) == false
                    && sortKeys.contains(label) == false
                    && find(table.plan().output(), label) != null) {
                    promoted.add(label);
                }
            }
            value = unset(packed, promoted.stream());
        }
        if (value == packed && (skip.isEmpty() || enableTsMetaFunctions())) {
            // The packing of every label is _timeseries itself, and no label is left out of it.
            return table.plan();
        }
        return new Eval(cmd.source(), table.plan(), List.of(new Alias(cmd.source(), MetadataAttribute.TIMESERIES, value, id)));
    }

    /**
     * Union combinator over independently translated tabular results.
     * {@link UnionAll} aligns columns by name and null-fills the missing ones, then
     * {@link TopNBy} keeps single row per {@code (step, labelset)} group ordered by incoming IR order.
     */
    private LogicalPlan doTranslateUnion(List<LogicalPlan> branches, List<IntermediateResult> intermediateResults) {
        // Already validated against max_branch_count_per_merge by PromqlCommand.verify.
        int maxBranches = analyzer.maxBranchCountPerMerge();
        assert intermediateResults.size() <= maxBranches
            : "invariant: merge branch count ["
                + intermediateResults.size()
                + "] must be <= the max_branch_count_per_merge limit ["
                + maxBranches
                + "]";

        if (enableTsMetaFunctions() && intermediateResults.stream().anyMatch(branch -> branch.schema().isOpen())) {
            return doTranslateContainerUnion(branches, intermediateResults);
        }
        var source = cmd.source();
        // The columns of the result, by label: the value, the step and the labels the command outputs.
        Set<String> declared = Set.copyOf(mapFinite(cmd.output()));
        var branchPlans = new ArrayList<LogicalPlan>(intermediateResults.size());
        var columnNamesByLabel = new HashMap<String, String>();
        // The packings a branch derives from its _timeseries, which already keys the series. Named by its schema, not by the
        // name prefix: a label may be named like one, as count_values("_timeseries$bucket", ...) outputs.
        var packings = new HashSet<String>();
        boolean someHoldSeries = branches.stream().anyMatch(branch -> holdsNoSeries(branch) == false);
        for (int i = 0; i < intermediateResults.size(); i++) {
            // Drop null-valued rows per branch so an absent left side does not shadow a present right side.
            var ir = intermediateResults.get(i);
            for (Set<String> skip : ir.schema().skips()) {
                if (skip.isEmpty() == false && enableTsMetaFunctions() == false) {
                    packings.add(mapOpen(skip));
                }
            }
            if (enableTsMetaFunctions() && someHoldSeries && holdsNoSeries(branches.get(i))) {
                // A branch without series adds none: it leaves the union, as in the union of label containers below.
                continue;
            }
            NameId signatureId = null;
            if (enableTsMetaFunctions()) {
                // No branch carries a label container here: each matches on the container of its label columns, where an
                // empty label is an absent one, without the metric name, as Prometheus' or leaves it out.
                Alias signature = new Alias(source, SIGNATURE, unset(labels(ir), Stream.of(LabelMatcher.NAME)));
                ir = ir.with(new Eval(source, ir.plan(), List.of(signature)), ir.schema(), ir.value());
                signatureId = signature.id();
            }
            LogicalPlan branchPlan = emitNullsFilter(source, emitTimeSeriesAlias(ir, new NameId()), ir.valueColumn());
            branchPlan = alignLabelColumnNames(branchPlan, columnNamesByLabel);
            var branchTagExpression = new Alias(source, cmd.branchColumnName(), new Literal(source, i, DataType.INTEGER));
            LogicalPlan tagged = new Eval(source, branchPlan, List.of(branchTagExpression));
            // Each branch executes as an independent sub plan whose result pages cross an exchange, and the
            // consumer assumes their layout matches output() exactly. An Eval below (e.g. the value double-cast)
            // can name-shadow an existing column: the shadowed attribute leaves output() but its channel stays
            // in the page. An explicit projection pins the page layout to the branch output (see #158164).
            // It keeps the columns of the result, the signature the dedup keys on and the branch tag. A branch may carry more,
            // as the values of the operands of a binary operator between two aggregates or the labels a topk partitions by.
            // They are no part of a series: kept, they would key the dedup below, null in every other branch, and no row would
            // meet one of another branch.
            List<Attribute> columns = new ArrayList<>();
            for (Attribute attribute : tagged.output()) {
                if (attribute.id().equals(branchTagExpression.id())
                    || attribute.id().equals(signatureId)
                    || declared.contains(mapFinite(attribute))) {
                    columns.add(attribute);
                }
            }
            branchPlans.add(new Project(source, tagged, columns));
        }

        // The attribute ids chosen here are preserved by name when the analyzer later recomputes the UnionAll output,
        // so the groupings below remain valid. The command coda projects the synthetic branch tag away.
        List<Attribute> unionOutput = VectorBinarySet.unionOutputByName(branchPlans);
        var union = new UnionAll(source, branchPlans, unionOutput);

        // Left-preferring dedup: group by every column except the value and the branch tag, keep the lowest branch. With the
        // label container functions a series groups by its step and its signature, which holds every label it has, without
        // the metric name where results drop it, as Prometheus' or leaves it out: translateFinal flattens no operand
        // outputting it, so each holds one series per label set.
        var groupings = new ArrayList<Expression>();
        Attribute branchAttr = null;
        for (Attribute attr : unionOutput) {
            String name = attr.name();
            if (name.equals(cmd.branchColumnName())) {
                branchAttr = attr;
            } else if (enableTsMetaFunctions()) {
                if (name.equals(SIGNATURE) || name.equals(cmd.stepColumnName())) {
                    groupings.add(attr);
                }
            } else if (packings.contains(name) == false && name.equals(cmd.valueColumnName()) == false) {
                groupings.add(attr);
            }
        }
        var order = new Order(source, branchAttr, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        return new TopNBy(source, union, List.of(order), new Literal(source, 1, DataType.INTEGER), groupings);
    }

    /**
     * The union of branches of which one carries labels in a label container, with the label container functions. Its branches
     * carry the labels of one series in different ways: an aggregate by labels as columns, a selector in its container, a
     * {@code vector(...)} in neither. Lined up as they are, the same series would be two rows that differ in their columns,
     * and over a range two series, one for the steps each branch feeds. So every branch lines up as its value, its step and one
     * container of all its labels, and the result reads the labels the command declares out of that container and leaves the
     * others in {@code _timeseries}, as a join does: a series has the same columns whichever branch it comes from.
     */
    private LogicalPlan doTranslateContainerUnion(List<LogicalPlan> branches, List<IntermediateResult> intermediateResults) {
        var source = cmd.source();
        var branchPlans = new ArrayList<LogicalPlan>(intermediateResults.size());
        boolean someHoldSeries = branches.stream().anyMatch(branch -> holdsNoSeries(branch) == false);
        for (int i = 0; i < intermediateResults.size(); i++) {
            var ir = intermediateResults.get(i);
            if (someHoldSeries && holdsNoSeries(branches.get(i))) {
                // A branch without series, as absent of a constant, adds none: it leaves the union, which lines up the columns
                // of the branches it holds.
                continue;
            }
            Alias labels = new Alias(source, LABELS, withMetricName(labels(ir), branches.get(i)));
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
        // Left-preferring dedup: a series groups by its step and its signature, every label it has without the metric name, and
        // the lowest branch stays.
        Alias signature = new Alias(source, SIGNATURE, unset(labels, Stream.of(LabelMatcher.NAME)));
        LogicalPlan plan = new Eval(source, new UnionAll(source, branchPlans, unionOutput), List.of(signature));
        var order = new Order(source, branchAttr, Order.OrderDirection.ASC, Order.NullsPosition.LAST);
        List<Expression> groupings = List.of(step, signature.toAttribute());
        plan = new TopNBy(source, plan, List.of(order), new Literal(source, 1, DataType.INTEGER), groupings);
        plan = new Project(source, plan, List.of(value, step, labels));
        var declared = new TreeSet<String>();
        for (Attribute attribute : cmd.promqlPlan().output()) {
            if (MetadataAttribute.isTimeSeriesAttributeName(attribute.name()) == false) {
                declared.add(mapFinite(attribute));
            }
        }
        TranslationSchema wanted = new TranslationSchema(declared, required.skips());
        return emitTimeSeriesAlias(fromLabels(plan, labels, wanted, declared, value, step), new NameId());
    }

    /**
     * Whether {@code branch} has no series at any step, as {@code absent} of a constant has none. Its translation still lines
     * up as a column layout of its own, under the command's value and step, which would become the union's.
     */
    private static boolean holdsNoSeries(LogicalPlan branch) {
        return branch instanceof AbsentFunction absent && absent.holdsNoSeries();
    }

    /**
     * {@link UnionAll} aligns columns by name, but one label can travel under two column names: a stored label of a
     * passthrough mapping as its concrete field ({@code labels.job}) and a derived label under the bare label name
     * ({@code job}). Renames a branch's label column to the name an earlier branch used for the same label (see
     * {@link #mapFinite}), recording the names of labels first seen in this branch, so the union lines up and dedups one
     * column per label. A branch whose column names already agree is returned unchanged.
     */
    private LogicalPlan alignLabelColumnNames(LogicalPlan branch, Map<String, String> columnNamesByLabel) {
        List<Attribute> output = branch.output();
        Set<String> outputNames = null;
        List<Alias> renames = new ArrayList<>();
        for (Attribute attribute : output) {
            String name = columnNamesByLabel.putIfAbsent(mapFinite(attribute), attribute.name());
            if (name == null || name.equals(attribute.name())) {
                continue;
            }
            if (outputNames == null) {
                outputNames = new HashSet<>(Expressions.names(output));
            }
            if (outputNames.contains(name) == false) {
                renames.add(new Alias(attribute.source(), name, attribute));
            }
        }
        if (renames.isEmpty()) {
            return branch;
        }
        var projections = new ArrayList<NamedExpression>(output);
        for (Alias rename : renames) {
            projections.set(projections.indexOf(rename.child()), rename.toAttribute());
        }
        return new Project(cmd.source(), new Eval(cmd.source(), branch, renames), projections);
    }

    /**
     * Translates independent query fragment into intermediate result (IR).
     * Think of IR as table
     */
    private IntermediateResult translateIntermediate(LogicalPlan branch, NameId valueId) {
        IntermediateResult ir = doTranslateTryInline(translate(branch));

        var plan = ir.plan();
        var value = ir.value();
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
                IntermediateResult collapsed = collapse(ir.with(plan, ir.schema(), value), ir.schema(), value);
                plan = collapsed.plan();
                value = collapsed.value();
            }
            // With the label container functions the comparison filters in place, see VectorBinaryOperator#translateFilter.
            if (enableTsMetaFunctions() == false && branch instanceof VectorBinaryComparison comparison && comparison.filterMode()) {
                VectorMatch match = comparison.match();
                if ((match.filter() != VectorMatch.Filter.NONE || match.grouping() != Joining.NONE) == false) {
                    // Filter-mode comparison (metric > x): keep the left operand's value, filter rows by the comparison.
                    // A vector-matched comparison already applied its filter inside the join translation.
                    ToDouble right = new ToDouble(comparison.right().source(), ((LiteralSelector) comparison.right()).literal());
                    var condition = comparison.op().asFunction().create(comparison.source(), value, right, configuration());
                    plan = new Filter(comparison.source(), plan, condition);
                }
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
        return new IntermediateResult(plan, ir.schema(), valueAlias.toAttribute(), ir.step(), null, kind);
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
        return new IntermediateResult(plan, result.schema(), value, step, result.pendingFilter(), Kind.CONSTANT);
    }

    /**
     * Expressions compose lazily up the tree until they cross an aggregation boundary: once the plan below is
     * aggregated, the expression must materialize as the value column (an Eval) so parents reference it by attribute.
     */
    public IntermediateResult eval(IntermediateResult t, Expression value) {
        if (t.kind().afterInitialAggregation == false) {
            return t.with(t.plan(), t.schema(), value);
        }
        Alias alias = new Alias(value.source(), cmd.valueColumnName(), value);
        return t.with(new Eval(cmd.source(), t.plan(), List.of(alias)), t.schema(), alias.toAttribute());
    }

    /**
     * The table a {@code without} regroup exposes: the child columns surviving the dropped labels. Under a packed
     * column the labels are derived columns, so only those the enclosing translation asks for are carried; a finite
     * child keeps every remaining label because they are its label set.
     */
    public TranslationSchema regroupWithout(TranslationSchema child, List<String> keys) {
        TranslationSchema schema = intersect(child, keys);
        assert child.isOpen() == false || schema.isOpen()
            : "invariant: required [" + required + "] must declare a packed column excluding " + keys + ", got " + child;
        return schema.isOpen() ? project(schema, required.labels()) : schema;
    }

    /**
     * The initial aggregate: a raw table collapsed to one row per step and schema column by the innermost
     * {@link TimeSeriesAggregate}, {@code function} applied in it. Passing the table's own value collapses it as is.
     */
    public IntermediateResult collapse(IntermediateResult input, TranslationSchema schema, Expression function) {
        assert input.kind().afterInitialAggregation == false : "invariant: a collapse takes a raw table";
        Alias value = new Alias(function.source(), cmd.valueColumnName(), function);
        return table(emitCollapse(input, schema, value), input, schema, value);
    }

    /**
     * An aggregate over a collapsed table: regrouped by {@code schema} with {@code function} as the value. The regroup
     * packs its dimensions first when the schema is open or the operator asks for it ({@code packed}).
     */
    public IntermediateResult regroup(IntermediateResult input, TranslationSchema schema, boolean packed, Expression function) {
        assert input.kind().afterInitialAggregation : "invariant: a regroup takes a collapsed table";
        Alias value = new Alias(function.source(), cmd.valueColumnName(), function);
        return table(emitRegroup(input, schema, value, schema.isOpen() || packed), input, schema, value);
    }

    private static IntermediateResult table(LogicalPlan plan, IntermediateResult input, TranslationSchema schema, Alias value) {
        return new IntermediateResult(plan, schema, value.toAttribute(), input.step(), input.pendingFilter(), Kind.AFTER_INITIAL_AGGREGATE);
    }

    /**
     * The innermost aggregate owns the physical {@code _timeseries} grouping and materializes every packed column in
     * the schema over that column's own skip set.
     */
    private LogicalPlan emitCollapse(IntermediateResult input, TranslationSchema schema, Alias value) {
        Source source = cmd.promqlPlan().source();
        LogicalPlan plan = input.plan();
        boolean groupsBySeries = schema.isOpen() || schema.labels().isEmpty() == false;
        Expression agg = value.child();
        // TranslateTimeSeriesAggregate splits this node into two phases, replacing inner TimeSeriesAggregateFunctions
        // (e.g. LastOverTime) with references to phase-1 results; the phase-2 expression must remain a valid
        // AggregateFunction inside the Aggregate node:
        // Sum(LastOverTime(m)) -> Sum(ref) -- Sum survives, no wrap needed
        // LastOverTime(m) -> ref -- bare ref, needs Values(ref)
        // Mul(LastOverTime(m), 8) -> Mul(ref, 8) -- not an agg, needs Values(Mul(ref,8))
        // Guarded by groupsBySeries because without any series grouping (e.g. constants like vector(5))
        // TranslateTimeSeriesAggregate passes Literals straight to phase 1.
        boolean wrapWithValues = (agg instanceof AggregateFunction == false) || (agg instanceof TimeSeriesAggregateFunction);
        if (groupsBySeries && wrapWithValues) {
            value = value.replaceChild(new Values(agg.source(), agg));
        }

        // Every packing is materialized under its derived name, finest first, and every label the relation has is a
        // key too. Every column is functionally dependent on the finest packing, so grouping by all of them
        // preserves per-series granularity while making the full schema available to the surrounding query.
        // With the label container functions the finest packing is the table's one label container, as _timeseries: a node
        // needing a coarser one leaves more labels out of it where it uses it (see #packing).
        var groupKeys = new ArrayList<NamedExpression>();
        var outKeys = new ArrayList<NamedExpression>();
        var derived = new ArrayList<Alias>();
        Set<String> finest = null;
        for (Set<String> skip : finestFirst(schema.skips())) {
            if (finest != null && enableTsMetaFunctions()) {
                assert skip.containsAll(finest) : "invariant: packing " + skip + " must leave out the labels of " + finest;
                continue;
            }
            // A node dropping the metric name leaves it out of the packings it requires, which a relation mapping no __name__
            // holds for no series: the container keeps its identity there.
            List<Expression> excluded = skip.stream()
                .filter(label -> LabelMatcher.NAME.equals(label) == false || find(plan.output(), label) != null)
                .<Expression>map(label -> {
                    Attribute resolved = find(plan.output(), label);
                    return resolved != null ? resolved : mapToRef(label);
                })
                .toList();
            Alias packing = new Alias(source, packingName(skip), new TimeSeriesWithout(source, excluded));
            groupKeys.add(packing);
            outKeys.add(packing.toAttribute());
            if (finest == null) {
                finest = skip;
            }
        }
        for (String label : schema.labels()) {
            Attribute carrier = carrier(input, label);
            if (carrier != null) {
                groupKeys.add(carrier);
                outKeys.add(carrier);
            } else if (find(plan.output(), label) != null) {
                // the relation holds a label a node below dropped: absent from every series, like Prometheus
                derived.add(emitNullExpression(mapToRef(label)));
            }
        }

        LogicalPlan collapse = new TimeSeriesAggregate(
            source,
            plan,
            groupings(stepBucketAlias, groupKeys),
            aggregates(value, input.step(), outKeys),
            null,
            time,
            TimeSeriesAggregate.Origin.PROMQL_COMMAND,
            false
        );
        return derived.isEmpty() ? collapse : new Eval(source, collapse, derived);
    }

    /**
     * The packing of every label of {@code table} but {@code skip}: the table's own column for it, or null when it lacks
     * one. With the label container functions a table carries one label container, its finest packing, and every coarser
     * packing is that container with the further labels left out of it, defined where it is used in place of it.
     */
    public NamedExpression packing(IntermediateResult table, Set<String> skip) {
        Attribute carried = packed(table, skip);
        if (carried != null || enableTsMetaFunctions() == false) {
            return carried;
        }
        Set<String> finest = table.schema().finestSkip();
        Attribute container = finest == null ? null : packed(table, finest);
        if (container == null || skip.containsAll(finest) == false) {
            return null;
        }
        var extra = new TreeSet<>(skip);
        extra.removeAll(finest);
        return new Alias(cmd.source(), packingName(skip), unset(container, extra.stream()));
    }

    /**
     * The packing of every label of {@code table} but {@code skip} as a key to group by, beside the table's label container:
     * a node ranking within the key still outputs every label of the rows it keeps. With the label container functions a key
     * the table does not carry is derived from its one label container under a name of its own, where {@link #packing}
     * defines it in place of the container.
     */
    public NamedExpression signature(IntermediateResult table, Set<String> skip) {
        NamedExpression packing = packing(table, skip);
        return packing instanceof Alias derived ? new Alias(derived.source(), SIGNATURE, derived.child()) : packing;
    }

    /**
     * The name the packing of every label but {@code skip} travels under. With the label container functions a table carries
     * one label container, always as {@code _timeseries}: a node leaving more labels out of it replaces it.
     */
    private String packingName(Set<String> skip) {
        return enableTsMetaFunctions() ? MetadataAttribute.TIMESERIES : mapOpen(skip);
    }

    /** The attribute carrying the packing of every label of {@code table} but {@code skip}, or null when the table lacks it. */
    public Attribute packed(IntermediateResult table, Set<String> skip) {
        if (enableTsMetaFunctions() && skip.equals(table.schema().finestSkip()) == false) {
            return null;
        }
        return table.packed(packingName(skip));
    }

    /**
     * The column carrying {@code label} in {@code input}, or null when the table lacks it. A node dropping the metric name
     * leaves {@code __name__} in the plan below - the relation still holds it, or the column of a relabel that wrote one -
     * but not in its schema; it reads as absent.
     */
    public Attribute carrier(IntermediateResult input, String label) {
        if (LabelMatcher.NAME.equals(label) && enableTsMetaFunctions() && input.schema().holds(label) == false) {
            return null;
        }
        return input.label(label);
    }

    /**
     * The label container of every label of a finished table: its finest packing - every label but the ones the
     * table leaves out - or no label at all, with each label column written over it, as a column can hold a value the
     * packing does not (a relabel writes one) and a null column is an absent label.
     */
    public Expression labels(IntermediateResult table) {
        Source source = cmd.source();
        Set<String> finest = table.schema().finestSkip();
        Expression labels = finest == null ? Literal.keyword(source, "{}") : packed(table, finest);
        for (String label : table.schema().labels()) {
            Attribute column = table.label(label);
            Expression value = column == null ? new Literal(source, null, DataType.KEYWORD)
                : DataType.isString(column.dataType()) ? column
                : new ToString(source, column, configuration());
            labels = new TimeSeriesMetadataSet(source, labels, Literal.keyword(source, labelName(label)), value, labelPath(label), roots);
        }
        return labels;
    }

    /**
     * {@code labels} of the series of {@code branch}, an operand of an {@code or}, with the metric name they carry in Prometheus,
     * where the enclosing translation requires it: the operands of one {@code or} carry different ones, which a source storing
     * none, as where the metric is a field, does not hold. Unchanged where the name is not required, or not known, as where
     * the branch drops it or its own labels hold one.
     */
    public Expression withMetricName(Expression labels, LogicalPlan branch) {
        String name = required.holds(LabelMatcher.NAME) ? PromqlLabels.metricName(branch) : null;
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
     * A finished table over {@code plan}, whose labels are the label container {@code labels}: every label column {@code wanted}
     * names reads its values out of it, and its finest packing, the table's one label container, leaves its labels out of
     * it in place of {@code labels}. The {@code promoted} labels, the ones a node declares as its own columns, stand beside
     * the packing of every other label, which takes the place of a whole-label-set packing, so a label shows once. Where
     * another packing is asked for too, the container keeps the labels that one holds. Where {@code wanted} asks for no
     * packing the table carries no label container, only its label columns.
     */
    public IntermediateResult fromLabels(
        LogicalPlan plan,
        Attribute labels,
        TranslationSchema wanted,
        Set<String> promoted,
        Attribute value,
        Attribute step
    ) {
        Source source = cmd.source();
        var columns = new ArrayList<Alias>();
        var skips = new LinkedHashSet<Set<String>>();
        for (Set<String> skip : wanted.skips()) {
            skips.add(skip.isEmpty() ? promoted : skip);
        }
        if (skips.isEmpty() == false) {
            // The one label container serves every packing asked for, each leaving more labels out of it: it leaves out only
            // the labels all of them do. A topk without over a match asks for two that neither holds the labels of the other.
            Set<String> finest = new TreeSet<>(skips.iterator().next());
            skips.forEach(finest::retainAll);
            skips.add(finest);
            columns.add(new Alias(source, packingName(finest), unset(labels, finest.stream())));
        }
        for (String label : wanted.labels()) {
            columns.add(
                new Alias(source, label, new TimeSeriesMetadataPath(source, labels, Literal.keyword(source, labelName(label)), roots))
            );
        }
        LogicalPlan evaluated = new Eval(source, plan, columns);
        var output = new ArrayList<NamedExpression>(evaluated.output());
        output.remove(labels);
        return new IntermediateResult(
            new Project(source, evaluated, output),
            new TranslationSchema(wanted.labels(), skips),
            value,
            step,
            null,
            Kind.AFTER_INITIAL_AGGREGATE
        );
    }

    /**
     * How Prometheus fails a {@code group_left} or {@code group_right} match that leaves two series of one match group with
     * one label set.
     */
    public static final String DUPLICATE_MATCH = "multiple matches for labels: grouping labels must ensure unique matches";

    /** How Prometheus fails a vector holding one label set twice, as a relabel or a dropped metric name may leave it. */
    public static final String DUPLICATE_LABELSET = "vector cannot contain metrics with the same labelset";

    /**
     * {@code plan} failing the query with {@code message} where two of its series share a label set at a step, as Prometheus
     * fails a result vector holding one label set twice, with Prometheus' own text for the node that checks:
     * {@link #DUPLICATE_MATCH} for a match, {@link #DUPLICATE_LABELSET} for a relabel or a dropped metric name. {@code labels}
     * are the columns the label set reads from.
     */
    public static LogicalPlan uniqueSeries(Source source, LogicalPlan plan, Attribute step, List<Attribute> labels, String message) {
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
     * it. The check reads every other label of a series: the table's label columns, with its packing when it has one. A
     * label the packing leaves out without a column for it is one a node below dropped, so no series holds it. A row
     * without a value is no series and leaves the table here, before the check reads it: an operator folded over two
     * metrics holds one for each series of one metric alone.
     */
    private IntermediateResult unique(IntermediateResult table, List<String> dropped) {
        Source source = cmd.source();
        LogicalPlan plan = new Filter(source, table.plan(), new IsNotNull(source, table.value()));
        var labels = new ArrayList<Attribute>();
        Set<String> finest = table.schema().finestSkip();
        Attribute packing = finest == null ? null : packed(table, finest);
        if (packing != null) {
            Expression kept = unset(packing, dropped.stream().filter(label -> finest.contains(label) == false));
            if (kept == packing) {
                labels.add(packing);
            } else {
                Alias key = new Alias(source, SIGNATURE, kept);
                plan = new Eval(source, plan, List.of(key));
                labels.add(key.toAttribute());
            }
        }
        for (String label : table.schema().labels()) {
            Attribute column = dropped.contains(label) ? null : table.label(label);
            if (column != null) {
                labels.add(column);
            }
        }
        // The keys the check derives are no columns of the table: a union above would group its branches by them.
        LogicalPlan unique = uniqueSeries(source, plan, table.step(), labels, DUPLICATE_LABELSET);
        return table.with(new Project(source, unique, table.plan().output()), table.schema(), table.value());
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
     * Regroups an already-aggregated table. Every regroup first resolves its physical schema and null-fills missing
     * grouping columns. A packed regroup additionally packs dimensions before aggregation to prevent multi-valued
     * dimensions from splitting rows and double-counting, then unpacks them afterwards.
     */
    private LogicalPlan emitRegroup(IntermediateResult input, TranslationSchema schema, Alias value, boolean requiresPacking) {
        Source source = cmd.source();
        Attribute step = input.step();
        LogicalPlan plan = input.plan();
        if (value.child() instanceof AggregateFunction == false) {
            value = value.replaceChild(new Values(value.child().source(), value.child()));
        }
        List<Attribute> available = plan.output();

        var defined = new ArrayList<Alias>();
        var keys = new ArrayList<Attribute>();
        for (Set<String> skip : finestFirst(schema.skips())) {
            NamedExpression packing = packing(input, skip);
            assert packing != null : "invariant: packing " + skip + " must be carried by the child";
            if (packing instanceof Alias alias) {
                defined.add(alias);
            }
            keys.add(packing.toAttribute());
            if (enableTsMetaFunctions()) {
                // the finest packing is the result's one label container
                break;
            }
        }
        for (String label : schema.labels()) {
            Attribute carrier = carrier(input, label);
            if (carrier == null) {
                // a declared label the child lacks is absent from every series: grouped under null, like Prometheus
                defined.add(emitNullExpression(mapToRef(label)));
                carrier = defined.getLast().toAttribute();
            }
            keys.add(carrier);
        }

        if (defined.isEmpty() == false) {
            plan = new Eval(source, plan, defined);
        }

        if (requiresPacking == false) {
            return new Aggregate(source, plan, groupings(step, keys), aggregates(value, step, keys));
        }
        // TranslateTimeSeriesAggregate unpacks the inner TSA's dimensions and this regroup re-packs them.
        if (keys.isEmpty()) {
            return new Aggregate(source, plan, groupings(step, List.of()), aggregates(value, step, List.of()));
        }
        Attribute packedAttribute = PackDims.newPackedAttribute(source);
        PackDims packDims = new PackDims(source, plan, keys, packedAttribute);
        Alias packedGrouping = PackDims.newPackedGrouping(source, packedAttribute);
        Aggregate agg = new Aggregate(
            source,
            packDims,
            groupings(step, List.of(packedGrouping)),
            aggregates(value, step, List.of(packedGrouping.toAttribute()))
        );
        List<Attribute> unpackedDims = keys.stream()
            .<Attribute>map(
                dim -> new ReferenceAttribute(dim.source(), null, dim.name(), dim.dataType().noText(), Nullability.TRUE, dim.id(), false)
            )
            .toList();
        UnpackDims unpackDims = new UnpackDims(source, agg, packedGrouping.toAttribute(), unpackedDims);
        List<NamedExpression> projections = new ArrayList<>(List.of(value.toAttribute(), step));
        projections.addAll(unpackedDims);
        return new Project(source, unpackDims, projections);
    }

    /** Projects the plan to the command's declared output, re-aliasing columns that match by name but not by id. */
    private LogicalPlan emitFinalProjection(LogicalPlan plan) {
        var lookupMap = new HashMap<String, Attribute>();
        for (var attr : plan.output()) {
            lookupMap.put(attr.name(), attr);
        }
        // Under a passthrough mapping the plan carries the concrete field (`labels.job`) while the command declares
        // the label alone, so fall back to the canonical name.
        for (var attr : plan.output()) {
            lookupMap.putIfAbsent(mapFinite(attr), attr);
        }
        var projected = new ArrayList<>(cmd.output());
        var evals = new ArrayList<Alias>();
        for (int i = 0; i < projected.size(); i++) {
            var attr = projected.get(i);
            var lookupAttr = lookupMap.get(attr.name());
            if (lookupAttr != null && lookupAttr.semanticEquals(attr) == false) {
                var alias = new Alias(lookupAttr.source(), attr.name(), lookupAttr, attr.id());
                evals.add(alias);
                projected.set(i, alias.toAttribute());
            }
        }
        if (evals.isEmpty() == false) {
            plan = new Eval(cmd.source(), plan, evals);
        }
        return new Project(cmd.source(), plan, projected);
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
     * The plan whose selectors give the window a {@code branch} reads. With the label container functions an instant query
     * evaluates every branch on its own, as Prometheus does: a range selector of one operand neither widens nor narrows what
     * another looks back for. Otherwise the branches share the widest window of the command.
     */
    private LogicalPlan windowed(LogicalPlan branch) {
        return cmd.isInstantQuery() && enableTsMetaFunctions() ? branch : cmd.promqlPlan();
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
     * The single value flowing through the compiler: a table - an ESQL plan together with its defined columns. The
     * {@link TranslationSchema} names the label columns and the plan carries them; value and step are the two
     * columns every table has. Every AST node translates to one and the stitching operations (joins, unions,
     * regroups, the command coda) compose them by their declared columns. Mid-descent the value is a (possibly not
     * yet materialized) expression parents compose into larger expressions; a finished table's value is a defined
     * column ({@link #valueColumn()}).
     */
    public record IntermediateResult(
        /* Output ESQL plan: the source relation (cmd.child()) with this node's operators stacked on top. */
        LogicalPlan plan,
        /* The label columns this subtree exposes; the plan carries them under their canonical or derived names. */
        TranslationSchema schema,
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
        public IntermediateResult(LogicalPlan plan, TranslationSchema schema, Expression value, Attribute step) {
            this(plan, schema, value, step, null, Kind.BEFORE_INITIAL_AGGREGATE);
        }

        /** A raw input carrying a selector predicate until source filtering or aggregate assembly consumes it. */
        public IntermediateResult(LogicalPlan plan, TranslationSchema schema, Expression value, Attribute step, Expression selectorFilter) {
            this(plan, schema, value, step, selectorFilter, Kind.BEFORE_INITIAL_AGGREGATE);
        }

        /** This table rebuilt around a new plan, schema and value, keeping its other properties. */
        public IntermediateResult with(LogicalPlan plan, TranslationSchema schema, Expression value) {
            return new IntermediateResult(plan, schema, value, step, pendingFilter, kind);
        }

        /** The value as a defined column; only valid on a finished table. */
        public Attribute valueColumn() {
            return (Attribute) value;
        }

        /** The attribute carrying a label in this table's plan, or null when the table lacks it. */
        public Attribute label(String name) {
            return find(plan.output(), name);
        }

        /**
         * The attribute carrying a packing in this table's plan, or null when the table lacks it. Looked up by its column name,
         * not as a label: a label of the same name, as {@code labels._timeseries}, is not the packing.
         */
        private Attribute packed(String name) {
            for (Attribute attribute : plan.output()) {
                if (attribute.name().equals(name)) {
                    return attribute;
                }
            }
            return null;
        }
    }

    // -- helpers --

    /** The canonical name exposed at a finished command's boundary. */
    public static String mapOpen() {
        return mapOpen(Set.of());
    }

    /** The existing internal name distinguishing packings with different exclusions. */
    public static String mapOpen(Set<String> skip) {
        return MetadataAttribute.TIMESERIES + (skip.isEmpty() ? "" : "$" + String.join("$", new TreeSet<>(skip)));
    }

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

    /** The skip sets of a schema ordered finest first: the grain-fixing packing leads, coarser variants follow. */
    public static List<Set<String>> finestFirst(Set<Set<String>> skips) {
        return skips.stream().sorted(Comparator.comparingInt(Set::size)).toList();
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
