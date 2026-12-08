/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql.operator;

import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Expressions;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.UnresolvedAttribute;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.expression.function.grouping.TimeSeriesWithout;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.function.scalar.nulls.Coalesce;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataFilter;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataPath;
import org.elasticsearch.xpack.esql.expression.function.scalar.timeseries.TimeSeriesMetadataSet;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.parser.promql.PromqlLogicalPlanBuilder;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnionAll;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.promql.AcrossSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.AcrossSeriesReduction;
import org.elasticsearch.xpack.esql.plan.logical.promql.CountValuesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.MetadataManipulationFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlDataType;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlLabels;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.ScalarConversionFunction;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult.Kind;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LiteralSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Selector;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

import static org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction.withFilter;
import static org.elasticsearch.xpack.esql.expression.predicate.Predicates.combineAndNullable;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlDataType.SCALAR;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlPlan.getType;
import static org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch.Joining;

public abstract sealed class VectorBinaryOperator extends BinaryPlan implements PromqlPlan permits VectorBinarySet, VectorBinaryComparison,
    VectorBinaryArithmetic {

    private final VectorMatch match;
    private final boolean dropMetricName;
    private final BinaryOp binaryOp;
    private volatile List<Attribute> output;

    /**
     * Underlying binary operation (e.g. +, -, *, /, etc.) being performed
     * on the actual values of the vectors.
     */
    public interface BinaryOp {
        String name();

        ScalarFunctionFactory asFunction();
    }

    public interface ScalarFunctionFactory {
        Function create(Source source, Expression left, Expression right, Configuration configuration);
    }

    protected VectorBinaryOperator(
        Source source,
        LogicalPlan left,
        LogicalPlan right,
        VectorMatch match,
        boolean dropMetricName,
        BinaryOp binaryOp
    ) {
        super(source, left, right);
        this.match = Objects.requireNonNull(match, "match must be VectorMatch.NONE rather than null");
        this.dropMetricName = dropMetricName;
        this.binaryOp = binaryOp;
    }

    /** The declared vector matching; {@link VectorMatch#NONE} - never null - when the operator declares none. */
    public VectorMatch match() {
        return match;
    }

    public boolean dropMetricName() {
        return dropMetricName;
    }

    public BinaryOp binaryOp() {
        return binaryOp;
    }

    @Override
    public List<Attribute> output() {
        if (output == null) {
            output = computeOutputAttributes();
        }
        return output;
    }

    /**
     * Whether the operand is a scalar. A {@code scalar()} of a metric no index maps is one too: it stays unresolved until the
     * analyzer nulls the metric, after the translation, and is a scalar by its type alone.
     */
    private boolean returnsScalar(LogicalPlan operand) {
        return getType(operand) == SCALAR;
    }

    private List<Attribute> computeOutputAttributes() {
        // Between an instant vector and a scalar,
        // the operator is applied to the value of every data sample in the vector.
        // Therefore, we're returning any grouping attributes (like those created for by (...) and _timeseries) from the vector.
        // If both the left and right are a scalar, this works, too
        // as both outputs will be empty (scalars don't have any grouping attributes).
        if (returnsScalar(left())) {
            return dropMetricName ? PromqlLabels.withoutMetricName(right().output()) : right().output();
        }
        if (returnsScalar(right())) {
            return dropMetricName ? PromqlLabels.withoutMetricName(left().output()) : left().output();
        }
        Set<String> outputLabels;
        // Labels the translation guarantees as result columns even when no operand declares them as attributes (an
        // operand can be opaque - its identity packed into `_timeseries` - and the translation materializes or
        // null-fills the columns): the match keys named by on(...) and the group modifier labels. Ones that resolve
        // against neither operand are declared as synthesized references.
        Set<String> guaranteed = new HashSet<>();
        List<Attribute> leftAttrs = left().output();
        List<Attribute> rightAttrs = right().output();
        Set<String> leftLabels = extractLabelNames(leftAttrs);
        Set<String> rightLabels = extractLabelNames(rightAttrs);
        if (match.grouping() == VectorMatch.Joining.LEFT) {
            // group_left keeps the left ("many") label set and copies only explicitly included labels from the right.
            outputLabels = new HashSet<>(leftLabels);
            outputLabels.addAll(match.groupingLabels());
            guaranteed.addAll(match.groupingLabels());
            if (match.filter() == VectorMatch.Filter.ON) {
                outputLabels.addAll(match.filterLabels());
                guaranteed.addAll(match.filterLabels());
            }
        } else if (match.grouping() == VectorMatch.Joining.RIGHT) {
            // group_right keeps the right ("many") label set and copies only explicitly included labels from the left.
            outputLabels = new HashSet<>(rightLabels);
            outputLabels.addAll(match.groupingLabels());
            guaranteed.addAll(match.groupingLabels());
            if (match.filter() == VectorMatch.Filter.ON) {
                outputLabels.addAll(match.filterLabels());
                guaranteed.addAll(match.filterLabels());
            }
        } else if (match.filter() == VectorMatch.Filter.ON) {
            outputLabels = new HashSet<>(match.filterLabels());
            guaranteed.addAll(match.filterLabels());
        } else if (match.filter() == VectorMatch.Filter.IGNORING) {
            outputLabels = new HashSet<>(leftLabels);
            outputLabels.removeAll(match.filterLabels());
        } else if (leftLabels.equals(rightLabels)) {
            return leftAttrs;
        } else {
            // Default matching between different label sets: a pair matches only where the labels one side lacks are
            // absent on the other side too (a Prometheus signature has no entry for an absent label), and like every
            // one-to-one match the result carries the left operand's labels.
            outputLabels = new HashSet<>(leftLabels);
        }

        if (dropMetricName) {
            outputLabels.remove(LabelMatcher.NAME);
        }

        // The label container is no label: a match's lists never name it, and the result carries the container of the side
        // whose labels it keeps, the left one unless group_right, none for a one-to-one on (...), which names every label.
        List<Attribute> kept = match.grouping() == VectorMatch.Joining.RIGHT ? rightAttrs
            : match.grouping() == VectorMatch.Joining.NONE && match.filter() == VectorMatch.Filter.ON ? List.of()
            : leftAttrs;
        outputLabels.removeIf(MetadataAttribute::isTimeSeriesAttributeName);
        List<Attribute> result = new ArrayList<>();
        for (Attribute attribute : kept) {
            if (MetadataAttribute.isTimeSeriesAttributeName(attribute.name())) {
                result.add(attribute);
            }
        }
        for (String label : outputLabels) {
            Attribute attr = findAttribute(label, leftAttrs, rightAttrs);
            if (attr != null) {
                result.add(attr);
            } else if (guaranteed.contains(label)) {
                result.add(new ReferenceAttribute(source(), label, DataType.KEYWORD));
            }
        }

        return result;
    }

    /**
     * Whether both operands declare concrete label sets that differ by name. Prometheus default matching compares each
     * pair's actual label sets, so such operands cannot fold into one aggregate over shared grouping keys; they
     * translate as a join, which yields the empty vector unless the differing labels are null on both sides.
     */
    public boolean hasMismatchedLabelSets() {
        if (match != VectorMatch.NONE || returnsScalar(left()) || returnsScalar(right())) {
            return false;
        }
        List<Attribute> leftAttrs = left().output();
        List<Attribute> rightAttrs = right().output();
        if (hasPackedLabels(leftAttrs) || hasPackedLabels(rightAttrs)) {
            return false;
        }
        return extractLabelNames(leftAttrs).equals(extractLabelNames(rightAttrs)) == false;
    }

    /** Whether the operand carries a packed {@code _timeseries} column, i.e. does not name every label it exposes. */
    private static boolean hasPackedLabels(List<Attribute> attrs) {
        return attrs.stream().anyMatch(attribute -> MetadataAttribute.isTimeSeriesAttributeName(attribute.name()));
    }

    /** The names of the labels among {@code attrs}: a label container is none. */
    private Set<String> extractLabelNames(List<Attribute> attrs) {
        Set<String> labels = new HashSet<>();
        for (Attribute attr : attrs) {
            String name = attr.name();
            if (name.equals("value") == false && MetadataAttribute.isTimeSeriesAttributeName(name) == false) {
                labels.add(name);
            }
        }
        return labels;
    }

    private Attribute findAttribute(String name, List<Attribute> left, List<Attribute> right) {
        for (Attribute attr : left) {
            if (attr.name().equals(name)) {
                return attr;
            }
        }
        for (Attribute attr : right) {
            if (attr.name().equals(name)) {
                return attr;
            }
        }
        return null;
    }

    @Override
    public abstract VectorBinaryOperator replaceChildren(LogicalPlan newLeft, LogicalPlan newRight);

    @Override
    public boolean expressionsResolved() {
        return true;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        if (super.equals(o)) {
            VectorBinaryOperator that = (VectorBinaryOperator) o;
            return dropMetricName == that.dropMetricName && Objects.equals(match, that.match) && Objects.equals(binaryOp, that.binaryOp);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), match, dropMetricName, binaryOp);
    }

    @Override
    public String getWriteableName() {
        throw new UnsupportedOperationException("PromQL plans should not be serialized");
    }

    @Override
    public void writeTo(StreamOutput out) throws IOException {
        throw new UnsupportedOperationException("PromQL plans should not be serialized");
    }

    @Override
    public PromqlDataType returnType() {
        PromqlDataType leftType = getType(left());
        PromqlDataType rightType = getType(right());
        // scalar op scalar → scalar; otherwise → vector
        if (leftType == SCALAR && rightType == SCALAR) {
            return SCALAR;
        }
        return PromqlDataType.INSTANT_VECTOR;
    }

    @Override
    public boolean isIdentityTransparent() {
        // Matches and merges two operands' series identities: a relabel below either operand feeds this boundary.
        return false;
    }

    /** Translates explicit vector matching as a join; other binary operators compose over a shared frame. */
    @Override
    public IntermediateResult translate(TranslationContext context) {
        if (this instanceof VectorBinarySet set && set.op() == VectorBinarySet.SetOp.UNION) {
            return translateUnion(context);
        }
        if (this instanceof VectorBinarySet) {
            return translateMatched(context);
        }
        if (match().filter() == VectorMatch.Filter.NONE && match().grouping() == Joining.NONE) {
            boolean scalarOperand = returnsScalar(left()) || returnsScalar(right());
            boolean nestedMatch = anyMatchVectorBinaryOperator(left()) || anyMatchVectorBinaryOperator(right());
            // Operands over one label set fold into a shared aggregate. Different concrete label sets match like
            // Prometheus does, pair by pair on the actual labels, which only the join expresses. A count_values operand
            // aggregates twice, so it cannot share a single aggregate with the other operand either.
            boolean countValues = CountValuesAggregate.usesCountValues(left()) || CountValuesAggregate.usesCountValues(right());
            if (scalarOperand || (nestedMatch == false && countValues == false && hasMismatchedLabelSets() == false)) {
                if (requiresIndependentPipelines(context) || context.joins(this)) {
                    return translateContainerJoin(context);
                }
                return translateAggregate(context);
            }
        }
        return translateMatched(context);
    }

    /** Translates the operator as a join of its operands on their label containers; an {@code or} as the union of two. */
    public IntermediateResult translateMatched(TranslationContext context) {
        if (this instanceof VectorBinarySet set && set.op() == VectorBinarySet.SetOp.UNION) {
            return translateUnion(context);
        }
        return translateContainerJoin(context);
    }

    /**
     * Whether the metric name may be all that keeps two series of the result apart before it drops the name: the match lists
     * {@code __name__}, or an operand holds a union of different metrics, each branch's series with its own name.
     */
    private boolean namesKeepSeriesApart() {
        return listsMetricName() || PromqlCommand.holdsUnionOfMetrics(left()) || PromqlCommand.holdsUnionOfMetrics(right());
    }

    private boolean listsMetricName() {
        return match.filter() == VectorMatch.Filter.ON && match.filterLabels().contains(LabelMatcher.NAME);
    }

    /**
     * {@code labels} of a series of {@code operand} as the match compares them: where it lists {@code __name__}, with the name
     * the operand's series carry in Prometheus. Prometheus keeps the series of different metrics apart there, and so does the
     * match.
     */
    private Expression matchedLabels(TranslationContext context, Expression labels, LogicalPlan operand) {
        String name = listsMetricName() ? PromqlLabels.metricName(operand) : null;
        return name == null ? labels : withMetricName(context, labels, name);
    }

    /**
     * {@code labels} naming the metric {@code metric} where they hold no {@code __name__}: a series that stores its own keeps
     * it, even where it differs from the field a selector reads, and the container of such a series is not rewritten.
     */
    public static Expression withMetricName(TranslationContext context, Expression labels, String metric) {
        Source source = labels.source();
        return new Case(
            source,
            new IsNull(source, storedMetricName(context, labels)),
            List.of(
                new TimeSeriesMetadataSet(
                    source,
                    labels,
                    Literal.keyword(source, LabelMatcher.NAME),
                    Literal.keyword(source, metric),
                    context.labelPath(LabelMatcher.NAME),
                    context.roots()
                ),
                labels
            )
        );
    }

    /** The metric name of a series with {@code labels}: the one it stores, or {@code metric} where it stores none. */
    private static Expression metricName(TranslationContext context, Expression labels, String metric) {
        return new Coalesce(labels.source(), storedMetricName(context, labels), List.of(Literal.keyword(labels.source(), metric)));
    }

    private static Expression storedMetricName(TranslationContext context, Expression labels) {
        return new TimeSeriesMetadataPath(labels.source(), labels, Literal.keyword(labels.source(), LabelMatcher.NAME), context.roots());
    }

    /**
     * Whether the operands cannot fold into one shared aggregate: a source-backed scalar beside a vector with labels, which
     * it broadcasts to on the step; a vector reading no source beside a vector with labels, which it matches on its labels;
     * operands disagreeing on {@code offset}, as one aggregate has one evaluation time, or in an instant query on the window
     * they read, as it has one bucket; an operand aggregated across series beside a raw one, or nested aggregations, which
     * no single aggregate computes; a {@code topk}-like reduction, which ranks after its own aggregate; a filter comparison,
     * of the two vectors or within one of them, which drops series after its own aggregate; a relabel, which changes the
     * labels of one operand's series only; and operands reading different metrics stored as separate series, which never
     * share a series.     * <p>
     * Other operands keep sharing an aggregate: there a {@code scalar()} of a vector without an element at a step is
     * {@code NaN} as long as the other operand has samples, as it is in the join, which keeps the other operand's rows.
     */
    private boolean requiresIndependentPipelines(TranslationContext context) {
        if (broadcasts(left(), right()) || broadcasts(right(), left())) {
            return true;
        }
        if (isPureScalar(left()) || isPureScalar(right())) {
            // One value for every series of the other operand, which is then the only pipeline, whatever it holds.
            return false;
        }
        if (anyMatch(p -> p instanceof VectorBinaryComparison comparison && comparison.filterMode())) {
            return true;
        }
        // Different metrics stored as separate series never share a series, so no shared per-series aggregate pairs them.
        if (context.cmd().storesMetricName()
            && readsDifferentMetrics()
            && (hasPackedLabels(left().output()) || hasPackedLabels(right().output()))) {
            return true;
        }
        // A relabel changes the series' labels, which one shared aggregate does not carry for both operands.
        if (left().anyMatch(MetadataManipulationFunction.class::isInstance)
            || right().anyMatch(MetadataManipulationFunction.class::isInstance)) {
            return true;
        }
        if (hasSourceBackedExpression(left()) == false || hasSourceBackedExpression(right()) == false) {
            // An operand reading no source folds into the other's aggregate as one value for every series, which is what a
            // scalar is, and a vector without labels beside another. Beside labels such a vector matches like any other.
            return returnsScalar(left()) == false && returnsScalar(right()) == false && (hasLabels(left()) || hasLabels(right()));
        }
        return PromqlCommand.collectAllOffsetsForBranch(left()).equals(PromqlCommand.collectAllOffsetsForBranch(right())) == false
            || readsDifferentWindows(context.cmd())
            || aggregatesAcrossSeries(left()) != aggregatesAcrossSeries(right())
            || nestsAggregations(left())
            || nestsAggregations(right())
            || left().anyMatch(AcrossSeriesReduction.class::isInstance)
            || right().anyMatch(AcrossSeriesReduction.class::isInstance);
    }

    private static boolean hasSourceBackedExpression(LogicalPlan plan) {
        return plan.anyMatch(p -> p instanceof Selector && (p instanceof LiteralSelector) == false);
    }

    /** A scalar reading no source: a literal, {@code time()}, {@code pi()}, or arithmetic over those. */
    private static boolean isPureScalar(LogicalPlan plan) {
        return PromqlPlan.returnsScalar(plan) && hasSourceBackedExpression(plan) == false;
    }

    /** Whether {@code scalar} is a scalar read from the source and {@code vector} a vector whose series carry labels. */
    private boolean broadcasts(LogicalPlan scalar, LogicalPlan vector) {
        return returnsScalar(scalar) && hasSourceBackedExpression(scalar) && hasLabels(vector);
    }

    /** Whether a vector's series carry labels: named label columns or a {@code _timeseries}. */
    private boolean hasLabels(LogicalPlan plan) {
        return returnsScalar(plan) == false && plan.output().isEmpty() == false;
    }

    /**
     * Whether the operands of an instant query read different windows. The bucket of an instant query is the window its
     * selectors read, the lookback of an instant selector or the range of a range selector, so operands sharing an aggregate
     * would share one window; a range query buckets by its step whatever the windows.
     */
    private boolean readsDifferentWindows(PromqlCommand cmd) {
        return cmd.isInstantQuery() && cmd.resolveInstantQueryWindow(left()).equals(cmd.resolveInstantQueryWindow(right())) == false;
    }

    /** Whether the operands select different metrics, each its own set. */
    private boolean readsDifferentMetrics() {
        Set<String> leftNames = metricNames(left());
        Set<String> rightNames = metricNames(right());
        return leftNames.isEmpty() == false && rightNames.isEmpty() == false && leftNames.equals(rightNames) == false;
    }

    private static Set<String> metricNames(LogicalPlan plan) {
        Set<String> names = new HashSet<>();
        for (Selector selector : plan.collect(Selector.class)) {
            if (selector instanceof LiteralSelector == false && selector.series() instanceof Attribute series) {
                names.add(series.name());
            }
        }
        return names;
    }

    private static boolean isAcrossSeries(LogicalPlan plan) {
        return plan instanceof AcrossSeriesAggregate || plan instanceof AcrossSeriesReduction || plan instanceof ScalarConversionFunction;
    }

    private static boolean aggregatesAcrossSeries(LogicalPlan plan) {
        return plan.anyMatch(VectorBinaryOperator::isAcrossSeries);
    }

    private static boolean nestsAggregations(LogicalPlan plan) {
        return plan.anyMatch(
            p -> isAcrossSeries(p) && p instanceof UnaryPlan unary && unary.child().anyMatch(VectorBinaryOperator::isAcrossSeries)
        );
    }

    /** The one side's labels, under a name of their own since the join merges its output by name. */
    private static final String ONE_LABELS = "$prom_one";
    /** The build side's labels, from which its signature and the one side's labels read. */
    private static final String BUILD_LABELS = "$prom_build";
    /** The many side's labels, read before the join so its page holds only what the join reads. */
    private static final String PROBE_LABELS = "$prom_many";
    /** A union's value and step, under names no branch column has. */
    private static final String UNION_VALUE = "$prom_value";
    private static final String UNION_STEP = "$prom_step";
    /** The result labels, from which the result's label columns and packings read. */
    private static final String RESULT_LABELS = "$prom_labels";

    /**
     * Translates the operator as a join of independent pipelines matched on their label containers, with the label container
     * functions: each operand's labels are one container - its packing with its label columns written over it - so an
     * operand whose labels stay packed in {@code _timeseries} matches like any other. Two series match on Prometheus'
     * signature, the {@code on(...)} labels or every label but the {@code ignoring(...)} ones and the metric name, and the
     * result labels are the many side's, as Prometheus' {@code resultMetric} computes them; the columns the enclosing
     * translation requires read out of them. A scalar operand joins on the step alone.
     */
    private IntermediateResult translateContainerJoin(TranslationContext context) {
        return finish(context, joinOnLabels(context, context.stepAttr().id()));
    }

    /** A finished table of the operator's result, its labels {@code null} for a scalar. */
    private record LabeledTable(LogicalPlan plan, Attribute value, Attribute step, Attribute labels) {}

    /**
     * The result table: its value, its step and the result labels as its label container, none for a scalar.
     */
    private IntermediateResult finish(TranslationContext context, LabeledTable table) {
        return new IntermediateResult(table.plan(), table.labels(), table.value(), table.step(), null, Kind.AFTER_INITIAL_AGGREGATE);
    }

    /**
     * The join of the operands on their label containers, projected to the result value, step and labels. The step takes the
     * identity {@code stepId}: the enclosing frame's where the join is the frame's table.
     */
    private LabeledTable joinOnLabels(TranslationContext context, NameId stepId) {
        PromqlCommand cmd = context.cmd();
        IntermediateResult left = context.translateIntermediate(left(), new NameId(), new NameId());
        IntermediateResult right = context.translateIntermediate(right(), new NameId(), new NameId());
        boolean leftScalar = returnsScalar(left());
        boolean rightScalar = returnsScalar(right());
        if (leftScalar && rightScalar && cmd.start().value() != null) {
            // A command without a time range lists no steps: there the right scalar probes, as a vector would.
            return joinOnSteps(context, left, right, stepId);
        }
        // Orientation: the many side probes and keeps its identities; the one side builds and is re-identified, so a
        // self-join of structurally identical operands has distinct attributes on each side. A scalar always builds.
        boolean probeRight = leftScalar || match.grouping() == Joining.RIGHT;
        IntermediateResult probe = probeRight ? right : left;
        IntermediateResult build = reidentify(context, probeRight ? left : right);
        // The probe side carries exactly what the join reads, its value, step and labels: a union or a join below can leave a
        // column in its pages that its output no longer names, which the join would misplace (#158164).
        Alias probeValue = new Alias(
            cmd.source(),
            TemporaryNameGenerator.locallyUniqueTemporaryName(cmd.valueColumnName()),
            new ToDouble(cmd.source(), probe.valueColumn())
        );
        var pinned = new ArrayList<Alias>(List.of(probeValue));
        Attribute probeLabels = null;
        if (leftScalar == false || rightScalar == false) {
            Alias labelsColumn = new Alias(cmd.source(), PROBE_LABELS, context.labels(probe));
            pinned.add(labelsColumn);
            probeLabels = TranslationContext.container(labelsColumn);
        }
        Attribute probeValueColumn = TranslationContext.pinned(probeValue);
        var pinnedColumns = new ArrayList<NamedExpression>(List.of(probeValueColumn, probe.step()));
        if (probeLabels != null) {
            pinnedColumns.add(probeLabels);
        }
        // A series without a sample at a step is no element of the vector there, so it neither matches nor repeats a signature.
        LogicalPlan probeSampled = new Filter(
            cmd.source(),
            new Eval(cmd.source(), probe.plan(), pinned),
            new IsNotNull(cmd.source(), probeValueColumn)
        );
        LogicalPlan probePinned = new Project(cmd.source(), probeSampled, pinnedColumns);
        probe = new IntermediateResult(probePinned, probeLabels, probeValueColumn, probe.step(), null, probe.kind());
        build = sampled(cmd, build);
        Expression buildRead = build.value();
        if (leftScalar || rightScalar) {
            buildRead = scalarRead(cmd, buildRead);
        }
        Expression leftValue = probeRight ? buildRead : probe.value();
        Expression rightValue = probeRight ? probe.value() : buildRead;

        LogicalPlan join;
        Expression labels;
        if (leftScalar || rightScalar) {
            // A scalar has one row per step, which every series of the vector shares.
            join = joinScalar(cmd, probe.plan(), probe.step(), build);
            labels = probeLabels == null ? null : resultLabels(context, probeLabels, null, probeRight ? left() : right());
        } else {
            LogicalPlan probeOperand = probeRight ? right() : left();
            LogicalPlan buildOperand = probeRight ? left() : right();
            Alias probeSignature = new Alias(
                cmd.source(),
                TranslationContext.SIGNATURE,
                signature(context, matchedLabels(context, probeLabels, probeOperand))
            );
            LogicalPlan probePlan = context.matchKey(new Eval(cmd.source(), probe.plan(), List.of(probeSignature)), probeSignature);
            Attribute probeKey = probePlan instanceof PackDims pack ? pack.packed() : TranslationContext.container(probeSignature);
            // The build side's labels once, as a column: the signature and the one side's labels both read them.
            Alias buildLabelsColumn = new Alias(cmd.source(), BUILD_LABELS, context.labels(build));
            Attribute buildLabels = TranslationContext.container(buildLabelsColumn);
            Alias buildSignature = new Alias(
                cmd.source(),
                TranslationContext.SIGNATURE,
                signature(context, matchedLabels(context, buildLabels, buildOperand))
            );
            var buildColumns = new ArrayList<Alias>(List.of(buildSignature));
            List<Attribute> added = new ArrayList<>(List.of(build.valueColumn()));
            Attribute oneLabels = null;
            if (match.groupingLabels().isEmpty() == false) {
                Alias one = new Alias(cmd.source(), ONE_LABELS, buildLabels);
                buildColumns.add(one);
                oneLabels = TranslationContext.container(one);
                added.add(oneLabels);
            }
            LogicalPlan buildPlan = context.matchKey(
                new Eval(cmd.source(), new Eval(cmd.source(), build.plan(), List.of(buildLabelsColumn)), buildColumns),
                buildSignature
            );
            List<Attribute> buildFields = List.of(
                build.step(),
                buildPlan instanceof PackDims pack ? pack.packed() : TranslationContext.container(buildSignature)
            );
            var projection = new ArrayList<NamedExpression>(buildFields);
            projection.addAll(added);
            buildPlan = new Project(cmd.source(), buildPlan, projection);
            boolean setOperator = this instanceof VectorBinarySet;
            if (setOperator) {
                // A set operator matches many-to-many: a left series is kept once whichever right series share its signature.
                var order = new Order(cmd.source(), build.valueColumn(), Order.OrderDirection.ASC, Order.NullsPosition.LAST);
                buildPlan = new TopNBy(
                    cmd.source(),
                    buildPlan,
                    List.of(order),
                    new Literal(cmd.source(), 1, DataType.INTEGER),
                    new ArrayList<>(buildFields)
                );
            }
            // unless keeps the left series no right one matches, so it keeps every left row of the join
            boolean unless = this instanceof VectorBinarySet set && set.op() == VectorBinarySet.SetOp.SUBTRACT;
            join = new HashJoin(
                cmd.source(),
                probePlan,
                buildPlan,
                List.of(probe.step(), probeKey),
                buildFields,
                added,
                unless ? HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER
                    : setOperator == false && match.grouping() == Joining.NONE ? HashJoin.Kind.PROMQL_ONE_TO_ONE
                    : HashJoin.Kind.PROMQL_MANY_TO_ONE
            );
            labels = resultLabels(context, probeLabels, oneLabels, buildOperand);
        }
        return emitResult(context, join, leftValue, rightValue, probe.step(), stepId, labels);
    }

    /**
     * Two scalars joined on the steps of the command. A scalar has a value at every step, {@code NaN} where its vector has
     * no single element, so neither operand's rows are the steps of the result: probing one operand would drop a step where
     * it has no row, or keep it, depending on the side the operand stands on. The command's steps probe instead, and each
     * operand joins them as a build side.
     */
    private LabeledTable joinOnSteps(TranslationContext context, IntermediateResult left, IntermediateResult right, NameId stepId) {
        PromqlCommand cmd = context.cmd();
        LogicalPlan plan = PromqlLogicalPlanBuilder.buildLocalRelation(cmd);
        Attribute step = plan.output().getFirst();
        IntermediateResult leftBuild = sampled(cmd, reidentify(context, left));
        plan = joinScalar(cmd, plan, step, leftBuild);
        IntermediateResult rightBuild = sampled(cmd, reidentify(context, right));
        plan = joinScalar(cmd, plan, step, rightBuild);
        return emitResult(context, plan, scalarRead(cmd, leftBuild.value()), scalarRead(cmd, rightBuild.value()), step, stepId, null);
    }

    /** The build side's value as a double column under a name of its own, which the join adds to the probe's rows. */
    private static IntermediateResult sampled(PromqlCommand cmd, IntermediateResult build) {
        Alias buildValue = new Alias(
            cmd.source(),
            TemporaryNameGenerator.locallyUniqueTemporaryName(cmd.valueColumnName()),
            new ToDouble(cmd.source(), build.valueColumn())
        );
        Attribute buildValueColumn = TranslationContext.pinned(buildValue);
        return new IntermediateResult(
            new Filter(
                cmd.source(),
                new Eval(cmd.source(), build.plan(), List.of(buildValue)),
                new IsNotNull(cmd.source(), buildValueColumn)
            ),
            build.container(),
            buildValueColumn,
            build.step(),
            null,
            build.kind()
        );
    }

    /**
     * A scalar's value where it joins: {@code scalar()} is {@code NaN} where its vector has no single element. Where it has
     * none at all the scalar has no row, and the join leaves its value null on the rows of the probe side.
     */
    private static Expression scalarRead(PromqlCommand cmd, Expression value) {
        return new Coalesce(cmd.source(), value, List.of(new Literal(cmd.source(), Double.NaN, DataType.DOUBLE)));
    }

    /** The outer join of {@code probe} with the scalar {@code build} on the step alone: every probe row stays. */
    private static LogicalPlan joinScalar(PromqlCommand cmd, LogicalPlan probe, Attribute probeStep, IntermediateResult build) {
        LogicalPlan buildPlan = new Project(cmd.source(), build.plan(), List.of(build.step(), build.valueColumn()));
        return new HashJoin(
            cmd.source(),
            probe,
            buildPlan,
            List.of(probeStep),
            List.of(build.step()),
            List.of(build.valueColumn()),
            HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER
        );
    }

    /**
     * The operator's value computed on the joined rows, with its step and result labels, and nothing else: {@code labels} is
     * {@code null} for a scalar. The step takes the identity {@code stepId}.
     */
    private LabeledTable emitResult(
        TranslationContext context,
        LogicalPlan join,
        Expression leftValue,
        Expression rightValue,
        Attribute step,
        NameId stepId,
        Expression labels
    ) {
        PromqlCommand cmd = context.cmd();
        Expression lhsExpr = new ToDouble(leftValue.source(), leftValue);
        Expression rhsExpr = new ToDouble(rightValue.source(), rightValue);
        Expression value;
        Expression filter = null;
        if (this instanceof VectorBinarySet set) {
            // and keeps the left series a right one matches, which are the rows of its join. unless keeps the left series no
            // right one matches: the rows its join left without a right value. The others are no element of the result, so
            // they are filtered rather than left without a value, which a node not reading it, as timestamp, would keep.
            value = lhsExpr;
            filter = set.op() == VectorBinarySet.SetOp.SUBTRACT ? new IsNull(source(), rightValue) : null;
        } else {
            value = binaryOp().asFunction().create(source(), lhsExpr, rhsExpr, context.configuration());
            if (this instanceof VectorBinaryComparison comparison) {
                filter = comparison.filterMode() ? value : null;
                // A filter keeps the vector's value, wherever the scalar sits, as Prometheus does.
                Expression kept = returnsScalar(left()) ? rhsExpr : lhsExpr;
                value = comparison.filterMode() ? kept : new ToDouble(value.source(), value);
            }
        }
        // Expose the step under the enclosing frame's step identity so enclosing translations (union branches, parent
        // aggregates) resolve it by id, not just by name.
        Alias stepAlias = new Alias(step.source(), step.name(), step, stepId);
        Alias valueAlias = new Alias(source(), cmd.valueColumnName(), value, new NameId());
        Alias labelsAlias = labels == null ? null : new Alias(source(), RESULT_LABELS, labels, new NameId());
        LogicalPlan plan = join;
        if (labelsAlias != null) {
            plan = new Eval(cmd.source(), plan, List.of(labelsAlias));
            if (match.grouping() != Joining.NONE) {
                // Prometheus fails a group_left/group_right match before it compares values: copying the one side's labels
                // over the many side's can leave two many side series with the same labels.
                plan = context.uniqueSeries(
                    cmd.source(),
                    plan,
                    step,
                    List.of(TranslationContext.container(labelsAlias)),
                    TranslationContext.DUPLICATE_MATCH
                );
            } else if (dropMetricName && namesKeepSeriesApart()) {
                // A match on __name__ pairs the series of each metric with its own, and an operand holding a union of metrics
                // carries one name per branch: a result dropping the name can leave one label set twice, which Prometheus
                // fails.
                plan = context.uniqueSeries(
                    cmd.source(),
                    plan,
                    step,
                    List.of(TranslationContext.container(labelsAlias)),
                    TranslationContext.DUPLICATE_LABELSET
                );
            }
        }
        plan = new Eval(cmd.source(), plan, List.of(valueAlias, stepAlias));
        if (filter != null) {
            plan = new Filter(source(), plan, filter);
        }
        List<NamedExpression> projected = new ArrayList<>(List.of(valueAlias.toAttribute(), stepAlias.toAttribute()));
        if (labelsAlias != null) {
            projected.add(TranslationContext.container(labelsAlias));
        }
        plan = new Project(cmd.source(), plan, projected);
        return new LabeledTable(
            plan,
            valueAlias.toAttribute(),
            stepAlias.toAttribute(),
            labelsAlias == null ? null : TranslationContext.container(labelsAlias)
        );
    }

    /**
     * {@code a or b}: every series of {@code a}, and each series of {@code b} no series of {@code a} matches - with the
     * matching modifiers, or on every label but the metric name - so {@code a or<M> b} is {@code a} beside
     * {@code b unless<M> a}.
     */
    private IntermediateResult translateUnion(TranslationContext context) {
        PromqlCommand cmd = context.cmd();
        Source source = cmd.source();
        IntermediateResult left = context.translateIntermediate(left(), new NameId(), new NameId());
        Attribute leftLabels = null;
        LogicalPlan leftPlan = left.plan();
        Alias labels = new Alias(source, RESULT_LABELS, context.withMetricName(context.labels(left), left()));
        leftPlan = new Eval(source, leftPlan, List.of(labels));
        leftLabels = TranslationContext.container(labels);
        VectorBinaryOperator unmatched = new VectorBinarySet(source(), right(), left(), match(), VectorBinarySet.SetOp.SUBTRACT);
        // A branch of the union, not the frame's table: its step takes an identity of its own.
        LabeledTable right = unmatched.joinOnLabels(context, new NameId());
        var branches = new ArrayList<LogicalPlan>();
        for (var branch : List.of(new LabeledTable(leftPlan, left.valueColumn(), left.step(), leftLabels), right)) {
            // Each branch as the same columns: value, step and labels, without the rows that have no sample.
            LogicalPlan plan = new Filter(source, branch.plan(), new IsNotNull(source, branch.value()));
            // Under names no branch column has: an Eval shadowing one leaves its channel in the page (#158164).
            plan = new Eval(
                source,
                plan,
                List.of(
                    new Alias(source, UNION_VALUE, new ToDouble(source, branch.value())),
                    new Alias(source, UNION_STEP, branch.step()),
                    // The right branch keeps the series of the right operand, which carry its metric name, as the left ones do.
                    new Alias(source, RESULT_LABELS, branch == right ? context.withMetricName(branch.labels(), right()) : branch.labels())
                )
            );
            branches.add(
                new Project(
                    source,
                    plan,
                    plan.output().stream().filter(VectorBinaryOperator::isUnionColumn).map(a -> (NamedExpression) a).toList()
                )
            );
        }
        // Typed up front: the branch values resolve only once the analyzer binds their aggregates, after which it would not
        // resolve the union's own output again.
        Attribute value = new ReferenceAttribute(source, UNION_VALUE, DataType.DOUBLE);
        DataType stepType = cmd.stepAttribute().resolved() ? cmd.stepAttribute().dataType() : DataType.DATETIME;
        Attribute step = new ReferenceAttribute(source, UNION_STEP, stepType);
        Attribute unionLabels = new ReferenceAttribute(source, RESULT_LABELS, DataType.KEYWORD);
        LogicalPlan union = new UnionAll(source, branches, List.of(value, step, unionLabels));
        // The step under the enclosing frame's identity, as a join exposes it: what else the frame holds reads the step by
        // that id - time(), a scalar beside the union, the aggregate over it. Every branch defines its step under another.
        Alias stepAlias = new Alias(source, cmd.stepColumnName(), step, context.stepAttr().id());
        // The value under a column of its own: the analyzer pushes a conversion of a union's output into its branches as a
        // column of their own, which a join over the union would not carry.
        Alias valueAlias = new Alias(source, cmd.valueColumnName(), value, new NameId());
        LogicalPlan plan = new Eval(source, union, List.of(valueAlias, stepAlias));
        // The result carries its value, step and labels alone, as a join does: not the columns the branches line up under.
        plan = new Project(source, plan, List.of(valueAlias.toAttribute(), stepAlias.toAttribute(), unionLabels));
        return finish(context, new LabeledTable(plan, valueAlias.toAttribute(), stepAlias.toAttribute(), unionLabels));
    }

    private static boolean isUnionColumn(Attribute attribute) {
        String name = attribute.name();
        return name.equals(UNION_VALUE) || name.equals(UNION_STEP) || name.equals(RESULT_LABELS);
    }

    /** The labels two series match on: Prometheus' signature. */
    private Expression signature(TranslationContext context, Expression labels) {
        if (match.filter() == VectorMatch.Filter.ON) {
            return new TimeSeriesMetadataFilter(
                labels.source(),
                labels,
                labelLiterals(context, labels.source(), match.filterLabels()),
                false,
                context.roots()
            );
        }
        var ignored = new TreeSet<String>(match.filterLabels());
        ignored.add(LabelMatcher.NAME);
        return new TimeSeriesMetadataFilter(
            labels.source(),
            labels,
            labelLiterals(context, labels.source(), ignored),
            true,
            context.roots()
        );
    }

    /**
     * Prometheus' {@code resultMetric}: the many side's labels, without the metric name for arithmetic and {@code bool},
     * with only the {@code on(...)} labels or without the {@code ignoring(...)} ones when one-to-one, and with each
     * {@code group_x} included label written from the one side's: {@code __name__} as the metric its series carry, where
     * {@link PromqlLabels#metricName} knows it, also where the source stores no name. Set operators keep the left series as
     * they are.
     */
    private Expression resultLabels(TranslationContext context, Expression many, Attribute one, LogicalPlan oneOperand) {
        if (this instanceof VectorBinarySet) {
            return many;
        }
        Expression labels = many;
        if (dropMetricName) {
            labels = new TimeSeriesMetadataFilter(
                labels.source(),
                labels,
                labelLiterals(context, labels.source(), List.of(LabelMatcher.NAME)),
                true,
                context.roots()
            );
        }
        if (match.grouping() == Joining.NONE && match.filter() != VectorMatch.Filter.NONE) {
            boolean keep = match.filter() == VectorMatch.Filter.ON;
            labels = new TimeSeriesMetadataFilter(
                labels.source(),
                labels,
                labelLiterals(context, labels.source(), match.filterLabels()),
                keep == false,
                context.roots()
            );
        }
        for (String included : match.groupingLabels()) {
            String oneName = LabelMatcher.NAME.equals(included) ? PromqlLabels.metricName(oneOperand) : null;
            Expression value = oneName != null ? (one == null ? Literal.keyword(source(), oneName) : metricName(context, one, oneName))
                : one == null ? new Literal(source(), null, DataType.KEYWORD)
                : new TimeSeriesMetadataPath(
                    one.source(),
                    one,
                    Literal.keyword(one.source(), context.labelName(included)),
                    context.roots()
                );
            labels = new TimeSeriesMetadataSet(
                labels.source(),
                labels,
                Literal.keyword(labels.source(), context.labelName(included)),
                value,
                context.labelPath(included),
                context.roots()
            );
        }
        return labels;
    }

    /** The label names of {@code labels}, see {@link TranslationContext#labelName}, as the label container functions take them. */
    private static List<Expression> labelLiterals(TranslationContext context, Source source, Collection<String> labels) {
        return labels.stream()
            .map(context::labelName)
            .collect(Collectors.toCollection(TreeSet::new))
            .stream()
            .<Expression>map(label -> Literal.keyword(source, label))
            .toList();
    }

    /**
     * A filter comparison of a vector against a scalar that reads no source: the vector, aggregated per series, keeps the
     * series the comparison holds for, with its own value whichever side the scalar is on, as Prometheus does. A vector
     * that reads no source either, as {@code vector(1)} does, has no series to aggregate: it stays an expression of the
     * step, like every other operator over it, without a value where the comparison fails.
     * <p>
     * A scalar that is a table of its own, as a {@code scalar()} over an aggregate is, has no value the vector's plan could
     * read: the comparison joins it on the step, like a scalar read from the source.
     */
    private IntermediateResult translateFilter(TranslationContext context, VectorBinaryComparison comparison) {
        boolean scalarLeft = PromqlPlan.returnsScalar(left());
        IntermediateResult scalar = context.translate(scalarLeft ? left() : right());
        if (scalar.kind() == Kind.AFTER_INITIAL_AGGREGATE) {
            context.joining(this);
            return translateContainerJoin(context);
        }
        LogicalPlan operand = scalarLeft ? right() : left();
        // The comparison filters each series, so the vector keeps one row per series up to the filter.
        IntermediateResult vector = context.translate(operand);
        IntermediateResult table = vector.kind().afterInitialAggregation || hasSourceBackedExpression(operand) == false
            ? vector
            : context.collapse(vector, vector.container(), vector.value());
        Expression value = new ToDouble(table.value().source(), table.value());
        Expression threshold = new ToDouble(scalar.value().source(), scalar.value());
        Expression condition = scalarLeft
            ? comparison.op().asFunction().create(source(), threshold, value, context.configuration())
            : comparison.op().asFunction().create(source(), value, threshold, context.configuration());
        if (table.kind().afterInitialAggregation == false) {
            return table.with(table.plan(), table.container(), new Case(source(), condition, List.of(value, Literal.NULL)));
        }
        return table.with(new Filter(source(), table.plan(), condition), table.container(), table.value());
    }

    /** Composes a binary operator as an expression over the operands' shared aggregate. */
    private IntermediateResult translateAggregate(TranslationContext context) {
        if (this instanceof VectorBinaryComparison comp && comp.filterMode()) {
            return translateFilter(context, comp);
        }
        // Arithmetic and a bool comparison drop the metric name of the result.
        TranslationContext outer = context;
        IntermediateResult left = context.translate(left());
        Expression leftExpr = new ToDouble(left.value().source(), left.value());

        IntermediateResult right = context.translate(right());
        Expression rightExpr = new ToDouble(right.value().source(), right.value());
        Expression binaryExpr = binaryOp().asFunction().create(source(), leftExpr, rightExpr, context.configuration());
        if (this instanceof VectorBinaryComparison) {
            // bool yields 1 or 0: a number, which an enclosing aggregate reads like any other value
            binaryExpr = new ToDouble(source(), binaryExpr);
        }

        LogicalPlan plan;
        Expression filter;
        if (left.kind().afterInitialAggregation && right.kind().afterInitialAggregation) {
            if (sharesGrouping(left, right) == false || combines(left) || combines(right)) {
                // Aggregates over different groupings, or grouping by a label container as a without does, or a union or join
                // of operands of its own, pair like any match.
                outer.joining(this);
                return translateContainerJoin(outer);
            }
            plan = emitBinaryOperatorAggregateExpression(left, right);
            filter = null;
        } else if (joinsBesideSeries(left, right)) {
            // A join of operands of its own shares no aggregate with an operand that still reads its series either.
            outer.joining(this);
            return translateContainerJoin(outer);
        } else {
            plan = left.kind().afterInitialAggregation ? left.plan() : right.plan();
            filter = combineAndNullable(Arrays.asList(left.pendingFilter(), right.pendingFilter()));
        }
        Expression shape = left.container() != null ? left.container() : right.container();
        Kind kind = left.kind().afterInitialAggregation || right.kind().afterInitialAggregation
            ? Kind.AFTER_INITIAL_AGGREGATE
            : Kind.BEFORE_INITIAL_AGGREGATE;
        IntermediateResult result = context.eval(new IntermediateResult(plan, shape, null, left.step(), filter, kind), binaryExpr);
        return dropMetricName ? context.withoutMetricName(result, List.of(left(), right())) : result;
    }

    /** Whether an operand joins operands of its own while both operands read the source. */
    private boolean joinsBesideSeries(IntermediateResult left, IntermediateResult right) {
        return (combines(left) || combines(right)) && hasSourceBackedExpression(left()) && hasSourceBackedExpression(right());
    }

    /**
     * The build operand under fresh identities, so a self-join of structurally identical operands has distinct
     * attributes on each side. Its value column is also renamed: {@link HashJoin#output()} merges output by NAME (see
     * {@code NamedExpressions#mergeOutputAttributes}), so a build-side column still called {@code value} would shadow
     * the probe side's value column that the operator's expression references.
     */
    private static IntermediateResult reidentify(TranslationContext context, IntermediateResult input) {
        PromqlCommand cmd = context.cmd();
        Map<NameId, NameId> ids = new HashMap<>();
        String valueName = TemporaryNameGenerator.locallyUniqueTemporaryName(cmd.valueColumnName());
        if (input.plan().anyMatch(UnionAll.class::isInstance)
            || holdsUnboundAttribute(input)
            || input.plan().collect(Aggregate.class).size() > 1) {
            // Renaming in place rebuilds every attribute of the plan. A union keeps its output aligned with its branches by
            // attribute ids, which that would desync, and the analyzer takes a rebuilt unresolved attribute for one it
            // already failed to bind: the value of a nested aggregate, or whatever reads a metric no index maps, would stay
            // unbound. Only the value moves under a name of its own, pinned as the join holds it among its added fields,
            // which the analyzer does not bind either.
            Alias renamed = new Alias(input.valueColumn().source(), valueName, input.valueColumn(), new NameId());
            LogicalPlan plan = new Eval(cmd.source(), input.plan(), List.of(renamed));
            Attribute value = TranslationContext.pinned(renamed);
            return new IntermediateResult(plan, input.container(), value, input.step(), input.pendingFilter(), input.kind());
        }
        LogicalPlan plan = input.plan()
            .transformExpressionsDown(Expression.class, e -> reidExpr(renamed(e, cmd.valueColumnName(), valueName), ids));
        Expression value = reidExpr(renamed(input.valueColumn(), cmd.valueColumnName(), valueName), ids);
        Attribute step = (Attribute) reidExpr(input.step(), ids);
        Expression container = input.container() == null ? null : input.container().transformDown(Expression.class, e -> reidExpr(e, ids));
        return new IntermediateResult(plan, container, value, step, input.pendingFilter(), input.kind());
    }

    /** Whether the value of {@code input} or anything its plan reads is an attribute the analyzer has not bound yet. */
    private static boolean holdsUnboundAttribute(IntermediateResult input) {
        return input.valueColumn() instanceof UnresolvedAttribute
            || input.plan().anyMatch(p -> Expressions.anyMatch(p.expressions(), UnresolvedAttribute.class::isInstance));
    }

    /** Renames an attribute or alias in a re-identification pass; other expressions pass through unchanged. */
    private static Expression renamed(Expression e, String from, String to) {
        if (e instanceof Attribute a && a.name().equals(from)) {
            return a.withName(to);
        }
        if (e instanceof Alias a && a.name().equals(from)) {
            return new Alias(a.source(), to, a.child(), a.id());
        }
        return e;
    }

    /** Re-ids a single attribute/alias (leaving other expressions untouched), reusing the shared map for consistency. */
    private static Expression reidExpr(Expression e, Map<NameId, NameId> ids) {
        if (e instanceof Attribute a) {
            return a.withId(ids.computeIfAbsent(a.id(), k -> new NameId()));
        }
        if (e instanceof Alias a) {
            return a.withId(ids.computeIfAbsent(a.id(), k -> new NameId()));
        }
        return e;
    }

    /** Whether an operand combines pipelines of its own, a union or a join, rather than computing one aggregate. */
    private static boolean combines(IntermediateResult operand) {
        return operand.plan().anyMatch(p -> p instanceof UnionAll || p instanceof HashJoin);
    }

    /**
     * Whether both operands' aggregates group by the same columns, so they fold into one. Aggregates grouping by a label
     * container never do: each defines a container of its own, which the plan of the other does not hold, and every one
     * is named {@code _timeseries}, whatever labels it leaves out. They pair like any match.
     */
    private static boolean sharesGrouping(IntermediateResult left, IntermediateResult right) {
        List<Aggregate> leftAggregates = left.plan().collect(Aggregate.class);
        List<Aggregate> rightAggregates = right.plan().collect(Aggregate.class);
        if (leftAggregates.isEmpty() || rightAggregates.isEmpty()) {
            return true;
        }
        if (groupsByContainer(leftAggregates.getFirst()) || groupsByContainer(rightAggregates.getFirst())) {
            return false;
        }
        return groupingKeys(leftAggregates.getFirst()).keySet().equals(groupingKeys(rightAggregates.getFirst()).keySet())
            && leftAggregates.getFirst().groupings().size() == rightAggregates.getFirst().groupings().size();
    }

    /** Whether {@code aggregate} groups by a label container that leaves labels out, as a without does, rather than keeping some. */
    private static boolean groupsByContainer(Aggregate aggregate) {
        return aggregate.groupings()
            .stream()
            .anyMatch(
                g -> g instanceof Alias alias
                    && (alias.child() instanceof TimeSeriesWithout
                        || alias.child() instanceof TimeSeriesMetadataFilter filter && filter.exclude())
            );
    }

    /**
     * The groupings of {@code aggregate} by what they group by: a column by its name, a key derived from the label container by
     * the expression, so two operands grouping by the same labels share it.
     */
    private static Map<String, NamedExpression> groupingKeys(Aggregate aggregate) {
        Map<String, NamedExpression> keys = new HashMap<>();
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof Alias alias && alias.child().references().isEmpty()) {
                keys.put(alias.child().toString(), alias);
            } else if (grouping instanceof NamedExpression ne) {
                keys.put(ne.name(), ne);
            }
        }
        return keys;
    }

    /** Fold left and right aggregates into a single plan. */
    private LogicalPlan emitBinaryOperatorAggregateExpression(IntermediateResult left, IntermediateResult right) {
        var names = new TemporaryNameGenerator.Monotonic();
        var rightAgg = right.plan().collect(Aggregate.class).getFirst();

        // the key the right operand groups by is the left one's where they keep the same labels
        Map<NameId, Attribute> shared = new HashMap<>();
        var result = left.plan().transformDown(Aggregate.class, leftAgg -> {
            Map<String, NamedExpression> leftKeys = groupingKeys(leftAgg);
            Map<String, NamedExpression> rightKeys = groupingKeys(rightAgg);
            if (leftAgg.groupings().size() != rightAgg.groupings().size() || leftKeys.keySet().equals(rightKeys.keySet()) == false) {
                throw new VerificationException("binary operations between vectors with mismatched grouping keys are not yet supported");
            }
            rightKeys.forEach((key, grouping) -> shared.put(grouping.id(), leftKeys.get(key).toAttribute()));

            var uniqueAggregates = new LinkedHashSet<Expression>();
            uniqueAggregates.addAll(withFilter(leftAgg.aggregates(), left.pendingFilter()));
            for (Expression aggregate : withFilter(rightAgg.aggregates(), right.pendingFilter())) {
                if (aggregate instanceof NamedExpression named && shared.containsKey(named.id()) == false) {
                    uniqueAggregates.add(aggregate);
                }
            }

            // Only the aggregate functions need fresh names: both operands define `value`. Grouping columns keep their
            // own names - the command projection finds a passthrough label (`labels.pod`) by its canonical name when the
            // analyzer bound the declared output to the bare attribute instead, and a renamed column would not map.
            var newAggregates = uniqueAggregates.stream().map(e -> (NamedExpression) e).map(e -> {
                if (e instanceof Alias a) {
                    return (NamedExpression) new Alias(a.source(), names.next(a.name()), a.child(), a.id());
                }
                return e;
            }).toList();

            return leftAgg.with(leftAgg.child(), leftAgg.groupings(), newAggregates);
        });

        var rightEvals = right.plan().collect(Eval.class);
        for (Eval eval : rightEvals.reversed()) {
            result = new Eval(eval.source(), result, eval.fields()).transformExpressionsOnly(
                Attribute.class,
                a -> shared.getOrDefault(a.id(), a)
            );
        }
        return result;
    }

    private static boolean anyMatchVectorBinaryOperator(LogicalPlan plan) {
        return plan.anyMatch(p -> {
            if (p instanceof VectorBinaryOperator vbo) {
                // A set operator matches its operands with or without modifiers.
                VectorMatch match = vbo.match();
                return p instanceof VectorBinarySet || match.filter() != VectorMatch.Filter.NONE || match.grouping() != Joining.NONE;
            }
            return false;
        });
    }
}
