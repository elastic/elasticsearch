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
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema;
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

import static org.elasticsearch.xpack.esql.expression.function.aggregate.AggregateFunction.withFilter;
import static org.elasticsearch.xpack.esql.expression.predicate.Predicates.combineAndNullable;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlDataType.SCALAR;
import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlPlan.getType;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.finite;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.intersect;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.open;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.union;
import static org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch.Joining;

public abstract sealed class VectorBinaryOperator extends BinaryPlan implements PromqlPlan permits VectorBinarySet, VectorBinaryComparison,
    VectorBinaryArithmetic {

    private static final String UNION_VALUE = "$prom_value";
    private static final String UNION_STEP = "$prom_step";
    private static final String UNION_METADATA = "$prom_metadata";

    private final VectorMatch match;
    private final boolean dropMetricName;
    private final boolean enableTsMetaFunctions;
    private final BinaryOp binaryOp;
    private volatile List<Attribute> output;

    /** One side of the join: its plan with the key columns defined, and the fields the join matches on. */
    private record KeyedSide(LogicalPlan plan, List<Attribute> fields) {}

    /**
     * The operands as the join sees them. A {@code group_right} probes the right operand, so the operator's value still
     * needs to know which side was the left one.
     */
    private record Input(
        IntermediateResult probe,
        IntermediateResult build,
        LogicalPlan probeOperand,
        LogicalPlan buildOperand,
        boolean swapped
    ) {
        Expression leftValue() {
            return swapped ? build.value() : probe.value();
        }

        Expression rightValue() {
            return swapped ? probe.value() : build.value();
        }

        Input withSides(IntermediateResult probe, IntermediateResult build) {
            return new Input(probe, build, probeOperand, buildOperand, swapped);
        }
    }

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
        boolean enableTsMetaFunctions,
        BinaryOp binaryOp
    ) {
        super(source, left, right);
        this.match = Objects.requireNonNull(match, "match must be VectorMatch.NONE rather than null");
        this.dropMetricName = dropMetricName;
        this.enableTsMetaFunctions = enableTsMetaFunctions;
        this.binaryOp = binaryOp;
    }

    /** The declared vector matching; {@link VectorMatch#NONE} - never null - when the operator declares none. */
    public VectorMatch match() {
        return match;
    }

    public boolean dropMetricName() {
        return dropMetricName;
    }

    /**
     * Whether the plan uses the time series metadata functions, see {@link PromqlCommand#enableTsMetaFunctions}: analysis resolves it
     * once for the whole command. Only then does the operator drop the metric name as Prometheus does.
     */
    public boolean enableTsMetaFunctions() {
        return enableTsMetaFunctions;
    }

    /** This operator under the analysis' decision on the time series metadata functions. */
    public abstract VectorBinaryOperator withEnableTsMetaFunctions(boolean enableTsMetaFunctions);

    public BinaryOp binaryOp() {
        return binaryOp;
    }

    /** Whether the operator selects left samples by its result rather than computing a new value, as a comparison without bool does. */
    public boolean filterMode() {
        return false;
    }

    @Override
    public List<Attribute> output() {
        if (output == null) {
            output = computeOutputAttributes();
        }
        return output;
    }

    /**
     * Whether the operand is a scalar. With the time series metadata functions a {@code scalar()} of a metric no index maps is one
     * too: it stays unresolved until the analyzer nulls the metric, after the translation, and is a scalar by its type alone.
     */
    private boolean returnsScalar(LogicalPlan operand) {
        return enableTsMetaFunctions ? getType(operand) == SCALAR : PromqlPlan.returnsScalar(operand);
    }

    private List<Attribute> computeOutputAttributes() {
        // Between an instant vector and a scalar,
        // the operator is applied to the value of every data sample in the vector.
        // Therefore, we're returning any grouping attributes (like those created for by (...) and _timeseries) from the vector.
        // If both the left and right are a scalar, this works, too
        // as both outputs will be empty (scalars don't have any grouping attributes).
        if (returnsScalar(left())) {
            return dropMetricName && enableTsMetaFunctions ? PromqlLabels.withoutMetricName(right().output()) : right().output();
        }
        if (returnsScalar(right())) {
            return dropMetricName && enableTsMetaFunctions ? PromqlLabels.withoutMetricName(left().output()) : left().output();
        }
        Set<String> outputLabels;
        // Labels the translation guarantees as result columns even when no operand declares them as attributes (an
        // operand can keep its labels in its time series metadata, and the translation materializes or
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
        outputLabels.removeIf(MetadataAttribute::isTimeSeriesAttributeName);

        List<Attribute> result = new ArrayList<>();
        Attribute timeSeriesMetadata = keptTimeSeriesMetadata(leftAttrs, rightAttrs);
        if (timeSeriesMetadata != null) {
            result.add(timeSeriesMetadata);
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
     * The time series metadata the result keeps, the one of the side whose series the result carries. A one-to-one {@code on}
     * keeps only the listed labels, so it has none.
     */
    private Attribute keptTimeSeriesMetadata(List<Attribute> leftAttrs, List<Attribute> rightAttrs) {
        if (match.grouping() == Joining.NONE && match.filter() == VectorMatch.Filter.ON) {
            return null;
        }
        List<Attribute> side = match.grouping() == Joining.RIGHT ? rightAttrs : leftAttrs;
        for (Attribute attribute : side) {
            if (MetadataAttribute.isTimeSeriesAttributeName(attribute.name())) {
                return attribute;
            }
        }
        return null;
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
        if (hasTimeSeriesMetadata(leftAttrs) || hasTimeSeriesMetadata(rightAttrs)) {
            return false;
        }
        return extractLabelNames(leftAttrs).equals(extractLabelNames(rightAttrs)) == false;
    }

    /** Whether the operand carries time series metadata, so it does not name every label it exposes. */
    private static boolean hasTimeSeriesMetadata(List<Attribute> attrs) {
        return attrs.stream().anyMatch(attribute -> MetadataAttribute.isTimeSeriesAttributeName(attribute.name()));
    }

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
            return dropMetricName == that.dropMetricName
                && enableTsMetaFunctions == that.enableTsMetaFunctions
                && Objects.equals(match, that.match)
                && Objects.equals(binaryOp, that.binaryOp);
        }
        return false;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), match, dropMetricName, enableTsMetaFunctions, binaryOp);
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

    /**
     * Translates explicit vector matching as a join, and other binary operators compose over a shared frame. With the time
     * series metadata functions a join matches on the operands' time series metadata wherever one of them carries it.
     */
    @Override
    public IntermediateResult translate(TranslationContext context) {
        if (this instanceof VectorBinarySet set) {
            if (enableTsMetaFunctions && set.op() == VectorBinarySet.SetOp.UNION) {
                return translateUnion(context);
            }
            // A set operator matches series many-to-many, which only the join expresses.
            return matchesOnTimeSeriesMetadata() ? joinOnTimeSeriesMetadata(context) : translateJoin(context);
        }
        if (canFoldIntoAggregate()) {
            return requiresIndependentPipelines(context) || context.joins(this)
                ? joinOnTimeSeriesMetadata(context)
                : translateAggregate(context);
        }
        return matchesOnTimeSeriesMetadata() ? joinOnTimeSeriesMetadata(context) : translateJoin(context);
    }

    private boolean canFoldIntoAggregate() {
        if (match.filter() != VectorMatch.Filter.NONE || match.grouping() != Joining.NONE) {
            return false;
        }
        boolean scalarOperand = returnsScalar(left()) || returnsScalar(right());
        boolean nestedMatch = anyMatchVectorBinaryOperator(left()) || anyMatchVectorBinaryOperator(right());
        // Operands over one label set fold into a shared aggregate. Different concrete label sets match like
        // Prometheus does, pair by pair on the actual labels, which only the join expresses. A count_values operand
        // aggregates twice, so it cannot share a single aggregate with the other operand either.
        boolean countValues = CountValuesAggregate.usesCountValues(left()) || CountValuesAggregate.usesCountValues(right());
        return scalarOperand || (nestedMatch == false && countValues == false && hasMismatchedLabelSets() == false);
    }

    /**
     * Operands that keep labels in their time series metadata have no concrete columns to key on, and a match on {@code __name__}
     * needs the metric name, which a source may not store although the selector names the metric. A set operator, or an
     * operator over one, matches on time series metadata too: the series of a set operator carry their labels there.
     */
    private boolean matchesOnTimeSeriesMetadata() {
        return enableTsMetaFunctions
            && (this instanceof VectorBinarySet
                || hasTimeSeriesMetadata(left().output())
                || hasTimeSeriesMetadata(right().output())
                || left().anyMatch(VectorBinarySet.class::isInstance)
                || right().anyMatch(VectorBinarySet.class::isInstance)
                || matchesOnMetricNames());
    }

    private boolean matchesOnMetricNames() {
        return (listsMetricName() || match.groupingLabels().contains(LabelMatcher.NAME))
            && (PromqlLabels.metricName(left()) != null || PromqlLabels.metricName(right()) != null);
    }

    private boolean listsMetricName() {
        return match.filter() == VectorMatch.Filter.ON && match.filterLabels().contains(LabelMatcher.NAME);
    }

    /**
     * Whether the operands need pipelines of their own because one aggregate cannot compute both. One aggregate has one
     * evaluation time and, in an instant query, one window, so operands that differ in {@code offset} or window cannot
     * share it. Neither can an operand aggregated across series beside a raw one, nested aggregations, or a {@code topk}
     * like reduction, which ranks after its own aggregate. Different metrics stored by name are separate series that no
     * shared aggregate pairs. A scalar read from the source broadcasts to every series on the step, and a vector reading
     * no source matches a labeled vector on its labels, so both join too. So does a filter comparison, of the two vectors or
     * within one of them, which drops series after its own aggregate, and a relabel, which changes the labels of one
     * operand's series only.
     * <p>
     * Other operands keep sharing an aggregate, where a {@code scalar()} of a vector without an element at a step is
     * {@code NaN} as long as the other operand has samples, as it is in the join.
     */
    private boolean requiresIndependentPipelines(TranslationContext context) {
        if (enableTsMetaFunctions == false) {
            return false;
        }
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
        if (context.cmd().storesMetricName()
            && readsDifferentMetrics()
            && (hasTimeSeriesMetadata(left().output()) || hasTimeSeriesMetadata(right().output()))) {
            return true;
        }
        // A relabel changes the series' labels, which one shared aggregate does not carry for both operands.
        if (left().anyMatch(MetadataManipulationFunction.class::isInstance)
            || right().anyMatch(MetadataManipulationFunction.class::isInstance)) {
            return true;
        }
        if (hasSourceBackedExpression(left()) == false || hasSourceBackedExpression(right()) == false) {
            // An operand reading no source folds into the other's aggregate as one value for every series, which is what a
            // scalar is, and so is a vector without labels beside another. Beside labels such a vector matches like any other.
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

    /** Whether a vector's series carry labels, as named label columns or a {@code _timeseries}. */
    private boolean hasLabels(LogicalPlan plan) {
        return returnsScalar(plan) == false && plan.output().isEmpty() == false;
    }

    /**
     * Whether the operands of an instant query read different windows. An instant query buckets by the window its selectors
     * read, the lookback of an instant selector or the range of a range selector. A range query buckets by its step whatever
     * the windows.
     */
    private boolean readsDifferentWindows(PromqlCommand cmd) {
        return cmd.isInstantQuery() && cmd.resolveInstantQueryWindow(left()).equals(cmd.resolveInstantQueryWindow(right())) == false;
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

    /** Composes a binary operator as an expression over the operands' shared aggregate. */
    private IntermediateResult translateAggregate(TranslationContext context) {
        if (filterMode()) {
            return translateFilter(context);
        }
        // Arithmetic and a bool comparison drop the metric name; so do both operands, folding into one frame.
        TranslationContext frame = dropMetricName ? context.withoutMetricName() : context;
        IntermediateResult left = frame.translate(left());
        Expression leftExpr = new ToDouble(left.value().source(), left.value());

        IntermediateResult right = frame.translate(right());
        Expression rightExpr = new ToDouble(right.value().source(), right.value());
        Expression binaryExpr = binaryOp().asFunction().create(source(), leftExpr, rightExpr, frame.configuration());
        if (this instanceof VectorBinaryComparison && enableTsMetaFunctions) {
            // bool yields 1 or 0: a number, which an enclosing aggregate reads like any other value
            binaryExpr = new ToDouble(source(), binaryExpr);
        }

        LogicalPlan plan;
        Expression filter;
        if (left.kind().afterInitialAggregation && right.kind().afterInitialAggregation) {
            // Whether one aggregate computes both operands shows only once they are translated. One aggregate cannot group by
            // two different sets of labels, nor hold an operand that combines its own operands in a union or a join.
            if (enableTsMetaFunctions && (groupsAlike(left, right) == false || combines(left) || combines(right))) {
                context.joining(this);
                return joinOnTimeSeriesMetadata(context);
            }
            plan = emitBinaryOperatorAggregateExpression(left, right);
            filter = null;
        } else if (enableTsMetaFunctions && joinsBesideSeries(left, right)) {
            // An operand that joins its own operands shares no aggregate with one that still reads its series either.
            context.joining(this);
            return joinOnTimeSeriesMetadata(context);
        } else {
            plan = left.kind().afterInitialAggregation ? left.plan() : right.plan();
            filter = combineAndNullable(Arrays.asList(left.pendingFilter(), right.pendingFilter()));
        }
        TranslationSchema shape = left.schema().equals(TranslationSchema.EMPTY) == false ? left.schema() : right.schema();
        Kind kind = left.kind().afterInitialAggregation || right.kind().afterInitialAggregation
            ? Kind.AFTER_INITIAL_AGGREGATE
            : Kind.BEFORE_INITIAL_AGGREGATE;
        IntermediateResult result = frame.eval(new IntermediateResult(plan, shape, null, left.step(), filter, kind), binaryExpr);
        return dropMetricName ? frame.withoutMetricName(result) : result;
    }

    private boolean joinsBesideSeries(IntermediateResult left, IntermediateResult right) {
        return (combines(left) || combines(right)) && hasSourceBackedExpression(left()) && hasSourceBackedExpression(right());
    }

    /** Whether an operand combines pipelines of its own, a union or a join, rather than computing one aggregate. */
    private static boolean combines(IntermediateResult operand) {
        return operand.plan().anyMatch(p -> p instanceof UnionAll || p instanceof HashJoin);
    }

    /**
     * Whether the operands' aggregates group by the same labels. An operand grouped by its time series metadata groups by
     * its own series, which never line up with the other operand's.
     */
    private static boolean groupsAlike(IntermediateResult left, IntermediateResult right) {
        if (left.schema().isOpen() || right.schema().isOpen()) {
            return false;
        }
        List<Aggregate> leftAggregates = left.plan().collect(Aggregate.class);
        List<Aggregate> rightAggregates = right.plan().collect(Aggregate.class);
        return leftAggregates.isEmpty()
            || rightAggregates.isEmpty()
            || sameGroupings(leftAggregates.getFirst(), rightAggregates.getFirst());
    }

    private static boolean sameGroupings(Aggregate left, Aggregate right) {
        return left.groupings().size() == right.groupings().size() && groupingNames(left).equals(groupingNames(right));
    }

    private static Set<String> groupingNames(Aggregate aggregate) {
        Set<String> names = new HashSet<>();
        for (Expression grouping : aggregate.groupings()) {
            if (grouping instanceof NamedExpression ne) {
                names.add(ne.name());
            }
        }
        return names;
    }

    /**
     * Joins the operands on their time series metadata: each side's signature, the labels the match compares, is the join
     * key next to the step, and the result's time series metadata is the probe side's with the {@code group_x} labels
     * written in. A scalar operand joins on the step alone.
     */
    private IntermediateResult joinOnTimeSeriesMetadata(TranslationContext context) {
        PromqlCommand cmd = context.cmd();
        TranslationContext operands = context.withRequired(open());
        IntermediateResult left = operands.translateIntermediate(left(), new NameId(), new NameId());
        IntermediateResult right = operands.translateIntermediate(right(), new NameId(), new NameId());
        boolean leftScalar = returnsScalar(left());
        boolean rightScalar = returnsScalar(right());
        if (leftScalar && rightScalar && cmd.start().value() != null) {
            // A command without a time range lists no steps. There the right scalar probes, as a vector would.
            return joinOnSteps(context, left, right);
        }
        Input oriented = orient(context, left, right);
        if (leftScalar || rightScalar) {
            return joinScalar(context, oriented);
        }
        Input sides = oriented.withSides(pin(context, oriented.probe(), true), pin(context, oriented.build(), true));
        IntermediateResult probe = sides.probe();
        IntermediateResult build = sides.build();

        Attribute probeMetadata = timeSeriesMetadata(probe.plan());
        Alias probeSignature = signature(context, probeMetadata, sides.probeOperand());
        LogicalPlan probePlan = new Eval(cmd.source(), probe.plan(), List.of(probeSignature));

        Attribute buildMetadata = timeSeriesMetadata(build.plan());
        Alias buildSignature = signature(context, buildMetadata, sides.buildOperand());
        var buildColumns = new ArrayList<Alias>(List.of(buildSignature));
        List<Attribute> added = new ArrayList<>(List.of(build.valueColumn()));
        Map<String, Expression> includes = new HashMap<>();
        for (String included : match.groupingLabels()) {
            Alias column = new Alias(cmd.source(), included, includeValue(context, buildMetadata, sides.buildOperand(), included));
            buildColumns.add(column);
            added.add(column.toAttribute());
            includes.put(included, column.toAttribute());
        }
        // The build side's time series metadata and signature only serve the join, so the result does not carry them.
        List<Attribute> buildFields = List.of(build.step(), buildSignature.toAttribute());
        var projection = new ArrayList<NamedExpression>(buildFields);
        projection.addAll(added);
        LogicalPlan buildPlan = new Project(cmd.source(), new Eval(cmd.source(), build.plan(), buildColumns), projection);
        if (this instanceof VectorBinarySet) {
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

        LogicalPlan join = new HashJoin(
            cmd.source(),
            probePlan,
            buildPlan,
            List.of(probe.step(), probeSignature.toAttribute()),
            buildFields,
            added,
            joinKind()
        );
        Expression metadata = resultTimeSeriesMetadata(context, probeMetadata, includes);
        return finishOnTimeSeriesMetadata(context, join, probe.step(), sides.leftValue(), sides.rightValue(), metadata);
    }

    /** A scalar has one row per step, which every series of the vector shares. The scalar always builds. */
    private IntermediateResult joinScalar(TranslationContext context, Input oriented) {
        PromqlCommand cmd = context.cmd();
        boolean vectorProbe = returnsScalar(oriented.probeOperand()) == false;
        IntermediateResult probe = pin(context, oriented.probe(), vectorProbe);
        IntermediateResult build = pin(context, oriented.build(), false);
        LogicalPlan join = joinOnStep(cmd, probe.plan(), probe.step(), build);
        Expression buildValue = scalarRead(cmd, build.value());
        Expression left = oriented.swapped() ? buildValue : probe.value();
        Expression right = oriented.swapped() ? probe.value() : buildValue;
        if (vectorProbe == false) {
            return finishJoin(context, TranslationSchema.EMPTY, join, probe.step(), left, right, List.of());
        }
        Expression metadata = resultTimeSeriesMetadata(context, timeSeriesMetadata(probe.plan()), Map.of());
        return finishOnTimeSeriesMetadata(context, join, probe.step(), left, right, metadata);
    }

    /**
     * Two scalars joined on the steps of the command. A scalar has a value at every step, {@code NaN} where its vector has
     * no single element, so neither operand's rows are the steps of the result. Probing one operand would drop a step where
     * it has no row, or keep it, depending on the side the operand stands on. The command's steps probe instead, and each
     * operand joins them as a build side.
     */
    private IntermediateResult joinOnSteps(TranslationContext context, IntermediateResult left, IntermediateResult right) {
        PromqlCommand cmd = context.cmd();
        LogicalPlan plan = PromqlLogicalPlanBuilder.buildLocalRelation(cmd);
        Attribute step = plan.output().getFirst();
        IntermediateResult leftBuild = pin(context, reidentify(context, left), false);
        plan = joinOnStep(cmd, plan, step, leftBuild);
        IntermediateResult rightBuild = pin(context, reidentify(context, right), false);
        plan = joinOnStep(cmd, plan, step, rightBuild);
        Expression leftValue = scalarRead(cmd, leftBuild.value());
        Expression rightValue = scalarRead(cmd, rightBuild.value());
        return finishJoin(context, TranslationSchema.EMPTY, plan, step, leftValue, rightValue, List.of());
    }

    /**
     * A scalar's value where it joins. {@code scalar()} is {@code NaN} where its vector has no single element, and where it
     * has none at all the scalar has no row, so the join leaves its value null on the probe side's rows.
     */
    private static Expression scalarRead(PromqlCommand cmd, Expression value) {
        return new Coalesce(cmd.source(), value, List.of(new Literal(cmd.source(), Double.NaN, DataType.DOUBLE)));
    }

    /** The outer join of {@code probe} with the scalar {@code build} on the step alone, which keeps every probe row. */
    private static LogicalPlan joinOnStep(PromqlCommand cmd, LogicalPlan probe, Attribute probeStep, IntermediateResult build) {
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
     * The joined rows under the result's time series metadata {@code metadata}, read out into the labels this operator
     * declares and the ones the enclosing translation asks for.
     */
    private IntermediateResult finishOnTimeSeriesMetadata(
        TranslationContext context,
        LogicalPlan join,
        Attribute step,
        Expression left,
        Expression right,
        Expression metadata
    ) {
        Alias resultMetadata = new Alias(source(), MetadataAttribute.TIMESERIES, metadata, new NameId());
        IntermediateResult joined = finishJoin(context, open(), join, step, left, right, List.of(resultMetadata));
        return readOutTimeSeriesMetadata(context, joined.plan(), resultMetadata.toAttribute(), joined.valueColumn(), joined.step());
    }

    /**
     * The table {@code plan} of the result's value, step and time series metadata {@code metadataColumn}, read out into the
     * labels this operator declares and the ones the enclosing translation asks for.
     */
    private IntermediateResult readOutTimeSeriesMetadata(
        TranslationContext context,
        LogicalPlan plan,
        Attribute metadataColumn,
        Attribute value,
        Attribute step
    ) {
        var declared = new TreeSet<String>();
        for (Attribute attribute : output()) {
            if (MetadataAttribute.isTimeSeriesAttributeName(attribute.name()) == false) {
                declared.add(TranslationContext.mapFinite(attribute));
            }
        }
        var columns = new LinkedHashSet<>(context.required().labels());
        columns.addAll(declared);
        Set<Set<String>> skips = Set.of();
        if (hasTimeSeriesMetadata(output())) {
            skips = context.required().isOpen() ? context.required().skips() : open().skips();
        }
        TranslationSchema wanted = new TranslationSchema(columns, skips);
        return context.fromTimeSeriesMetadata(plan, metadataColumn, wanted, declared, value, step);
    }

    /**
     * {@code a or b}: every series of {@code a}, and each series of {@code b} no series of {@code a} matches, with the matching
     * modifiers or on every label but the metric name, so {@code a or<M> b} is {@code a} beside {@code b unless<M> a}. Each
     * branch lines up as its value, its step and the time series metadata of its labels, under names no branch column has.
     */
    private IntermediateResult translateUnion(TranslationContext context) {
        PromqlCommand cmd = context.cmd();
        Source source = cmd.source();
        TranslationContext operands = context.withRequired(open());
        var unmatched = new VectorBinarySet(source(), right(), left(), match, enableTsMetaFunctions, VectorBinarySet.SetOp.SUBTRACT);
        var branches = new ArrayList<LogicalPlan>();
        for (LogicalPlan operand : List.of(left(), unmatched)) {
            // A branch of the union, not the frame's table: its step takes an identity of its own.
            IntermediateResult branch = operands.translateIntermediate(operand, new NameId(), new NameId());
            // The right branch keeps the series of the right operand, which carry its metric name, as the left ones do.
            LogicalPlan named = operand == unmatched ? right() : left();
            Expression metadata = context.withMetricName(context.timeSeriesMetadata(branch), named);
            // Each branch without the rows that have no sample: an absent left series does not shadow a present right one.
            LogicalPlan plan = new Filter(source, branch.plan(), new IsNotNull(source, branch.valueColumn()));
            // Under names no branch column has: an Eval shadowing one leaves its channel in the page (#158164).
            var columns = List.of(
                new Alias(source, UNION_VALUE, new ToDouble(source, branch.valueColumn())),
                new Alias(source, UNION_STEP, branch.step()),
                new Alias(source, UNION_METADATA, metadata)
            );
            plan = new Eval(source, plan, columns);
            branches.add(new Project(source, plan, columns.stream().<NamedExpression>map(Alias::toAttribute).toList()));
        }
        // Typed up front: the branch values resolve only once the analyzer binds their aggregates, after which it would not
        // resolve the union's own output again.
        Attribute value = new ReferenceAttribute(source, UNION_VALUE, DataType.DOUBLE);
        DataType stepType = cmd.stepAttribute().resolved() ? cmd.stepAttribute().dataType() : DataType.DATETIME;
        Attribute step = new ReferenceAttribute(source, UNION_STEP, stepType);
        Attribute metadata = new ReferenceAttribute(source, UNION_METADATA, DataType.KEYWORD);
        LogicalPlan union = new UnionAll(source, branches, List.of(value, step, metadata));
        // The step under the enclosing frame's identity, as a join exposes it: what else the frame holds reads the step by
        // that id - time(), a scalar beside the union, the aggregate over it. Every branch defines its step under another.
        Alias stepAlias = new Alias(source, cmd.stepColumnName(), step, context.stepAttr().id());
        // The value under a column of its own: the analyzer pushes a conversion of a union's output into its branches as a
        // column of their own, which a join over the union would not carry.
        Alias valueAlias = new Alias(source, cmd.valueColumnName(), value, new NameId());
        LogicalPlan plan = new Eval(source, union, List.of(valueAlias, stepAlias));
        // The result carries its value, step and time series metadata alone, as a join does.
        plan = new Project(source, plan, List.of(valueAlias.toAttribute(), stepAlias.toAttribute(), metadata));
        return readOutTimeSeriesMetadata(context, plan, metadata, valueAlias.toAttribute(), stepAlias.toAttribute());
    }

    /**
     * The labels the match compares, the join key. Prometheus leaves {@code __name__} out of a signature unless {@code on}
     * lists it, and a source that stores no {@code __name__} still reads one metric per selector, which such an {@code on}
     * compares.
     */
    private Alias signature(TranslationContext context, Attribute metadata, LogicalPlan operand) {
        String metric = listsMetricName() ? PromqlLabels.metricName(operand) : null;
        Expression compared = metric == null ? metadata : withMetricName(context, metadata, metric);
        Expression signature;
        if (match.filter() == VectorMatch.Filter.ON) {
            signature = filterLabels(context, compared, match.filterLabels(), false);
        } else {
            var ignored = new TreeSet<>(match.filterLabels());
            ignored.add(LabelMatcher.NAME);
            signature = filterLabels(context, compared, ignored, true);
        }
        return new Alias(context.cmd().source(), TranslationContext.SIGNATURE, signature);
    }

    /**
     * {@code metadata} naming the metric {@code metric} where it holds no {@code __name__}: a series that stores its own keeps
     * it, even where it differs from the field a selector reads.
     */
    public static Expression withMetricName(TranslationContext context, Expression metadata, String metric) {
        Source source = metadata.source();
        Literal name = Literal.keyword(source, LabelMatcher.NAME);
        return new Case(
            source,
            new IsNull(source, new TimeSeriesMetadataPath(source, metadata, name, context.roots())),
            List.of(
                new TimeSeriesMetadataSet(
                    source,
                    metadata,
                    name,
                    Literal.keyword(source, metric),
                    context.labelPath(LabelMatcher.NAME),
                    context.roots()
                ),
                metadata
            )
        );
    }

    /** A {@code group_x (__name__)} copies the metric name, which the one side may not store although its selector names it. */
    private static Expression includeValue(TranslationContext context, Expression oneMetadata, LogicalPlan oneOperand, String included) {
        Source source = oneMetadata.source();
        Literal label = Literal.keyword(source, context.labelName(included));
        Expression stored = new TimeSeriesMetadataPath(source, oneMetadata, label, context.roots());
        String metric = LabelMatcher.NAME.equals(included) ? PromqlLabels.metricName(oneOperand) : null;
        return metric == null ? stored : new Coalesce(source, stored, List.of(Literal.keyword(source, metric)));
    }

    /**
     * Prometheus' {@code resultMetric}, the many side's labels narrowed by a one-to-one match with {@code group_x} labels copied
     * in. Set operators keep the left series as they are.
     */
    private Expression resultTimeSeriesMetadata(TranslationContext context, Expression many, Map<String, Expression> includes) {
        if (this instanceof VectorBinarySet) {
            return many;
        }
        Expression metadata = many;
        if (dropMetricName) {
            metadata = filterLabels(context, metadata, List.of(LabelMatcher.NAME), true);
        }
        if (match.grouping() == Joining.NONE && match.filter() != VectorMatch.Filter.NONE) {
            metadata = filterLabels(context, metadata, match.filterLabels(), match.filter() != VectorMatch.Filter.ON);
        }
        for (String included : match.groupingLabels()) {
            Source source = metadata.source();
            metadata = new TimeSeriesMetadataSet(
                source,
                metadata,
                Literal.keyword(source, context.labelName(included)),
                includes.get(included),
                context.labelPath(included),
                context.roots()
            );
        }
        return metadata;
    }

    /** {@code metadata} with only {@code labels}, or without them when {@code exclude}. */
    private static Expression filterLabels(TranslationContext context, Expression metadata, Collection<String> labels, boolean exclude) {
        Source source = metadata.source();
        List<Expression> names = new TreeSet<>(labels.stream().map(context::labelName).toList()).stream()
            .<Expression>map(name -> Literal.keyword(source, name))
            .toList();
        return new TimeSeriesMetadataFilter(source, metadata, names, exclude, context.roots());
    }

    /**
     * A filter comparison of a vector against a scalar that reads no source: the vector, aggregated per series, keeps the
     * series the comparison holds for, with its own value whichever side the scalar is on, as Prometheus does. A vector
     * that reads no source either, as {@code vector(1)} does, has no series to aggregate: it stays an expression of the
     * step, like every other operator over it, without a value where the comparison fails.
     * <p>
     * A scalar that is a table of its own, as a {@code scalar()} over an aggregate is, has no value the vector's plan could
     * read: the comparison joins it on the step, like a scalar read from the source.
     * <p>
     * Without the time series metadata functions the comparison is at the top level with a literal on the right: its left
     * operand passes through, and {@link TranslationContext#translateIntermediate} filters it once collapsed.
     */
    private IntermediateResult translateFilter(TranslationContext context) {
        if (enableTsMetaFunctions == false) {
            IntermediateResult left = context.translate(left());
            return left.with(left.plan(), left.schema(), new ToDouble(left.value().source(), left.value()));
        }
        boolean scalarLeft = PromqlPlan.returnsScalar(left());
        IntermediateResult scalar = context.translate(scalarLeft ? left() : right());
        if (scalar.kind() == Kind.AFTER_INITIAL_AGGREGATE) {
            context.joining(this);
            return joinOnTimeSeriesMetadata(context);
        }
        LogicalPlan operand = scalarLeft ? right() : left();
        // The comparison filters each series, so the vector keeps one row per series up to the filter.
        TranslationContext perSeries = context.withRequired(union(context.required(), open()));
        IntermediateResult vector = perSeries.translate(operand);
        IntermediateResult table = vector.kind().afterInitialAggregation || hasSourceBackedExpression(operand) == false
            ? vector
            : context.collapse(vector, vector.schema(), vector.value());
        Expression value = new ToDouble(table.value().source(), table.value());
        Expression threshold = new ToDouble(scalar.value().source(), scalar.value());
        Expression condition = scalarLeft
            ? binaryOp().asFunction().create(source(), threshold, value, context.configuration())
            : binaryOp().asFunction().create(source(), value, threshold, context.configuration());
        if (table.kind().afterInitialAggregation == false) {
            return table.with(table.plan(), table.schema(), new Case(source(), condition, List.of(value, Literal.NULL)));
        }
        return table.with(new Filter(source(), table.plan(), condition), table.schema(), table.value());
    }

    /**
     * Translates a vector-matched join operator into an {@link HashJoin}: each operand becomes an independent series
     * pipeline, joined on shared {@code step} + label keys, and the result value is computed on the joined rows.
     * The operands compile against the labels the join requires, like any other schema push-down: a required label
     * comes back as a concrete column wherever the operand can carry it, and a label the operand dropped stays
     * absent and null-fills at the join.
     * <p>
     * The block has three rules: how the sides are ordered (which operand probes, which builds and is re-identified), how
     * the fields are placed (each side's match key packed next to step, the build side's value and {@code group_x} labels
     * carried across, every result label bound to the operand carrying it or to null) and what is projected (the build
     * side down to its join fields, the result down to value, step and the schema's labels). The result exposes its step
     * column under the enclosing translation's step identity, and a label the match dropped null-fills rather than leaking
     * from an operand.
     */
    private IntermediateResult translateJoin(TranslationContext context) {
        // A join result is finite: its label set is the operator schema plus whatever the enclosing translation asks
        // for by name (null-filled when the match dropped it). Time series metadata stops here as it does at a `by`.
        TranslationSchema schema = union(finite(TranslationContext.mapFinite(output())), finite(context.required().labels()));
        TranslationSchema childSchema = schema;
        if (match.filter() == VectorMatch.Filter.ON) {
            childSchema = union(childSchema, finite(match.filterLabels()));
        } else if (match.filter() == VectorMatch.Filter.IGNORING) {
            // The key is each operand's own label set minus the ignored labels: its time series metadata without them.
            childSchema = union(childSchema, open(match.filterLabels()));
        } else {
            // No on/ignoring: the key is each operand's whole label set. The verifier admits only operands with
            // concrete label sets here, so the operator's declared output already names every label of both sides
            // and the schema needs no widening.
            assert match.filter() == VectorMatch.Filter.NONE : "unexpected vector match filter " + match.filter();
            assert hasTimeSeriesMetadata(left().output()) == false && hasTimeSeriesMetadata(right().output()) == false
                : "invariant: an unmatched join needs operands with concrete label sets [" + sourceText() + "]";
        }
        TranslationContext childTranslation = context.withRequired(childSchema);
        List<Attribute> declared = output();
        IntermediateResult left = childTranslation.translateIntermediate(left(), new NameId(), new NameId());
        IntermediateResult right = childTranslation.translateIntermediate(right(), new NameId(), new NameId());
        Input sides = orient(context, left, right);
        LogicalPlan join = emitJoin(context, sides.probe(), sides.build(), keyLabels(left, right));
        List<NamedExpression> labels = bindOutput(schema, declared, sides.probe(), sides.build());
        return finishJoin(context, schema, join, sides.probe().step(), sides.leftValue(), sides.rightValue(), labels);
    }

    /**
     * The labels both sides pack into the match key, in one shared order: the on(...) labels as written, otherwise the
     * union of the operands' labels minus the ignored ones, sorted by name. A side that lacks a key label packs null
     * there, so the key behaves like a Prometheus signature: a label absent on both sides does not discriminate, a label
     * present on one side only never matches. Operands over different label sets therefore evaluate to the empty
     * vector, and the order in which each operand declares its labels is irrelevant.
     */
    private List<String> keyLabels(IntermediateResult left, IntermediateResult right) {
        if (match.filter() == VectorMatch.Filter.ON) {
            return List.copyOf(match.filterLabels());
        }
        var names = new TreeSet<>(left.schema().labels());
        names.addAll(right.schema().labels());
        names.removeAll(match.filterLabels());
        return List.copyOf(names);
    }

    /**
     * The operator's value computed on the joined rows from the {@code left} and {@code right} operand values, then the
     * finished table: value and {@code step} exposed under this frame's identities, {@code labels} defined, comparison
     * filter mode applied, and everything else projected away.
     */
    private IntermediateResult finishJoin(
        TranslationContext context,
        TranslationSchema schema,
        LogicalPlan join,
        Attribute step,
        Expression left,
        Expression right,
        List<? extends NamedExpression> labels
    ) {
        PromqlCommand cmd = context.cmd();
        List<Attribute> labelColumns = labels.stream().map(NamedExpression::toAttribute).toList();
        Expression lhs = new ToDouble(left.source(), left);
        Expression rhs = new ToDouble(right.source(), right);
        Expression value;
        Expression filter = null;
        if (this instanceof VectorBinarySet set) {
            // and keeps the left series a right one matches, which are the rows of its join. unless keeps the left series no
            // right one matches: the rows its join left without a right value. The others are no element of the result, so
            // they are filtered rather than left without a value, which a node not reading it, as timestamp, would keep.
            value = lhs;
            filter = set.op() == VectorBinarySet.SetOp.SUBTRACT ? new IsNull(source(), right) : null;
        } else {
            Expression result = binaryOp().asFunction().create(source(), lhs, rhs, context.configuration());
            // A filter keeps the vector's value, wherever the scalar sits, as Prometheus does.
            Expression kept = returnsScalar(left()) ? rhs : lhs;
            value = filterMode() ? kept : new ToDouble(result.source(), result);
            filter = filterMode() ? result : null;
        }
        // Expose the step under the enclosing frame's step identity so enclosing translations (union branches, parent
        // aggregates) resolve it by id, not just by name.
        Alias stepAlias = new Alias(step.source(), step.name(), step, context.stepAttr().id());
        Alias valueAlias = new Alias(source(), cmd.valueColumnName(), value, new NameId());
        var definitions = new ArrayList<Alias>(List.of(valueAlias, stepAlias));
        definitions.addAll(defined(labels));
        LogicalPlan plan = new Eval(cmd.source(), join, definitions);
        if (filter != null) {
            plan = new Filter(source(), plan, filter);
        }
        var output = new ArrayList<NamedExpression>(List.of(valueAlias.toAttribute(), stepAlias.toAttribute()));
        output.addAll(labelColumns);
        return new IntermediateResult(
            new Project(cmd.source(), plan, output),
            schema,
            valueAlias.toAttribute(),
            stepAlias.toAttribute(),
            null,
            Kind.AFTER_INITIAL_AGGREGATE
        );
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
        if (context.enableTsMetaFunctions()
            && (input.plan().anyMatch(UnionAll.class::isInstance)
                || holdsUnboundAttribute(input)
                || input.plan().collect(Aggregate.class).size() > 1)) {
            // Renaming in place rebuilds every attribute of the plan. A union keeps its output aligned with its branches by
            // attribute ids, which that would desync, and the analyzer takes a rebuilt unresolved attribute for one it already
            // failed to bind: the value of a nested aggregate, or whatever reads a metric no index maps, would stay unbound.
            // Only the value moves under a name of its own, pinned as the join holds it among its added fields, which the
            // analyzer does not bind either.
            Alias renamed = new Alias(input.valueColumn().source(), valueName, input.valueColumn(), new NameId());
            LogicalPlan plan = new Eval(cmd.source(), input.plan(), List.of(renamed));
            Attribute value = TranslationContext.pinned(renamed);
            return new IntermediateResult(plan, input.schema(), value, input.step(), input.pendingFilter(), input.kind());
        }
        LogicalPlan plan = input.plan()
            .transformExpressionsDown(Expression.class, e -> reidExpr(renamed(e, cmd.valueColumnName(), valueName), ids));
        Expression value = reidExpr(renamed(input.valueColumn(), cmd.valueColumnName(), valueName), ids);
        Attribute step = (Attribute) reidExpr(input.step(), ids);
        return new IntermediateResult(plan, input.schema(), value, step, input.pendingFilter(), input.kind());
    }

    /** Whether the value of {@code input} or anything its plan reads is an attribute the analyzer has not bound yet. */
    private static boolean holdsUnboundAttribute(IntermediateResult input) {
        return input.valueColumn() instanceof UnresolvedAttribute
            || input.plan().anyMatch(p -> Expressions.anyMatch(p.expressions(), UnresolvedAttribute.class::isInstance));
    }

    /** The inner join of the two operands on step plus the packed match key. */
    private LogicalPlan emitJoin(TranslationContext context, IntermediateResult probe, IntermediateResult build, List<String> keyLabels) {
        PromqlCommand cmd = context.cmd();
        KeyedSide probeInput = emitInput(context, probe, keyLabels);
        KeyedSide buildInput = emitInput(context, build, keyLabels);

        // The build side carries its join fields plus what the join adds: its value and the group_x labels. Neither can
        // already be a join field (the step, or the freshly packed key), so the two lists are disjoint.
        List<Attribute> added = addedFields(build);
        List<NamedExpression> projection = new ArrayList<>(buildInput.fields());
        projection.addAll(added);
        LogicalPlan buildPlan = new Project(cmd.source(), buildInput.plan(), projection);

        return new HashJoin(cmd.source(), probeInput.plan(), buildPlan, probeInput.fields(), buildInput.fields(), added, joinKind());
    }

    /** The columns the join adds from the build side: its value and the labels a group_x modifier copies over. */
    private List<Attribute> addedFields(IntermediateResult build) {
        List<Attribute> fields = new ArrayList<>();
        fields.add(build.valueColumn());
        for (String name : match.groupingLabels()) {
            Attribute field = build.label(name);
            if (field != null) {
                fields.add(field);
            }
        }
        return fields;
    }

    /** One side's plan with its match key defined and packed next to step; step alone when the key is empty. */
    private KeyedSide emitInput(TranslationContext context, IntermediateResult input, List<String> keyLabels) {
        PromqlCommand cmd = context.cmd();
        List<NamedExpression> key = joinKey(context, input, keyLabels);
        List<Alias> nullFills = defined(key);
        LogicalPlan plan = nullFills.isEmpty() ? input.plan() : new Eval(cmd.source(), input.plan(), nullFills);
        if (key.isEmpty()) {
            return new KeyedSide(plan, List.of(input.step()));
        }
        List<Attribute> keyColumns = key.stream().map(NamedExpression::toAttribute).toList();
        Attribute packed = new ReferenceAttribute(cmd.source(), null, PackDims.PACKED_FIELD_NAME, DataType.KEYWORD);
        return new KeyedSide(new PackDims(cmd.source(), plan, keyColumns, packed), List.of(input.step(), packed));
    }

    /**
     * The operand's match key columns: its time series metadata without the ignored labels, then the shared key labels,
     * each as the operand's own column or a null where it lacks the label.
     */
    private List<NamedExpression> joinKey(TranslationContext context, IntermediateResult input, List<String> keyLabels) {
        var key = new ArrayList<NamedExpression>();
        if (match.filter() != VectorMatch.Filter.ON) {
            TranslationSchema surviving = intersect(input.schema(), match.filterLabels());
            for (Set<String> skip : TranslationContext.finestFirst(surviving.skips())) {
                NamedExpression packed = context.packing(input, skip);
                assert packed != null : "invariant: packing " + skip + " must be carried by the operand";
                key.add(packed);
                if (context.enableTsMetaFunctions()) {
                    // every coarser packing is the finest one with more labels left out: it adds nothing to the key
                    break;
                }
            }
        }
        for (String name : keyLabels) {
            Attribute attribute = input.label(name);
            key.add(attribute != null ? attribute : TranslationContext.emitNullExpression(TranslationContext.mapToRef(name)));
        }
        return key;
    }

    /** The join result's label columns: every schema label bound to the operand carrying it, or to null. */
    private List<NamedExpression> bindOutput(
        TranslationSchema schema,
        List<Attribute> declared,
        IntermediateResult probe,
        IntermediateResult build
    ) {
        var output = new ArrayList<NamedExpression>();
        for (String name : schema.labels()) {
            // A label the match semantics dropped (e.g. on(...) narrowing) may still be required by an enclosing
            // translation; it must come back null rather than leak through from an operand.
            Attribute declaredAttr = TranslationContext.find(declared, name);
            if (declaredAttr == null) {
                output.add(TranslationContext.emitNullExpression(TranslationContext.mapToRef(name)));
                continue;
            }
            // Null-fill under the operator's own attribute when the carrying operand lacks the label, so the command
            // projection binds it by identity.
            Attribute attribute = match.groupingLabels().contains(name) ? build.label(name) : probe.label(name);
            output.add(attribute != null ? attribute : TranslationContext.emitNullExpression(declaredAttr));
        }
        return output;
    }

    /**
     * The probe side keeps its identities. The build side is re-identified so a self-join has distinct attributes on each
     * side. A left scalar builds, as the vector's series are the rows of the result.
     */
    private Input orient(TranslationContext context, IntermediateResult left, IntermediateResult right) {
        boolean swapped = match.grouping() == Joining.RIGHT || returnsScalar(left());
        IntermediateResult probe = swapped ? right : left;
        IntermediateResult build = reidentify(context, swapped ? left : right);
        return new Input(probe, build, swapped ? right() : left(), swapped ? left() : right(), swapped);
    }

    private HashJoin.Kind joinKind() {
        if (this instanceof VectorBinarySet set) {
            // unless keeps the left series no right one matches, so it keeps every left row of the join
            return set.op() == VectorBinarySet.SetOp.SUBTRACT ? HashJoin.Kind.PROMQL_MANY_TO_ONE_OUTER : HashJoin.Kind.PROMQL_MANY_TO_ONE;
        }
        return match.grouping() == Joining.NONE ? HashJoin.Kind.PROMQL_ONE_TO_ONE : HashJoin.Kind.PROMQL_MANY_TO_ONE;
    }

    /**
     * A side down to its value, step and, unless it is a scalar, time series metadata, without the steps it has no sample
     * at. A leftover column misaligns the join's fields (#158164).
     */
    private static IntermediateResult pin(TranslationContext context, IntermediateResult side, boolean withMetadata) {
        PromqlCommand cmd = context.cmd();
        Alias value = new Alias(
            cmd.source(),
            TemporaryNameGenerator.locallyUniqueTemporaryName(cmd.valueColumnName()),
            new ToDouble(cmd.source(), side.valueColumn())
        );
        Attribute valueColumn = TranslationContext.pinned(value);
        var columns = new ArrayList<Alias>(List.of(value));
        var output = new ArrayList<NamedExpression>(List.of(valueColumn, side.step()));
        if (withMetadata) {
            Alias metadata = new Alias(cmd.source(), MetadataAttribute.TIMESERIES, context.timeSeriesMetadata(side));
            columns.add(metadata);
            output.add(metadata.toAttribute());
        }
        LogicalPlan sampled = new Filter(
            cmd.source(),
            new Eval(cmd.source(), side.plan(), columns),
            new IsNotNull(cmd.source(), valueColumn)
        );
        return new IntermediateResult(
            new Project(cmd.source(), sampled, output),
            side.schema(),
            valueColumn,
            side.step(),
            null,
            side.kind()
        );
    }

    private static Attribute timeSeriesMetadata(LogicalPlan plan) {
        for (Attribute attribute : plan.output()) {
            if (MetadataAttribute.isTimeSeriesAttributeName(attribute.name())) {
                return attribute;
            }
        }
        throw new IllegalStateException("expected " + MetadataAttribute.TIMESERIES + " in " + plan);
    }

    /** The columns among {@code columns} defined inline (aliases) rather than carried by the plan. */
    private static List<Alias> defined(List<? extends NamedExpression> columns) {
        return columns.stream().filter(Alias.class::isInstance).map(Alias.class::cast).toList();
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

    /** Fold left and right aggregates into a single plan. */
    private LogicalPlan emitBinaryOperatorAggregateExpression(IntermediateResult left, IntermediateResult right) {
        var names = new TemporaryNameGenerator.Monotonic();
        var rightAgg = right.plan().collect(Aggregate.class).getFirst();

        var result = left.plan().transformDown(Aggregate.class, leftAgg -> {
            if (sameGroupings(leftAgg, rightAgg) == false) {
                throw new VerificationException("binary operations between vectors with mismatched grouping keys are not yet supported");
            }

            var uniqueAggregates = new LinkedHashSet<Expression>();
            uniqueAggregates.addAll(withFilter(leftAgg.aggregates(), left.pendingFilter()));
            uniqueAggregates.addAll(withFilter(rightAgg.aggregates(), right.pendingFilter()));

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
            result = new Eval(eval.source(), result, eval.fields());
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
