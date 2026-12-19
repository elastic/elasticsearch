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
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.expression.function.Function;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.PackDims;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.promql.CountValuesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlCommand;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlDataType;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlLabels;
import org.elasticsearch.xpack.esql.plan.logical.promql.PromqlPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult.Kind;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;
import org.elasticsearch.xpack.esql.session.Configuration;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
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
    private record Input(IntermediateResult probe, IntermediateResult build, boolean swapped) {
        Expression leftValue() {
            return swapped ? build.value() : probe.value();
        }

        Expression rightValue() {
            return swapped ? probe.value() : build.value();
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

    private List<Attribute> computeOutputAttributes() {
        // Between an instant vector and a scalar,
        // the operator is applied to the value of every data sample in the vector.
        // Therefore, we're returning any grouping attributes (like those created for by (...) and _timeseries) from the vector.
        // If both the left and right are a scalar, this works, too
        // as both outputs will be empty (scalars don't have any grouping attributes).
        if (PromqlPlan.returnsScalar(left())) {
            return dropMetricName && enableTsMetaFunctions ? PromqlLabels.withoutMetricName(right().output()) : right().output();
        }
        if (PromqlPlan.returnsScalar(right())) {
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
        // Labels are told apart by PromQL label name, as the match does: an operand may spell one with the passthrough
        // prefix (`labels.job`).
        Set<String> leftLabels = new HashSet<>(TranslationContext.mapFinite(leftAttrs));
        Set<String> rightLabels = new HashSet<>(TranslationContext.mapFinite(rightAttrs));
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

        // A label is declared under the attribute of the operand that carries it across the join, so the result names it
        // the way that operand does: the group modifier labels come from the "one" side, every other label from the
        // "many" side, which is the left operand unless group_right.
        boolean manyOnRight = match.grouping() == VectorMatch.Joining.RIGHT;
        List<Attribute> many = manyOnRight ? rightAttrs : leftAttrs;
        List<Attribute> one = manyOnRight ? leftAttrs : rightAttrs;
        List<Attribute> result = new ArrayList<>();
        for (String label : outputLabels) {
            boolean copied = match.groupingLabels().contains(label);
            Attribute attr = findAttribute(label, copied ? one : many, copied ? many : one);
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
        if (match != VectorMatch.NONE || PromqlPlan.returnsScalar(left()) || PromqlPlan.returnsScalar(right())) {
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
            if (name.equals("value") == false) {
                labels.add(name);
            }
        }
        return labels;
    }

    /** The attribute carrying a label, from {@code first} where it has the label and from {@code second} otherwise. */
    private static Attribute findAttribute(String label, List<Attribute> first, List<Attribute> second) {
        Attribute attribute = TranslationContext.find(first, label);
        return attribute != null ? attribute : TranslationContext.find(second, label);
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

    /** Translates explicit vector matching as a join; other binary operators compose over a shared frame. */
    @Override
    public IntermediateResult translate(TranslationContext context) {
        return canFoldIntoAggregate() ? translateAggregate(context) : translateJoin(context);
    }

    private boolean canFoldIntoAggregate() {
        if (match.filter() != VectorMatch.Filter.NONE || match.grouping() != Joining.NONE) {
            return false;
        }
        boolean scalarOperand = left().resolved() && getType(left()) == SCALAR || right().resolved() && getType(right()) == SCALAR;
        boolean nestedMatch = anyMatchVectorBinaryOperator(left()) || anyMatchVectorBinaryOperator(right());
        // Operands over one label set fold into a shared aggregate. Different concrete label sets match like
        // Prometheus does, pair by pair on the actual labels, which only the join expresses. A count_values operand
        // aggregates twice, so it cannot share a single aggregate with the other operand either.
        boolean countValues = CountValuesAggregate.usesCountValues(left()) || CountValuesAggregate.usesCountValues(right());
        return scalarOperand || (nestedMatch == false && countValues == false && hasMismatchedLabelSets() == false);
    }

    /** Composes a binary operator as an expression over the operands' shared aggregate. */
    private IntermediateResult translateAggregate(TranslationContext context) {
        // Arithmetic and a bool comparison drop the metric name; so do both operands, folding into one frame.
        TranslationContext frame = dropMetricName ? context.withoutMetricName() : context;
        IntermediateResult left = frame.translate(left());
        Expression leftExpr = new ToDouble(left.value().source(), left.value());
        if (filterMode()) {
            return left.with(left.plan(), left.schema(), leftExpr);
        }

        IntermediateResult right = frame.translate(right());
        Expression rightExpr = new ToDouble(right.value().source(), right.value());
        Expression binaryExpr = binaryOp().asFunction().create(source(), leftExpr, rightExpr, frame.configuration());

        LogicalPlan plan;
        Expression filter;
        if (left.kind().afterInitialAggregation && right.kind().afterInitialAggregation) {
            // A selector over no concrete indices can already be an empty vector with no aggregate to merge.
            if (isEmptyVector(left(), left)) {
                return left;
            }
            if (isEmptyVector(right(), right)) {
                return right;
            }
            plan = emitBinaryOperatorAggregateExpression(left, right);
            filter = null;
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

    private static boolean isEmptyVector(LogicalPlan operand, IntermediateResult translated) {
        return getType(operand) == PromqlDataType.INSTANT_VECTOR
            && translated.plan() instanceof LocalRelation local
            && local.hasEmptySupplier();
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
        Input sides = orient(context.cmd(), left, right);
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
        Expression result = binaryOp().asFunction().create(source(), lhs, rhs, context.configuration());
        // Expose the step under the enclosing frame's step identity so enclosing translations (union branches, parent
        // aggregates) resolve it by id, not just by name.
        Alias stepAlias = new Alias(step.source(), step.name(), step, context.stepAttr().id());
        Alias valueAlias = new Alias(
            source(),
            cmd.valueColumnName(),
            filterMode() ? lhs : new ToDouble(result.source(), result),
            new NameId()
        );
        var definitions = new ArrayList<Alias>(List.of(valueAlias, stepAlias));
        definitions.addAll(defined(labels));
        LogicalPlan plan = new Eval(cmd.source(), join, definitions);
        if (filterMode()) {
            plan = new Filter(source(), plan, result);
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
    private static IntermediateResult reidentify(PromqlCommand cmd, IntermediateResult input) {
        Map<NameId, NameId> ids = new HashMap<>();
        String valueName = TemporaryNameGenerator.locallyUniqueTemporaryName(cmd.valueColumnName());
        LogicalPlan plan = input.plan()
            .transformExpressionsDown(Expression.class, e -> reidExpr(renamed(e, cmd.valueColumnName(), valueName), ids));
        Expression value = reidExpr(renamed(input.valueColumn(), cmd.valueColumnName(), valueName), ids);
        Attribute step = (Attribute) reidExpr(input.step(), ids);
        return new IntermediateResult(plan, input.schema(), value, step, input.pendingFilter(), input.kind());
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

    /** The probe side keeps its identities. The build side is re-identified so a self-join has distinct attributes on each side. */
    private Input orient(PromqlCommand cmd, IntermediateResult left, IntermediateResult right) {
        boolean swapped = match.grouping() == Joining.RIGHT;
        IntermediateResult probe = swapped ? right : left;
        IntermediateResult build = reidentify(cmd, swapped ? left : right);
        return new Input(probe, build, swapped);
    }

    private HashJoin.Kind joinKind() {
        return match.grouping() == Joining.NONE ? HashJoin.Kind.PROMQL_ONE_TO_ONE : HashJoin.Kind.PROMQL_MANY_TO_ONE;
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
                VectorMatch match = vbo.match();
                return match.filter() != VectorMatch.Filter.NONE || match.grouping() != Joining.NONE;
            }
            return false;
        });
    }
}
