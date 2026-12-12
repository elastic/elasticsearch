/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.common.lucene.BytesRefs;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.NodeInfo;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.scalar.conditional.Case;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.NotEquals;
import org.elasticsearch.xpack.esql.expression.promql.function.FloatToLabelValue;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.parser.ParsingException;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

/**
 * The PromQL {@code count_values(label, v)} aggregation: counts the elements sharing each distinct sample value and exposes
 * that value as the label {@code label}. The value label replaces a grouping label of the same name, as in Prometheus.
 */
public final class CountValuesAggregate extends AcrossSeriesAggregate {

    private final Attribute valueLabel;

    public CountValuesAggregate(
        Source source,
        LogicalPlan child,
        PromqlFunctionDefinition definition,
        List<Expression> parameters,
        Grouping grouping,
        List<Attribute> groupings
    ) {
        this(source, child, definition, parameters, grouping, groupings, mintValueLabel(source, parameters));
    }

    /**
     * Rebuilds a node keeping an already minted {@link #valueLabel()}, so the label keeps its identity across rewrites.
     */
    public CountValuesAggregate(
        Source source,
        LogicalPlan child,
        PromqlFunctionDefinition definition,
        List<Expression> parameters,
        Grouping grouping,
        List<Attribute> groupings,
        Attribute valueLabel
    ) {
        super(source, child, definition, parameters, grouping, groupings);
        this.valueLabel = valueLabel;
    }

    private static Attribute mintValueLabel(Source source, List<Expression> parameters) {
        String name = BytesRefs.toString(((Literal) parameters.getFirst()).value());
        return new ReferenceAttribute(source, null, name, DataType.KEYWORD);
    }

    /**
     * The label {@code count_values} derives from each sample value. Its {@code NameId} is minted once, so the analyzer,
     * the output contract and the translated column share one identity, like a stored label.
     */
    public Attribute valueLabel() {
        return valueLabel;
    }

    /** Whether {@code plan} contains a {@code count_values} aggregation. */
    public static boolean usesCountValues(LogicalPlan plan) {
        return plan.anyMatch(CountValuesAggregate.class::isInstance);
    }

    @Override
    protected NodeInfo<PromqlFunctionCall> info() {
        return NodeInfo.create(this, CountValuesAggregate::new, child(), definition(), parameters(), grouping(), groupings(), valueLabel());
    }

    @Override
    public CountValuesAggregate replaceChild(LogicalPlan newChild) {
        return new CountValuesAggregate(source(), newChild, definition(), parameters(), grouping(), groupings(), valueLabel());
    }

    @Override
    public boolean equals(Object o) {
        return super.equals(o) && Objects.equals(valueLabel, ((CountValuesAggregate) o).valueLabel);
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), valueLabel);
    }

    /**
     * The aggregate's labels plus the value label, which replaces a grouping label of the same name as it does in
     * Prometheus.
     */
    @Override
    public List<Attribute> output() {
        List<Attribute> labels = super.output();
        if (grouping() == Grouping.WITHOUT) {
            return labels;
        }
        String valueLabelName = PromqlLabels.labelName(valueLabel);
        List<Attribute> output = new ArrayList<>(labels.size() + 1);
        for (Attribute label : labels) {
            if (PromqlLabels.labelName(label).equals(valueLabelName) == false) {
                output.add(label);
            }
        }
        output.add(valueLabel);
        return output;
    }

    /**
     * {@code count_values} is two aggregation levels: the child collapses to one value per series (an aggregated child
     * already is one), then a regroup by the grouping keys plus the sample value counts the series sharing each value.
     * The value groups as a double so equal values group together whatever their text, and is formatted to the label
     * text once per output group rather than once per series.
     */
    @Override
    public IntermediateResult translate(TranslationContext context) {
        String label = TranslationContext.mapFinite(valueLabel);
        IntermediateResult ir = context.translate(child());
        Expression value = ir.value();
        if (value.resolved() && value.dataType().isHistogram()) {
            throw new ParsingException(source(), "{} function is not yet supported on native histograms", functionName());
        }
        Source source = source();
        if (ir.kind().constant) {
            // A constant child is a single element per step, so it counts 1 under its own value.
            Alias formatted = new Alias(source, valueLabel.name(), new FloatToLabelValue(source, asDouble(value)), valueLabel.id());
            Expression labels = context.set(groupKey(context, ir.container(), label), label, TranslationContext.container(formatted));
            Expression one = new Case(source, new IsNull(source, value), List.of(Literal.NULL, new Literal(source, 1.0, DataType.DOUBLE)));
            return context.eval(ir.with(new Eval(source, ir.plan(), List.of(formatted)), labels, value), one);
        }
        IntermediateResult table = ir.kind().afterInitialAggregation ? ir : context.collapse(ir, ir.container(), ir.value());
        // an unresolved key is found by name, so it takes a name no other column of the result shares
        String keyName = table.valueColumn().resolved() ? label : TemporaryNameGenerator.locallyUniqueTemporaryName(label);
        Alias key = new Alias(source, keyName, groupingKey(table.valueColumn()));
        Attribute keyColumn = TranslationContext.pinned(key);
        IntermediateResult keyed = table.with(new Eval(source, table.plan(), List.of(key)), table.container(), table.value());
        IntermediateResult counted = context.regroup(
            keyed,
            groupKey(context, table.container(), label),
            new Count(source, keyColumn),
            keyColumn
        );
        counted = context.eval(counted, TranslationContext.zeroCountAsNull(counted.valueColumn()));
        // the value is formatted to the label text once per output group rather than once per series, as a column of its own
        Alias formatted = new Alias(source, valueLabel.name(), new FloatToLabelValue(source, keyColumn), valueLabel.id());
        Expression labels = context.set(counted.container(), label, TranslationContext.container(formatted));
        return counted.with(new Eval(source, counted.plan(), List.of(formatted)), labels, counted.value());
    }

    /** The labels the series are counted within: the ones by keeps, or all but the ones without leaves out; never the value's. */
    private Expression groupKey(TranslationContext context, Expression container, String label) {
        List<String> listed = TranslationContext.mapFinite(groupings());
        if (grouping() == Grouping.WITHOUT) {
            List<String> left = new ArrayList<>(context.withoutLabels(listed));
            left.add(label);
            return context.without(context.timeSeriesMetadata(new IntermediateResult(null, container, null, null)), left);
        }
        List<String> kept = listed.stream().filter(k -> k.equals(label) == false).toList();
        return kept.isEmpty() ? null : context.keep(container, kept);
    }

    private Expression asDouble(Expression value) {
        return value.resolved() && value.dataType() == DataType.DOUBLE ? value : new ToDouble(source(), value);
    }

    /**
     * The value as a double grouping key. Packed multi-key hashing compares a double's raw bits, so a value that can be
     * NaN maps every NaN payload to the one canonical NaN; a whole number never converts to NaN.
     * <p>
     * A value still unresolved here reads a metric the index does not map. Its type is known only once the analyzer resolves
     * it, so the key stays tied to the value and is converted then: null where the missing field reads as null, whatever
     * the value computes otherwise (such as {@code absent}, which is 1), and a verification failure elsewhere.
     */
    private Expression groupingKey(Attribute value) {
        Expression asDouble = asDouble(value);
        if (value.resolved() && value.dataType().noCounter().isWholeNumber()) {
            return asDouble;
        }
        Source source = source();
        return new Case(
            source,
            new NotEquals(source, asDouble, asDouble),
            List.of(new Literal(source, Double.NaN, DataType.DOUBLE), asDouble)
        );
    }
}
