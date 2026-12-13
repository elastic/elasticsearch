/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.common.logging.HeaderWarning;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Values;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToDouble;
import org.elasticsearch.xpack.esql.expression.promql.function.FunctionType;
import org.elasticsearch.xpack.esql.expression.promql.function.PromqlFunctionDefinition;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TemporaryNameGenerator;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Selector;

import java.util.List;

import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlLabels.PROMETHEUS_LABELS_PREFIX;

/**
 * Base class for PromQL histogram functions that evaluate classic histogram buckets grouped by their {@code le} label.
 */
public abstract sealed class HistogramFunctionCall extends PromqlFunctionCall permits HistogramFraction, HistogramQuantile {
    public static final String LE_LABEL = "le";

    private volatile List<Attribute> output;

    protected HistogramFunctionCall(Source source, LogicalPlan child, PromqlFunctionDefinition definition, List<Expression> parameters) {
        super(source, child, definition, parameters);
    }

    /**
     * Builds the aggregate expression for this function call:
     * The aggregate expression will be invoked with the bucket counts and their upper bounds (the le labels).
     */
    public abstract Expression buildAggregateFunction(Expression count, Expression upperBound);

    @Override
    public final List<Attribute> output() {
        if (output == null) {
            output = child().output()
                .stream()
                .filter(attr -> MetadataAttribute.isTimeSeriesAttributeName(attr.name()) || LE_LABEL.equals(labelName(attr)) == false)
                .toList();
        }
        return output;
    }

    @Override
    public final FunctionType functionType() {
        return FunctionType.HISTOGRAM;
    }

    @Override
    public boolean isIdentityTransparent() {
        // Reshapes labels (drops `le`) but is not a grouping boundary for relabel placement: a relabel below it still
        // feeds the enclosing aggregation.
        return true;
    }

    private static String labelName(Attribute attribute) {
        String fieldName;
        if (attribute instanceof FieldAttribute fieldAttribute) {
            fieldName = fieldAttribute.fieldName().string();
        } else {
            fieldName = attribute.name();
        }
        if (fieldName.startsWith(PROMETHEUS_LABELS_PREFIX)) {
            return fieldName.substring(PROMETHEUS_LABELS_PREFIX.length());
        }
        return fieldName;
    }

    @Override
    public IntermediateResult translate(TranslationContext context) {
        // Classic histogram functions collapse the `le` bucket dimension like a `without (le)` would, and read the
        // bucket bound off the `le` label itself.
        List<String> le = List.of(HistogramFunctionCall.LE_LABEL);
        IntermediateResult result = context.translate(child());
        if (result.kind().constant) {
            return result;
        }

        // native histograms - distinguishable only at this point in planning are regular value transformations.
        if (result.value().resolved() && result.value().dataType().isHistogram()) {
            return new ValueTransformationFunction(source(), child(), definition(), parameters()).translate(context);
        }

        // Classic counter-backed histograms need the special treatment below.
        if (lacksLe(context)) {
            // like prometheus, return warning and drop series w/o `le`
            HeaderWarning.addWarning(functionName() + ": input vector has no le label; no buckets to evaluate");
            var skipAllFilter = new Filter(source(), result.plan(), Literal.FALSE);
            var nullGrouping = new Values(source(), new Literal(source(), null, DataType.DOUBLE));
            IntermediateResult skipped = result.with(skipAllFilter, result.container(), result.value());
            return skipped.kind().afterInitialAggregation
                ? context.regroup(skipped, result.container(), nullGrouping)
                : context.collapse(skipped, result.container(), nullGrouping);
        }

        if (result.kind().afterInitialAggregation == false) {
            // a series is its labels but le with its le beside them: the series collapse by both, and regroup by the first
            Alias bucket = new Alias(
                source(),
                TemporaryNameGenerator.locallyUniqueTemporaryName(LE_LABEL),
                context.keep(result.container(), le)
            );
            IntermediateResult series = context.collapse(result, context.without(result.container(), le), result.value(), bucket);
            Expression upperBound = context.read(TranslationContext.container(bucket), LE_LABEL);
            return context.regroup(series, series.container(), buildAggregateFunction(new ToDouble(source(), series.value()), upperBound));
        }
        // Bucket counts are consumed as doubles; counter buckets are frequently integer/long typed, so cast explicitly.
        Expression count = new ToDouble(source(), result.value());
        Expression upperBound = context.read(result.container(), HistogramFunctionCall.LE_LABEL);
        return context.regroup(result, context.without(result.container(), le), buildAggregateFunction(count, upperBound));
    }

    /** Whether the series lack the {@code le} label: no node below keeps it, or the source holds none. */
    private boolean lacksLe(TranslationContext context) {
        return holdsLe(child(), context) == false;
    }

    /** Whether the series of {@code plan} may hold {@code le}: the source holds it, or a node writes or keeps it. */
    private static boolean holdsLe(LogicalPlan plan, TranslationContext context) {
        return switch (plan) {
            case Selector selector -> TranslationContext.find(context.cmd().child().output(), LE_LABEL) != null;
            case MetadataManipulationFunction relabel when TranslationContext.mapFinite(relabel.destination()).equals(LE_LABEL) -> true;
            case CountValuesAggregate counted when TranslationContext.mapFinite(counted.valueLabel()).equals(LE_LABEL) -> true;
            case AcrossSeriesAggregate aggregate -> switch (aggregate.grouping()) {
                case BY -> TranslationContext.find(aggregate.groupings(), LE_LABEL) != null;
                case WITHOUT -> TranslationContext.find(aggregate.groupings(), LE_LABEL) == null && holdsLe(aggregate.child(), context);
                case NONE -> false;
            };
            default -> plan.children().stream().anyMatch(child -> holdsLe(child, context));
        };
    }

}
