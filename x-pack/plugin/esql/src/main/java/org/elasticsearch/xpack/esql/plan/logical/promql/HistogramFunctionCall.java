/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.common.logging.HeaderWarning;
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
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.TranslationContext.IntermediateResult;

import java.util.List;
import java.util.Objects;

import static org.elasticsearch.xpack.esql.plan.logical.promql.PromqlLabels.PROMETHEUS_LABELS_PREFIX;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.finite;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.open;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.subtract;
import static org.elasticsearch.xpack.esql.plan.logical.promql.TranslationSchema.union;

/**
 * Base class for PromQL histogram functions that evaluate classic histogram buckets grouped by their {@code le} label.
 * The result keeps the labels of the buckets but {@code le} and {@code __name__}, which Prometheus drops.
 */
public abstract sealed class HistogramFunctionCall extends PromqlFunctionCall permits HistogramFraction, HistogramQuantile {
    public static final String LE_LABEL = "le";

    private final boolean enableTsMetaFunctions;
    private volatile List<Attribute> output;

    /**
     * A histogram function, which drops the metric name only where the plan uses the label container functions, see
     * {@link PromqlCommand#enableTsMetaFunctions}: analysis resolves {@code enableTsMetaFunctions} once for the whole command.
     */
    protected HistogramFunctionCall(
        Source source,
        LogicalPlan child,
        PromqlFunctionDefinition definition,
        List<Expression> parameters,
        boolean enableTsMetaFunctions
    ) {
        super(source, child, definition, parameters);
        this.enableTsMetaFunctions = enableTsMetaFunctions;
    }

    public boolean enableTsMetaFunctions() {
        return enableTsMetaFunctions;
    }

    /**
     * Builds the aggregate expression for this function call:
     * The aggregate expression will be invoked with the bucket counts and their upper bounds (the le labels).
     */
    public abstract Expression buildAggregateFunction(Expression count, Expression upperBound);

    @Override
    public final List<Attribute> output() {
        if (output == null) {
            output = enableTsMetaFunctions ? PromqlLabels.withoutMetricName(bucketLabels()) : bucketLabels();
        }
        return output;
    }

    /** The labels the buckets of one histogram share: every label of the child but {@code le}, the metric name among them. */
    private List<Attribute> bucketLabels() {
        return child().output()
            .stream()
            .filter(attr -> MetadataAttribute.isTimeSeriesAttributeName(attr.name()) || LE_LABEL.equals(labelName(attr)) == false)
            .toList();
    }

    @Override
    protected boolean dropsMetricName() {
        return enableTsMetaFunctions;
    }

    @Override
    public int hashCode() {
        return Objects.hash(super.hashCode(), enableTsMetaFunctions);
    }

    @Override
    public boolean equals(Object obj) {
        return super.equals(obj) && enableTsMetaFunctions == ((HistogramFunctionCall) obj).enableTsMetaFunctions;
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
        // bucket bound off the `le` column itself, so the child must also expose it by name.
        List<String> le = List.of(HistogramFunctionCall.LE_LABEL);
        // The buckets of one histogram share every label but `le`, the metric name among them, so the child keeps the name:
        // two metrics are two histograms. The result drops it, and the enclosing translation reads the result without it.
        TranslationSchema required = dropsMetricName() ? context.withoutMetricName().required() : context.required();
        TranslationSchema childRequired = union(union(subtract(required, le), open(le)), finite(le));
        IntermediateResult result = context.withRequired(childRequired).translate(child());
        if (result.kind().constant) {
            return result;
        }

        // native histograms - distinguishable only at this point in planning are regular value transformations.
        if (result.value().resolved() && result.value().dataType().isHistogram()) {
            return new ValueTransformationFunction(source(), child(), definition(), parameters(), context.enableTsMetaFunctions())
                .translate(context);
        }

        // Classic counter-backed histograms need the special treatment below.
        IntermediateResult histograms = translateBuckets(context, result);
        return dropsMetricName() ? context.withoutMetricName(histograms) : histograms;
    }

    /** The {@code buckets} regrouped by every label they share but {@code le}: one row for each histogram at a step. */
    private IntermediateResult translateBuckets(TranslationContext context, IntermediateResult buckets) {
        List<String> le = List.of(HistogramFunctionCall.LE_LABEL);
        IntermediateResult result = buckets;
        Attribute leColumn = result.label(HistogramFunctionCall.LE_LABEL);
        if (leColumn == null) {
            // like prometheus, return warning and drop series w/o `le`
            HeaderWarning.addWarning(functionName() + ": input vector has no le label; no buckets to evaluate");
            var skipAllFilter = new Filter(source(), result.plan(), Literal.FALSE);
            var nullGrouping = new Values(source(), new Literal(source(), null, DataType.DOUBLE));
            IntermediateResult skipped = result.with(skipAllFilter, result.schema(), result.value());
            return skipped.kind().afterInitialAggregation
                ? context.regroup(skipped, result.schema(), false, nullGrouping)
                : context.collapse(skipped, result.schema(), nullGrouping);
        }

        if (result.kind().afterInitialAggregation == false) {
            result = context.collapse(result, result.schema(), result.value());
            leColumn = result.label(HistogramFunctionCall.LE_LABEL);
            assert leColumn != null : "invariant: [ " + HistogramFunctionCall.LE_LABEL + " ] required";
        }

        // Bucket counts are consumed as doubles; counter buckets are frequently integer/long typed, so cast explicitly.
        TranslationSchema schema = context.regroupWithout(result.schema(), le);
        Expression count = new ToDouble(source(), result.value());
        return context.regroup(result, schema, true, buildAggregateFunction(count, leColumn));
    }
}
