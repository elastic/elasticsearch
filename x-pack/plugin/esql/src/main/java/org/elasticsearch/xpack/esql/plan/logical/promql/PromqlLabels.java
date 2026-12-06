/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.promql;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinaryOperator;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorBinarySet;
import org.elasticsearch.xpack.esql.plan.logical.promql.operator.VectorMatch;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LabelMatcher;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.LiteralSelector;
import org.elasticsearch.xpack.esql.plan.logical.promql.selector.Selector;

import java.util.List;
import java.util.Objects;

/**
 * Shared naming conventions for PromQL labels represented as ES|QL fields.
 */
public final class PromqlLabels {
    private PromqlLabels() {}

    public static final String PROMETHEUS_LABELS_PREFIX = "labels.";

    /**
     * Whether {@code name} is a valid PromQL label name, used at analysis time to validate the destination (and, for
     * {@code label_join}, source) label names of {@code label_replace}/{@code label_join} and the label of
     * {@code count_values}. This mirrors the UTF-8 label-name validation Prometheus applies to these functions - a label
     * name is valid when it is non-empty - rather than the legacy {@code [a-zA-Z_][a-zA-Z0-9_]*} grammar. Derived labels
     * are materialized as ordinary ES|QL columns, which admit dotted names such as {@code service.name}, so the legacy
     * grammar would reject names that Prometheus and the surrounding query both accept.
     */
    public static boolean isValidLabelName(String name) {
        return name != null && name.isEmpty() == false;
    }

    /**
     * The PromQL label name an attribute carries: a {@link FieldAttribute}'s backing field name, otherwise the attribute
     * name, with the {@code labels.} passthrough prefix stripped so {@code labels.pod} and a bare {@code pod} compare equal.
     */
    public static String labelName(Attribute attribute) {
        return labelName(attribute instanceof FieldAttribute field ? field.fieldName().string() : attribute.name());
    }

    /** The PromQL label name for a field or column name, which may carry the passthrough prefix. */
    public static String labelName(String name) {
        return name.startsWith(PROMETHEUS_LABELS_PREFIX) ? name.substring(PROMETHEUS_LABELS_PREFIX.length()) : name;
    }

    /** {@code labels} without the metric name, for a node whose result drops it. */
    public static List<Attribute> withoutMetricName(List<Attribute> labels) {
        return labels.stream().filter(label -> LabelMatcher.NAME.equals(labelName(label)) == false).toList();
    }

    /**
     * The metric name the series of {@code plan} carry in Prometheus: the metric a selector reads, whether the source stores
     * it, as remote write does, or the metric is a field, passed on by every node whose result keeps the name of its input series. Null
     * where Prometheus' series carry no name, and where their own labels hold one, as a relabel or a {@code count_values}
     * writing {@code __name__} does. {@code and} and {@code unless} keep the series of their left operand, and an
     * {@code or} its operands' series, which carry one name only where both operands do.
     */
    public static String metricName(LogicalPlan plan) {
        return switch (plan) {
            case LiteralSelector literal -> null;
            case Selector selector -> selectorName(selector);
            case CountValuesAggregate countValues -> LabelMatcher.NAME.equals(labelName(countValues.valueLabel()))
                ? null
                : groupedName(countValues);
            case AcrossSeriesAggregate aggregate -> groupedName(aggregate);
            case AcrossSeriesReduction reduction -> metricName(reduction.child());
            case MetadataManipulationFunction relabel -> LabelMatcher.NAME.equals(labelName(relabel.destination()))
                ? null
                : metricName(relabel.child());
            case SortFunction sort -> metricName(sort.child());
            case SortByLabelFunction sort -> metricName(sort.child());
            case WithinSeriesAggregate function -> function.dropsMetricName() ? null : metricName(function.child());
            case ValueTransformationFunction function -> function.dropsMetricName() ? null : metricName(function.child());
            case VectorBinarySet set -> set.op() == VectorBinarySet.SetOp.UNION ? unionName(set) : metricName(set.left());
            case VectorBinaryOperator operator -> keptName(operator);
            default -> null;
        };
    }

    /**
     * The name the series of an {@code or} carry: each keeps its own, so the union has one only where its operands agree.
     * Operands of different metrics carry a name per series, which one name cannot stand for: null, as if none.
     */
    private static String unionName(VectorBinarySet union) {
        String left = metricName(union.left());
        return Objects.equals(left, metricName(union.right())) ? left : null;
    }

    /**
     * The metric a selector reads, as its {@code __name__} matcher names it: the name a source storing it holds for every series
     * of the selector, and the one Prometheus gives them where the metric is a field.
     */
    private static String selectorName(Selector selector) {
        LabelMatcher name = selector.labelMatchers().nameLabel();
        if (name != null && name.matcher() == LabelMatcher.Matcher.EQ) {
            return name.getFirstValue();
        }
        return selector.series() instanceof Attribute series ? series.name() : null;
    }

    /** The name an aggregate's groups keep: the one of its input series, where it groups {@code by (__name__)}. */
    private static String groupedName(AcrossSeriesAggregate aggregate) {
        boolean byName = aggregate.grouping() == AcrossSeriesAggregate.Grouping.BY
            && aggregate.groupings().stream().anyMatch(label -> LabelMatcher.NAME.equals(labelName(label)));
        return byName ? metricName(aggregate.child()) : null;
    }

    /**
     * The name a filter comparison keeps, as Prometheus' {@code resultMetric} computes its labels: the one of the side whose
     * labels the result has, unless a one-to-one match leaves it out with them, or the one a {@code group_x (__name__)}
     * copies from the other side.
     */
    private static String keptName(VectorBinaryOperator operator) {
        if (operator.dropMetricName()) {
            return null;
        }
        if (PromqlPlan.returnsScalar(operator.left())) {
            return metricName(operator.right());
        }
        if (PromqlPlan.returnsScalar(operator.right())) {
            return metricName(operator.left());
        }
        VectorMatch match = operator.match();
        boolean right = match.grouping() == VectorMatch.Joining.RIGHT;
        if (match.groupingLabels().contains(LabelMatcher.NAME)) {
            return metricName(right ? operator.left() : operator.right());
        }
        if (match.grouping() == VectorMatch.Joining.NONE
            && match.filter() != VectorMatch.Filter.NONE
            && match.filterLabels().contains(LabelMatcher.NAME) != (match.filter() == VectorMatch.Filter.ON)) {
            return null;
        }
        return metricName(right ? operator.right() : operator.left());
    }
}
