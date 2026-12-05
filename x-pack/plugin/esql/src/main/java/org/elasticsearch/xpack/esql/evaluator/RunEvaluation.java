/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.evaluator;

import org.elasticsearch.compute.expression.ExpressionEvaluator;
import org.elasticsearch.compute.expression.MonotonicRunEvaluator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Monotonic;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.evaluator.mapper.EvaluatorMapper;
import org.elasticsearch.xpack.esql.planner.Layout;

/**
 * Wraps {@link Monotonic} functions of one {@code long} field in {@link MonotonicRunEvaluator} below time-series
 * aggregations, where the rows of a series arrive sorted by timestamp, so a time bucket is computed once per run of
 * rows in the same bucket instead of once per row.
 * <p>
 * Like {@link DictionaryEvaluation} it builds the expression twice: over the page's layout for the rows it cannot
 * take runs from, and over a one-channel layout to evaluate a few chosen inputs at a time.
 */
public final class RunEvaluation {
    private RunEvaluation() {}

    static ExpressionEvaluator.Factory maybeWrap(Expression exp, Layout layout, EvaluatorMapper.ToEvaluator parent) {
        if (parent.timeSeries() == false || exp instanceof Monotonic == false || exp instanceof EvaluatorMapper == false) {
            return null;
        }
        if (exp.foldable() || isLong(exp.dataType()) == false) {
            return null;
        }
        // the function must be monotonic in the field itself, not in an expression of it
        Attribute input = null;
        for (Expression child : exp.children()) {
            if (child.foldable()) {
                continue;
            }
            if (input != null || child instanceof Attribute == false) {
                return null;
            }
            input = (Attribute) child;
        }
        if (input == null || isLong(input.dataType()) == false) {
            return null;
        }
        Layout.ChannelAndType channel = layout.get(input.id());
        if (channel == null) {
            return null;
        }
        ExpressionEvaluator.Factory perRow = ((EvaluatorMapper) exp).toEvaluator(EvalMapper.toEvaluatorContext(layout, parent));
        Layout probeLayout = new Layout.Builder().append(input).build();
        ExpressionEvaluator.Factory probe = ((EvaluatorMapper) exp).toEvaluator(EvalMapper.toEvaluatorContext(probeLayout, parent));
        return new MonotonicRunEvaluator.Factory(perRow, probe, channel.channel());
    }

    private static boolean isLong(DataType type) {
        return type == DataType.LONG || type == DataType.DATETIME || type == DataType.DATE_NANOS;
    }
}
