/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis;

import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.NamedExpression;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.Order;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.TranslateTimeSeriesAggregate;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.rule.Rule;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * Rejects every use of a {@code _tsid} value other than returning it. {@code _tsid} identifies a time series inside the index. Its
 * encoding is internal, so a query may load it with {@code METADATA _tsid} and keep, drop or rename it, but may not pass it to a
 * function or operator or group a {@code STATS} by it. {@code TS_INFO} and {@code METRICS_INFO} describe the time series instead.
 * <p>
 * This runs in the analyzer, before {@link TranslateTimeSeriesAggregate} groups its first pass by a {@code _tsid} of its own. The
 * {@link Verifier} runs after that translation and could not tell the planner's {@code _tsid} from one the query wrote.
 * {@code SORT} is left to the {@link Verifier}, which already rejects sorting on {@code _tsid}.
 */
final class VerifyTsidOnlyReturned extends Rule<LogicalPlan, LogicalPlan> {

    private static final String ONLY_RETURNED = "values of type [" + DataType.TSID_DATA_TYPE.typeName() + "] can only be returned";

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        Failures failures = new Failures();
        plan.forEachDown(p -> {
            if (p instanceof Aggregate aggregate) {
                for (Expression grouping : aggregate.groupings()) {
                    if (isTsid(grouping)) {
                        failures.add(fail(grouping, "cannot group by [{}], {}", grouping.sourceText(), ONLY_RETURNED));
                    }
                }
            }
            p.forEachExpression(e -> {
                if (e instanceof NamedExpression || e instanceof Order || isImplicit(e)) {
                    return;
                }
                for (Expression child : e.children()) {
                    Expression value = skipImplicit(child);
                    if (isTsid(value)) {
                        failures.add(fail(e, "cannot use [{}] in [{}], {}", value.sourceText(), e.sourceText(), ONLY_RETURNED));
                    }
                }
            });
        });
        if (failures.hasFailures()) {
            throw new VerificationException(failures);
        }
        return plan;
    }

    /**
     * The analyzer wraps some values in an expression that takes the value's own source, such as the default inner aggregate that
     * {@code TS} adds around a field. Such a wrapper is not something the query wrote, so the failure is reported on its parent.
     */
    private static boolean isImplicit(Expression e) {
        return e.children().isEmpty() == false && e.source().equals(e.children().getFirst().source());
    }

    private static Expression skipImplicit(Expression e) {
        while (isImplicit(e)) {
            e = e.children().getFirst();
        }
        return e;
    }

    private static boolean isTsid(Expression e) {
        return e.resolved() && e.dataType() == DataType.TSID_DATA_TYPE;
    }
}
