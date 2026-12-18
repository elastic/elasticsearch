/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.analysis.rules;

import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.analysis.AnalyzerContext;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.expression.function.fulltext.ChildQueryString;
import org.elasticsearch.xpack.esql.expression.function.fulltext.QueryString;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.QueryStringFields;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.plan.logical.join.IndependentSubqueryJoin;
import org.elasticsearch.xpack.esql.rule.ParameterizedRule;

import java.util.ArrayList;
import java.util.List;

/**
 * Binds a {@code QSTR} in a {@code WHERE} that follows a {@code NESTED_EXPAND} to the children of the expansion it searches. A
 * {@code QSTR} names the fields it searches in its query string, so they are read from there, and each must be a child column of
 * one expansion that the {@code WHERE} still reads. The {@link ChildQueryString} it becomes holds those columns as children, which
 * keeps the filter above the expansion, where the child documents of its rows are searched.
 */
public final class BindQueryStringToExpandedChildren extends ParameterizedRule<LogicalPlan, LogicalPlan, AnalyzerContext> {
    private static final String COMMAND = "NESTED_EXPAND";

    @Override
    public LogicalPlan apply(LogicalPlan plan, AnalyzerContext context) {
        return plan.transformUp(Filter.class, BindQueryStringToExpandedChildren::bind);
    }

    private static Filter bind(Filter filter) {
        List<NestedExpand> expansions = new ArrayList<>();
        IndependentSubqueryJoin.forEachDownInMainScope(filter.child(), NestedExpand.class, expansions::add);
        if (expansions.isEmpty()) {
            return filter;
        }
        Expression condition = bind(filter.condition(), filter, expansions);
        return condition == filter.condition() ? filter : filter.with(condition);
    }

    private static Expression bind(Expression expression, Filter filter, List<NestedExpand> expansions) {
        if (expression instanceof NestedPredicate || expression instanceof ChildQueryString) {
            return expression;
        }
        if (expression instanceof QueryString queryString) {
            return ChildQueryString.of(queryString, columns(queryString, filter, expansions));
        }
        List<Expression> children = new ArrayList<>(expression.children().size());
        boolean changed = false;
        for (Expression child : expression.children()) {
            Expression bound = bind(child, filter, expansions);
            changed |= bound != child;
            children.add(bound);
        }
        return changed ? expression.replaceChildren(children) : expression;
    }

    private static List<Expression> columns(QueryString queryString, Filter filter, List<NestedExpand> expansions) {
        List<Expression> columns = new ArrayList<>();
        NestedExpand owner = null;
        try {
            for (String name : QueryStringFields.of(COMMAND, queryString)) {
                NestedExpand expansion = null;
                FieldAttribute column = null;
                for (NestedExpand candidate : expansions) {
                    column = readableColumn(candidate, name, filter);
                    if (column != null) {
                        expansion = candidate;
                        break;
                    }
                }
                if (column == null || (owner != null && owner != expansion)) {
                    throw new IllegalArgumentException(
                        "[QSTR] function cannot search [" + name + "]: it is not a field of the NESTED_EXPAND"
                    );
                }
                owner = expansion;
                columns.add(column);
            }
        } catch (IllegalArgumentException e) {
            throw new VerificationException(List.of(Failure.fail(queryString, e.getMessage())));
        }
        return columns;
    }

    /** The column {@code expansion} adds under {@code name}, when the rows the filter reads still hold it. */
    private static FieldAttribute readableColumn(NestedExpand expansion, String name, Filter filter) {
        for (var column : expansion.expanded()) {
            if (column instanceof FieldAttribute field && field.name().equals(name) && filter.child().outputSet().contains(field)) {
                return field;
            }
        }
        return null;
    }
}
