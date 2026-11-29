/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.DateEsField;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.KeywordEsField;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerUtils;

import java.util.List;
import java.util.Set;

/**
 * Moves the filter that {@link PushFiltersToSource} could not hand to Lucene into the source, which then evaluates it on the
 * docs its query matches one batch at a time: it reads the columns the filter needs for the docs of the batch, evaluates the
 * expression and passes on only the docs that pass. This says nothing about how Lucene scans the shard. Only a filter
 * directly above the source moves, and only where the source can do that: no sort, limit, scores or tags, and a filter
 * whose every field is a plain mapped field the source can load.
 */
public final class PushResidualToSourcePass extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    FilterExec,
    LocalPhysicalOptimizerContext> {
    private static final Set<DataType> LOADABLE_TYPES = Set.of(
        DataType.BOOLEAN,
        DataType.INTEGER,
        DataType.LONG,
        DataType.UNSIGNED_LONG,
        DataType.DOUBLE,
        DataType.DATETIME,
        DataType.DATE_NANOS,
        DataType.KEYWORD,
        DataType.IP,
        DataType.VERSION
    );

    @Override
    protected PhysicalPlan rule(FilterExec filter, LocalPhysicalOptimizerContext context) {
        if (context.configuration().pragmas().sourcePass() == false) {
            return filter;
        }
        if (filter.child() instanceof EsQueryExec source && canTake(source, filter)) {
            Expression condition = source.residualFilter() == null
                ? filter.condition()
                : Predicates.combineAnd(List.of(source.residualFilter(), filter.condition()));
            return source.withResidualFilter(condition);
        }
        return filter;
    }

    /** Whether the source is one that can run a pass: no time series, limit, sort, scores or tags, and a single query. */
    static boolean canRunPass(EsQueryExec source) {
        if (source.indexMode().isTsdb() || source.limit() != null || (source.sorts() != null && source.sorts().isEmpty() == false)) {
            return false;
        }
        if (source.hasScoring()) {
            return false;
        }
        return source.queryBuilderAndTags().size() <= 1 && source.queryBuilderAndTags().stream().allMatch(q -> q.tags().isEmpty());
    }

    private static boolean canTake(EsQueryExec source, FilterExec filter) {
        if (canRunPass(source) == false || PlannerUtils.usesScoring(filter)) {
            return false;
        }
        Expression condition = filter.condition();
        if (condition.anyMatch(e -> e instanceof FullTextFunction || e instanceof NestedPredicate)) {
            return false;
        }
        for (Attribute attribute : condition.references()) {
            if (attribute instanceof FieldAttribute field) {
                if (loadable(field) == false) {
                    return false;
                }
            } else {
                return false;
            }
        }
        return true;
    }

    static boolean loadable(FieldAttribute attribute) {
        Class<?> fieldClass = attribute.field().getClass();
        boolean plain = fieldClass == EsField.class || fieldClass == KeywordEsField.class || fieldClass == DateEsField.class;
        return plain && LOADABLE_TYPES.contains(attribute.dataType());
    }
}
