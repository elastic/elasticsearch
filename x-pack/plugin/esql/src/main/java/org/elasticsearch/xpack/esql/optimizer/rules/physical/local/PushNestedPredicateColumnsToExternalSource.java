/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.ExternalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.plan.physical.ProjectExec;

import java.util.ArrayList;
import java.util.List;

/**
 * PROTOTYPE, THROWAWAY. Lets a dataset's reader answer {@code EVAL hit = NESTED_ANY(...)} by emitting a boolean column, one value per
 * row, instead of dropping rows. The {@code EVAL} must sit on the source, or on a filter on the source, once the optimizer has moved
 * things down. The reader's column is {@code $$nested_any$<id>}, the user's field becomes a plain reference to it (under
 * {@code NOT} when negated), and a projection hides the column again.
 */
public final class PushNestedPredicateColumnsToExternalSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<
    EvalExec,
    LocalPhysicalOptimizerContext> {
    static final String COLUMN_PREFIX = "$$nested_any$";

    @Override
    protected PhysicalPlan rule(EvalExec eval, LocalPhysicalOptimizerContext context) {
        FilterExec filter = eval.child() instanceof FilterExec f ? f : null;
        PhysicalPlan below = filter != null ? filter.child() : eval.child();
        if (below instanceof ExternalSourceExec == false || ((ExternalSourceExec) below).readsWithPerFileSchemas()) {
            return eval;
        }
        ExternalSourceExec source = (ExternalSourceExec) below;
        List<Alias> columns = new ArrayList<>();
        for (Alias field : eval.fields()) {
            NestedPredicate predicate = predicate(field.child());
            if (predicate != null) {
                columns.add(new Alias(field.source(), COLUMN_PREFIX + field.id(), predicate));
            }
        }
        if (columns.isEmpty()) {
            return eval;
        }
        PushFiltersToSource.ExternalPush pushed = PushFiltersToSource.pushToExternalSource(filter, source, columns, context);
        if (pushed.acceptedColumns().isEmpty()) {
            return eval;
        }
        List<Alias> fields = new ArrayList<>(eval.fields().size());
        for (Alias field : eval.fields()) {
            Alias column = acceptedColumn(field, columns, pushed.acceptedColumns());
            if (column == null) {
                fields.add(field);
            } else {
                Attribute reference = column.toAttribute();
                Expression value = field.child() instanceof Not not ? new Not(not.source(), reference) : reference;
                fields.add(new Alias(field.source(), field.name(), value, field.id()));
            }
        }
        return new ProjectExec(eval.source(), new EvalExec(eval.source(), pushed.plan(), fields), eval.output());
    }

    private static Alias acceptedColumn(Alias field, List<Alias> columns, List<Alias> accepted) {
        if (predicate(field.child()) == null) {
            return null;
        }
        String name = COLUMN_PREFIX + field.id();
        for (Alias column : columns) {
            if (column.name().equals(name) && accepted.stream().anyMatch(a -> a.id().equals(column.id()))) {
                return column;
            }
        }
        return null;
    }

    private static NestedPredicate predicate(Expression value) {
        if (value instanceof NestedPredicate predicate) {
            return predicate;
        }
        return value instanceof Not not && not.field() instanceof NestedPredicate predicate ? predicate : null;
    }
}
