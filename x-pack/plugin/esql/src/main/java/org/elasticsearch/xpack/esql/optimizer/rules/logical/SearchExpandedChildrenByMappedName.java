/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.logical;

import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.NameId;
import org.elasticsearch.xpack.esql.expression.function.fulltext.SingleFieldFullTextFunction;
import org.elasticsearch.xpack.esql.plan.logical.Highlight;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;
import org.elasticsearch.xpack.esql.rule.Rule;

import java.util.HashMap;
import java.util.Map;

/**
 * A full-text function over a child of {@code NESTED_EXPAND} searches the field by the name of its column, but the column is named
 * under the name the query gives the collection: {@code RENAME items AS i | NESTED_EXPAND i | WHERE MATCH(i.note, "x")} has to
 * search {@code items.note}. This names the column in each such search by the field's name in the index, keeping its id. It runs
 * once the filters have been pushed through the renames, which turns a search of an alias into one of the column, and before the
 * query of each search is built from that name.
 * <p>
 * Only a function that searches one field can search an expanded child: one that names no field, as {@code QSTR}, cannot follow
 * {@code NESTED_EXPAND}, see {@code FullTextFunction#checkCommandsBeforeExpression}.
 * <p>
 * TODO: Give the expanded child its mapped name where it is bound, as {@code NESTED_ANY} does, and drop this rule, see
 * elastic/esql-planning#3239.
 */
public final class SearchExpandedChildrenByMappedName extends Rule<LogicalPlan, LogicalPlan> {

    @Override
    public LogicalPlan apply(LogicalPlan plan) {
        Map<NameId, String> mappedNames = new HashMap<>();
        plan.forEachDown(NestedExpand.class, expand -> {
            for (int i = 0; i < expand.expanded().size(); i++) {
                Attribute column = expand.expanded().get(i);
                String mapped = expand.path() + "." + expand.paths().get(i);
                // A column generated for a cast is named apart from the field, and is not searched
                if (column.synthetic() == false && column.name().equals(mapped) == false) {
                    mappedNames.put(column.id(), mapped);
                }
            }
        });
        if (mappedNames.isEmpty()) {
            return plan;
        }
        // HIGHLIGHT analyzes the values of its ON columns, which keep the names the query gives them
        return plan.transformUp(
            p -> p instanceof Highlight ? p : p.transformExpressionsOnlyUp(SingleFieldFullTextFunction.class, function -> {
                if (function.field() instanceof FieldAttribute column && mappedNames.containsKey(column.id())) {
                    String mapped = mappedNames.get(column.id());
                    return function.transformDown(
                        FieldAttribute.class,
                        field -> field.id().equals(column.id()) ? field.withName(mapped) : field
                    );
                }
                return function;
            })
        );
    }
}
