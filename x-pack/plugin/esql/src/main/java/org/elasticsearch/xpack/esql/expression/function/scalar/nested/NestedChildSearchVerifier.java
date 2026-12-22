/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.xpack.esql.analysis.rules.NestedRowChecks;
import org.elasticsearch.xpack.esql.common.Failure;
import org.elasticsearch.xpack.esql.common.Failures;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.expression.function.fulltext.FullTextFunction;
import org.elasticsearch.xpack.esql.expression.function.fulltext.Match;
import org.elasticsearch.xpack.esql.expression.function.fulltext.MatchPhrase;
import org.elasticsearch.xpack.esql.plan.logical.Eval;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.NestedExpand;

import static org.elasticsearch.xpack.esql.common.Failure.fail;

/**
 * Where a full-text function can search a child of an expanded nested field: the child documents of the rows of the {@code WHERE}
 * that follows the expansion, see {@link NestedChildSearch}.
 */
public final class NestedChildSearchVerifier {
    private NestedChildSearchVerifier() {}

    /**
     * The failure for a search of a child of an expanded nested field, or {@code null} when it can search the child documents the
     * expansion read: a {@code MATCH} or {@code MATCH_PHRASE} of the field in a {@code WHERE}. Whether that {@code WHERE} sits over
     * the expansion is checked after optimization, by {@link #verifyReachable}.
     */
    @Nullable
    public static Failure failure(LogicalPlan plan, FullTextFunction function, Expression field) {
        if (supportsChildSearch(function) == false) {
            return fail(
                field,
                "Full-text matching on expanded nested fields is not supported yet: [{}] {} cannot operate on [{}]",
                function.functionName(),
                function.functionType(),
                field.sourceText()
            );
        }
        if (field instanceof Attribute == false) {
            return cannotSearch(
                function,
                field,
                "only a field of an expanded nested field itself can be searched, not an expression over it"
            );
        }
        if (plan instanceof Filter == false) {
            return cannotSearch(function, field, "it is a field of an expanded nested field, searched outside a WHERE");
        }
        Attribute child = (Attribute) field;
        NestedExpand[] fromValue = { null };
        plan.forEachDown(NestedExpand.class, expand -> {
            if (expand.container() != null && expand.expanded().stream().anyMatch(column -> column.id().equals(child.id()))) {
                fromValue[0] = expand;
            }
        });
        if (fromValue[0] != null) {
            String source = NestedRowChecks.mergeBelow(fromValue[0].child()) != null ? "a FORK or a subquery" : "a LOOKUP JOIN index";
            return cannotSearch(
                function,
                field,
                "it is a field of the nested objects of " + source + ", which are no documents of the index the query reads"
            );
        }
        return null;
    }

    /**
     * After optimization, a search of an expanded child must sit where the physical plan can read the child documents of the rows
     * it filters: directly over its expansion, with at most evaluations between them. The analyzer accepts more, as a filter over
     * a join or another expansion that the optimizer moves below it is fine, so a filter left above one is refused here.
     */
    public static void verifyReachable(
        LogicalPlan filter,
        FullTextFunction function,
        Expression field,
        FieldAttribute child,
        Failures failures
    ) {
        if (supportsChildSearch(function) == false || NestedExpand.isExpandedChild(filter, child) == false) {
            return;
        }
        LogicalPlan below = filter.children().get(0);
        while (below instanceof Eval) {
            below = below.children().get(0);
        }
        if (below instanceof NestedExpand expand && expand.expanded().stream().anyMatch(column -> column.id().equals(child.id()))) {
            return;
        }
        failures.add(
            cannotSearch(function, field, "only the fields of the NESTED_EXPAND that directly precedes the WHERE can be searched")
        );
    }

    private static boolean supportsChildSearch(FullTextFunction function) {
        return function instanceof Match || function instanceof MatchPhrase;
    }

    private static Failure cannotSearch(FullTextFunction function, Expression field, String reason) {
        return fail(field, "[{}] {} cannot search [{}]: {}", function.functionName(), function.functionType(), field.sourceText(), reason);
    }
}
