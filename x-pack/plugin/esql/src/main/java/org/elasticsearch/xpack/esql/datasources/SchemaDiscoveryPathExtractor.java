/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Node;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.plan.logical.Describe;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Into;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.UnresolvedExternalRelation;

import java.util.HashSet;
import java.util.Set;

/**
 * Finds the external relations a query asks for a schema and no rows, such as {@code FROM ds | LIMIT 0},
 * {@code FROM ds | LIMIT 0 BY k}, {@code FROM ds | DESCRIBE}, and constant-false or guaranteed-null filters.
 * <p>{@code SkipQueryOnLimitZero} and {@code PruneFilters} already empty such plans, but they are logical-optimizer
 * rules and external resolution runs earlier, in {@code EsqlSession#preAnalyzeExternalSources}, so the listing is
 * paid before the plan is emptied. The parsed plan is available there, which is what makes the shape knowable in time.
 * <p>This says only that no rows will be read; how much of the glob a schema needs is the dataset's business,
 * and the resolver decides it.
 * <p>Unlike {@link ExternalStatsRequirementExtractor}, which unions, this subtracts: a spec read for its rows in
 * <em>any</em> branch must resolve as a reading query. Keyed by {@link ExternalSourceSpec}, as resolution is.
 * <p>An unfolded zero or a foldable non-literal filter condition is missed; both only leave work switched on.
 */
public final class SchemaDiscoveryPathExtractor {

    private SchemaDiscoveryPathExtractor() {}

    /**
     * Every {@link UnresolvedExternalRelation} whose occurrences all sit below a {@link Describe}, a {@link Limit}
     * or {@link LimitBy} of literal zero, or a constant-false / guaranteed-null {@link Filter}, as the spec it denotes.
     *
     * @param unresolvedPlan the root of the unresolved logical plan
     * @return the specs whose resolution needs no rows read
     */
    public static Set<ExternalSourceSpec> specsReadingNoRows(LogicalPlan unresolvedPlan) {
        Set<ExternalSourceSpec> noRows = new HashSet<>();
        Set<ExternalSourceSpec> read = new HashSet<>();
        collect(unresolvedPlan, false, noRows, read);
        noRows.removeAll(read);
        return noRows;
    }

    private static void collect(Node<?> node, boolean noRowsAbove, Set<ExternalSourceSpec> noRows, Set<ExternalSourceSpec> read) {
        if (node instanceof Describe
            || (node instanceof Limit limit && isLiteralZero(limit.limit()))
            || (node instanceof LimitBy limitBy && isLiteralZero(limitBy.limitPerGroup()))
            || (node instanceof Filter filter && isConstantFalseOrNull(filter.condition()))) {
            noRowsAbove = true;
        }

        // Preserve Into defensively: PropagateEmptyRelation keeps Into to emit its [0, 0] stats row.
        if (node instanceof Into) {
            noRowsAbove = false;
        }

        if (node instanceof UnresolvedExternalRelation relation) {
            ExternalSourceSpec spec = ExternalSourceSpec.ofOrNull(relation);
            if (spec != null) {
                (noRowsAbove ? noRows : read).add(spec);
            }
            return; // leaf: no children below a relation
        }

        for (Node<?> child : node.children()) {
            collect(child, noRowsAbove, noRows, read);
        }
    }

    /**
     * Tested exactly as {@code SkipQueryOnLimitZero} tests it: that rule compares against
     * {@code Integer.valueOf(0)} and folds the expression, this cannot fold during pre-analysis. Both
     * differences must only turn paths away — a path marked schema discovery whose plan then survives to execution
     * would read its rows from a bounded listing.
     */
    static boolean isLiteralZero(Expression limit) {
        return limit instanceof Literal literal && Integer.valueOf(0).equals(literal.value());
    }

    /**
     * Matches pure literal boolean and null expressions that {@code PruneFilters} collapses to an empty plan,
     * without calling {@code dataType()} (which throws on unresolved attributes and functions before analysis)
     * and without folding arbitrary expressions during pre-analysis.
     */
    static boolean isConstantFalseOrNull(Expression expr) {
        if (expr instanceof Literal literal) {
            Object value = literal.value();
            return Boolean.FALSE.equals(value) || value == null;
        }
        if (expr instanceof Not not) {
            return not.field() instanceof Literal literal && Boolean.TRUE.equals(literal.value());
        }
        if (expr instanceof And and) {
            return isConstantFalseOrNull(and.left()) || isConstantFalseOrNull(and.right());
        }
        if (expr instanceof Or or) {
            return isConstantFalseOrNull(or.left()) && isConstantFalseOrNull(or.right());
        }
        return false;
    }

}
