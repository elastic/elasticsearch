/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.util.Queries;
import org.elasticsearch.xpack.esql.expression.Foldables;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.TsidHash;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.optimizer.PhysicalOptimizerRules;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.querydsl.query.TsidSampleQueryBuilder;

import java.util.ArrayList;
import java.util.List;

/**
 * Pushes the time series sampling of query approximation, {@code TSID_HASH(_tsid, seed) < probability}, down to Lucene as a
 * {@link TsidSampleQueryBuilder}. That query skips the documents of time series that aren't sampled, instead of loading the
 * {@code _tsid} of every document and hashing it.
 * <p>
 * This is a dedicated rule rather than a translation of {@link LessThan}, because the pushdown only applies to this specific
 * comparison of a {@link TsidHash} with a constant, which approximation generates.
 */
public class PushTsidSampleToSource extends PhysicalOptimizerRules.ParameterizedOptimizerRule<FilterExec, LocalPhysicalOptimizerContext> {

    @Override
    protected PhysicalPlan rule(FilterExec filterExec, LocalPhysicalOptimizerContext ctx) {
        if (filterExec.child() instanceof EsQueryExec queryExec) {
            List<QueryBuilder> queries = new ArrayList<>();
            queries.add(queryExec.query());
            List<Expression> remaining = new ArrayList<>();
            for (Expression condition : Predicates.splitAnd(filterExec.condition())) {
                TsidSampleQueryBuilder query = tsidSampleQuery(condition, ctx.foldCtx());
                if (query != null) {
                    queries.add(query);
                } else {
                    remaining.add(condition);
                }
            }
            if (queries.size() > 1) {
                Queries.Clause clause = queryExec.hasScoring() ? Queries.Clause.MUST : Queries.Clause.FILTER;
                PhysicalPlan plan = queryExec.withQuery(Queries.combine(clause, queries));
                return remaining.isEmpty() ? plan : new FilterExec(filterExec.source(), plan, Predicates.combineAnd(remaining));
            }
        }
        return filterExec;
    }

    /**
     * The query of {@code TSID_HASH(_tsid, seed) < probability}, with a constant seed and probability, or {@code null} if the
     * condition isn't of that form.
     */
    @Nullable
    private static TsidSampleQueryBuilder tsidSampleQuery(Expression condition, FoldContext foldCtx) {
        if (condition instanceof LessThan lessThan
            && lessThan.left() instanceof TsidHash tsidHash
            && tsidHash.tsid() instanceof MetadataAttribute tsid
            && MetadataAttribute.TSID_FIELD.equals(tsid.name())
            && tsidHash.seed().foldable()
            && lessThan.right() instanceof Literal literal
            && literal.value() instanceof Double probability) {
            long seed = (Long) Foldables.valueOf(foldCtx, tsidHash.seed());
            return new TsidSampleQueryBuilder(probability, seed);
        }
        return null;
    }
}
