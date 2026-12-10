/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.core.Nullable;
import org.elasticsearch.index.query.SearchExecutionContext;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LimitBy;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.TopN;
import org.elasticsearch.xpack.esql.plan.logical.TopNBy;
import org.elasticsearch.xpack.esql.plan.logical.UnaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.inference.Rerank;
import org.elasticsearch.xpack.esql.plan.physical.FragmentExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;

import java.util.ArrayList;
import java.util.List;

/**
 * The number of rows the plan a data node runs asks each of its shards for, which the data node sets as the
 * {@link SearchExecutionContext#requestSize() request size} of the shards' search contexts.
 * <p>
 * A {@code _search} request has a {@code size}, and a query that has to pick how many documents to match reads it from
 * the search context. The query a {@code semantic_text} field builds for {@code MATCH} is one: it runs a kNN search over
 * a dense vector field, with the request size as its {@code k}, and with a default of 10 when there is none. ES|QL has
 * no {@code size}, but the plan fragment sent to a data node keeps the {@code LIMIT} or top N that bounds its rows, so
 * that is the size the shard is asked for.
 * <p>
 * This is the second way a {@code LIMIT} reaches a kNN search. The {@code KNN} function gets its {@code k} on the
 * coordinator, where {@link org.elasticsearch.xpack.esql.optimizer.rules.logical.PushLimitToKnn} copies the limit into
 * the function and the function writes it into the query it builds. {@code MATCH} cannot do the same: it builds a plain
 * match query, which has no {@code k}, and only the shard knows whether the field is a {@code semantic_text} one that
 * turns it into a kNN search. Both read the same limit and stop at the same plans, so keep them in line when changing
 * either.
 * <p>
 * As with the {@code KNN} function, the size is how many documents the query matches, not how many rows the plan
 * returns: a filter the shard cannot push to Lucene, or a join, can drop some of them afterwards.
 */
final class ShardRequestSize {

    private ShardRequestSize() {}

    /**
     * The request size for the shards that {@code plan} runs on, or {@code null} if the plan does not bound the rows it reads
     * from a shard, as when it aggregates them.
     *
     * @param plan the plan of a data node request
     */
    @Nullable
    static Integer of(PhysicalPlan plan) {
        List<FragmentExec> fragments = new ArrayList<>();
        plan.forEachDown(FragmentExec.class, fragments::add);
        // The shards' search contexts are shared by the whole plan, so they can only take the size of a single fragment.
        // A data node request has one: the branches of a FORK or of subqueries are sent in requests of their own.
        return fragments.size() == 1 ? of(fragments.getFirst().fragment()) : null;
    }

    /**
     * The request size for the shards that {@code fragment} reads: the limit of the {@code LIMIT} or top N nearest to the
     * relation it reads. There is none if a plan that does not pass its limit on to its input is nearer still. These are
     * the plans that {@link org.elasticsearch.xpack.esql.optimizer.rules.logical.PushLimitToKnn} stops at.
     */
    @Nullable
    static Integer of(LogicalPlan fragment) {
        Integer size = null;
        LogicalPlan plan = fragment;
        while (true) {
            if (plan instanceof Limit limit) {
                size = limitValue(limit.limit());
            } else if (plan instanceof TopN topN) {
                size = limitValue(topN.limit());
            } else if (plan instanceof Aggregate || plan instanceof LimitBy || plan instanceof TopNBy || plan instanceof Rerank) {
                // These need more rows from their input than the limit above them lets through.
                size = null;
            }
            if (plan instanceof UnaryPlan unary) {
                plan = unary.child();
            } else if (plan instanceof BinaryPlan binary) {
                // The left side of a join is the relation the shards are read for; the right side is looked up.
                plan = binary.left();
            } else {
                return size;
            }
        }
    }

    @Nullable
    private static Integer limitValue(Expression limit) {
        // The logical optimizer has folded the limit by the time the plan is sent to a data node.
        return limit instanceof Literal literal && literal.value() instanceof Integer value ? value : null;
    }
}
