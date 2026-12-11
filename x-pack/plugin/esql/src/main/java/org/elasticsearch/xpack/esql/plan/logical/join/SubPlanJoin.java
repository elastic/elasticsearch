/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plan.logical.join;

import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.plan.logical.BinaryPlan;
import org.elasticsearch.xpack.esql.plan.logical.EsRelation;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;

import java.util.concurrent.atomic.AtomicReference;
import java.util.function.ToIntFunction;

/**
 * A join whose right side runs as a query of its own, a sub-plan, before the plan the join is in. The session runs the sub-plan and
 * hands its result to the join, which decides what to become: the choice may depend on the data, as it does for an {@code IN}
 * subquery.
 * <p>
 * This is all the session needs to know about a join to run it in phases, so that it treats every kind of join the same way.
 */
public interface SubPlanJoin {

    Source source();

    LogicalPlan left();

    LogicalPlan right();

    BinaryPlan replaceRight(LogicalPlan newRight);

    /**
     * Whether the right side of this join, as the optimizer left it, has to run as a sub-plan.
     */
    default boolean needsSubPlan() {
        return true;
    }

    /**
     * Names the kind of sub-plan this join needs, for the phases of {@code EXPLAIN}, {@code PROFILE} and the plan log.
     */
    String subPlanKind();

    /**
     * Whether the sub-plan is a query that is independent of the join's left side, rather than one built from it.
     */
    default boolean isSubqueryJoin() {
        return true;
    }

    /**
     * Whether the join may run on the data nodes, which then get the result of the sub-plan with it. The session builds such a
     * result so that it can be sent to them.
     */
    default boolean sendsResultToDataNodes() {
        return false;
    }

    /**
     * Whether the session also checks the size of the copied blocks, not only the result pages, against
     * {@code esql.intermediate_local_relation_max_size}. Copying expands compact blocks (ordinals, constants), so the relation
     * sent to the data nodes can be larger than the pages. {@link InlineJoin} sends its result without this check, to keep the
     * limit INLINE STATS had before its result was sendable.
     */
    default boolean checksCopiedResultSize() {
        return false;
    }

    /**
     * Builds the plan to run from the right side this join had before a {@link SubPlanHolder} took its place.
     * <p>
     * The result may contain holders, of the right side and of whatever else the sub-plan is built from. They are the sub-plans this
     * one depends on, and it can run only once each of them has a result. A join that builds its sub-plan from its left side must
     * therefore be asked again at that point, so that the sub-plan sees the rewrites made to that side in the meantime.
     */
    default LogicalPlan subPlan(LogicalPlan rightSide) {
        return rightSide;
    }

    /**
     * Rewrites this join with the result of its sub-plan. Only the join and its left side are involved.
     */
    LogicalPlan withSubPlanResult(LocalRelation result, ResultContext context);

    /**
     * What a join may need, besides the result, to decide what to become.
     *
     * @param inSubqueryHashJoinThreshold the configured number of distinct values up to which an {@code IN} subquery stays an IN list;
     *                                    a negative value lets the cost decide, see {@link AbstractInSubqueryJoin#filterPathThreshold}
     * @param maxIndexedValues            see {@link AbstractInSubqueryJoin#filterPathThreshold}
     * @param blockFactory                tracks the blocks a join builds from the result
     * @param pageHolder                  references the page of the result, which is released when the query ends. A join that
     *                                    releases the page earlier, or swaps it for another, updates the holder. May be {@code null}
     *                                    when nothing releases the page, as in unit tests.
     */
    record ResultContext(
        int inSubqueryHashJoinThreshold,
        ToIntFunction<EsRelation> maxIndexedValues,
        BlockFactory blockFactory,
        AtomicReference<Page> pageHolder
    ) {}
}
