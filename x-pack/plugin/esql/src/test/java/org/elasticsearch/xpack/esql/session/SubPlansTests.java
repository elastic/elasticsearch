/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.session;

import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.test.TestBlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Count;
import org.elasticsearch.xpack.esql.expression.function.aggregate.Sum;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNotNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.optimizer.rules.logical.PruneColumns;
import org.elasticsearch.xpack.esql.plan.logical.Aggregate;
import org.elasticsearch.xpack.esql.plan.logical.Filter;
import org.elasticsearch.xpack.esql.plan.logical.Limit;
import org.elasticsearch.xpack.esql.plan.logical.LogicalPlan;
import org.elasticsearch.xpack.esql.plan.logical.Project;
import org.elasticsearch.xpack.esql.plan.logical.Sample;
import org.elasticsearch.xpack.esql.plan.logical.join.HashJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.InlineJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.JoinTypes;
import org.elasticsearch.xpack.esql.plan.logical.join.PendingSubPlan;
import org.elasticsearch.xpack.esql.plan.logical.join.SemiJoin;
import org.elasticsearch.xpack.esql.plan.logical.join.StubRelation;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanHolder;
import org.elasticsearch.xpack.esql.plan.logical.join.SubPlanJoin;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalRelation;
import org.elasticsearch.xpack.esql.plan.logical.local.LocalSupplier;
import org.junit.After;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getFieldAttribute;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

/**
 * Tests how {@link SubPlans} splits a plan into a main plan and sub-plans, which sub-plans depend on which, and how a result
 * reaches the join that waits for it.
 */
public class SubPlansTests extends ESTestCase {

    private static final SubPlanJoin.ResultContext CONTEXT = new SubPlanJoin.ResultContext(
        10,
        relation -> 0,
        TestBlockFactory.getNonBreakingInstance(),
        null
    );

    /**
     * The pages that the sharing tests hand to joins, each in a holder of its own as the session does. Whatever a join leaves in its
     * holder is released after the test.
     */
    private final List<AtomicReference<Page>> pageHolders = new ArrayList<>();
    /**
     * The blocks of the results that the sharing tests make, which must have no reference left once every holder is released.
     */
    private final List<Block> sharedBlocks = new ArrayList<>();

    @After
    public void releasePages() {
        for (AtomicReference<Page> holder : pageHolders) {
            Page page = holder.getAndSet(null);
            if (page != null) {
                page.close();
            }
        }
        for (Block block : sharedBlocks) {
            assertThat("a block of a shared result is still referenced", block.hasReferences(), is(false));
        }
    }

    public void testPlanWithoutSubPlans() {
        LogicalPlan plan = new Limit(Source.EMPTY, Literal.integer(Source.EMPTY, 10), relation(getFieldAttribute("k", DataType.INTEGER)));
        SubPlans subPlans = SubPlans.of(plan);
        assertThat(subPlans.mainPlan(), sameInstance(plan));
        assertThat(subPlans.dependencies(), equalTo(Map.of()));
        assertThat(subPlans.next(), nullValue());
    }

    /**
     * Two {@code IN} subqueries on the same input do not depend on each other. They get ids bottom-up and run in that order.
     */
    public void testIndependentSubPlans() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        LogicalPlan firstRight = relation(getFieldAttribute("a", DataType.INTEGER));
        LogicalPlan secondRight = relation(getFieldAttribute("b", DataType.INTEGER));
        LogicalPlan plan = semiJoin(semiJoin(relation(key), firstRight, key), secondRight, key);

        SubPlans subPlans = SubPlans.of(plan);
        assertThat(subPlans.dependencies(), equalTo(Map.of(0, Set.of(), 1, Set.of())));

        SemiJoin outer = as(subPlans.mainPlan(), SemiJoin.class);
        assertThat(as(outer.right(), SubPlanHolder.class).id(), equalTo(1));
        assertThat(as(outer.right(), SubPlanHolder.class).output(), equalTo(secondRight.output()));
        assertThat(as(as(outer.left(), SemiJoin.class).right(), SubPlanHolder.class).id(), equalTo(0));

        SubPlans.SubPlan first = subPlans.next();
        assertThat(first.id(), equalTo(0));
        assertThat(first.plan(), sameInstance(firstRight));
        assertThat(first.sharedWith(), empty());
        subPlans.complete(0, result(firstRight, 1), CONTEXT);

        SubPlans.SubPlan second = subPlans.next();
        assertThat(second.id(), equalTo(1));
        assertThat(second.plan(), sameInstance(secondRight));
        subPlans.complete(1, result(secondRight, 2), CONTEXT);

        assertThat(subPlans.next(), nullValue());
        // Each join became a filter on its IN list
        Filter outerFilter = as(subPlans.mainPlan(), Filter.class);
        assertThat(outerFilter.condition(), instanceOf(In.class));
        assertThat(as(outerFilter.child(), Filter.class).condition(), instanceOf(In.class));
        assertThat(subPlans.mainPlan().anyMatch(p -> p instanceof SubPlanHolder), is(false));
    }

    /**
     * A subquery inside a subquery: the outer sub-plan holds the holder of the inner one, so it depends on it and runs after it,
     * with the inner result in place.
     */
    public void testNestedSubPlan() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        FieldAttribute outerKey = getFieldAttribute("a", DataType.INTEGER);
        LogicalPlan innerRight = relation(getFieldAttribute("b", DataType.INTEGER));
        LogicalPlan outerRight = semiJoin(relation(outerKey), innerRight, outerKey);
        LogicalPlan plan = semiJoin(relation(key), outerRight, key);

        SubPlans subPlans = SubPlans.of(plan);
        assertThat(subPlans.dependencies(), equalTo(Map.of(0, Set.of(), 1, Set.of(0))));
        assertThat(as(as(subPlans.mainPlan(), SemiJoin.class).right(), SubPlanHolder.class).id(), equalTo(1));

        SubPlans.SubPlan inner = subPlans.next();
        assertThat(inner.id(), equalTo(0));
        assertThat(inner.plan(), sameInstance(innerRight));
        subPlans.complete(0, result(innerRight, 1), CONTEXT);

        SubPlans.SubPlan outer = subPlans.next();
        assertThat(outer.id(), equalTo(1));
        assertThat(outer.plan().anyMatch(p -> p instanceof SubPlanHolder), is(false));
        assertThat(as(outer.plan(), Filter.class).condition(), instanceOf(In.class));
        subPlans.complete(1, result(outerRight, 2), CONTEXT);

        assertThat(subPlans.next(), nullValue());
        assertThat(as(subPlans.mainPlan(), Filter.class).condition(), instanceOf(In.class));
    }

    /**
     * The sub-plan of an {@code INLINE STATS} is built from the left side of its join, so it depends on the sub-plans that side
     * waits for, and it is built only when they have results: it sees the rewrite of the left side.
     */
    public void testInlineJoinSubPlanIsBuiltFromRewrittenLeftSide() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        LogicalPlan subquery = relation(getFieldAttribute("a", DataType.INTEGER));
        LogicalPlan left = semiJoin(relation(key), subquery, key);
        LogicalPlan right = new Filter(Source.EMPTY, new StubRelation(Source.EMPTY, List.of(key)), new IsNotNull(Source.EMPTY, key));
        LogicalPlan plan = new InlineJoin(Source.EMPTY, left, right, JoinTypes.LEFT, List.of(key), List.of(key));

        SubPlans subPlans = SubPlans.of(plan);
        assertThat(subPlans.dependencies(), equalTo(Map.of(0, Set.of(), 1, Set.of(0))));
        SubPlanHolder holder = as(as(subPlans.mainPlan(), InlineJoin.class).right(), SubPlanHolder.class);
        assertThat(holder.id(), equalTo(1));
        // What the right side reads from the left side is still referenced, so nothing prunes it from the left side
        assertThat(holder.inputs(), equalTo(List.of(key)));
        assertThat(holder.references().contains(key), is(true));

        SubPlans.SubPlan first = subPlans.next();
        assertThat(first.id(), equalTo(0));
        assertThat(first.kind(), equalTo("semi_join"));
        assertThat(first.isSubqueryJoin(), is(true));
        assertThat(first.resultSentToDataNodes(), is(false));
        assertThat(first.checkCopiedResultSize(), is(false));
        subPlans.complete(0, result(subquery, 1), CONTEXT);

        SubPlans.SubPlan inline = subPlans.next();
        assertThat(inline.id(), equalTo(1));
        assertThat(inline.kind(), equalTo("inline_join"));
        assertThat(inline.isSubqueryJoin(), is(false));
        assertThat(inline.resultSentToDataNodes(), is(true));
        assertThat(inline.checkCopiedResultSize(), is(false));
        assertThat(inline.plan().anyMatch(p -> p instanceof SubPlanHolder || p instanceof StubRelation), is(false));
        // The stub became the left side as it is now, where the IN subquery is an IN list
        Filter inlineFilter = as(inline.plan(), Filter.class);
        assertThat(inlineFilter.condition(), instanceOf(IsNotNull.class));
        assertThat(as(inlineFilter.child(), Filter.class).condition(), instanceOf(In.class));

        LocalRelation inlineResult = result(right, 3);
        subPlans.complete(1, inlineResult, CONTEXT);
        assertThat(subPlans.next(), nullValue());
        assertThat(as(subPlans.mainPlan(), InlineJoin.class).right(), sameInstance(inlineResult));
    }

    /**
     * A rewrite sees the plan whole, so pruning columns removes from a sub-plan what nothing above its join reads. A sub-plan that is
     * rewritten on its own would keep every column, and the result would carry them all.
     */
    public void testRewritePrunesColumnsOfPendingSubPlan() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        FieldAttribute value = getFieldAttribute("v", DataType.INTEGER);
        Alias sum = new Alias(Source.EMPTY, "s", new Sum(Source.EMPTY, value));
        Alias count = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, value));
        LogicalPlan right = new Aggregate(
            Source.EMPTY,
            new StubRelation(Source.EMPTY, List.of(key, value)),
            List.of(key),
            List.of(sum, count, key)
        );
        InlineJoin join = new InlineJoin(Source.EMPTY, relation(key, value), right, JoinTypes.LEFT, List.of(key), List.of(key));
        // Only one of the two aggregates is read
        SubPlans subPlans = SubPlans.of(new Project(Source.EMPTY, join, List.of(value, sum.toAttribute(), key)));
        SubPlanHolder holder = as(as(as(subPlans.mainPlan(), Project.class).child(), InlineJoin.class).right(), SubPlanHolder.class);
        assertThat(holder.output(), equalTo(List.of(sum.toAttribute(), count.toAttribute(), key)));

        subPlans.rewrite(new PruneColumns()::apply);

        assertThat(subPlans.mainPlan().anyMatch(p -> p instanceof PendingSubPlan), is(false));
        holder = as(as(as(subPlans.mainPlan(), Project.class).child(), InlineJoin.class).right(), SubPlanHolder.class);
        assertThat(holder.id(), equalTo(0));
        assertThat(holder.output(), equalTo(List.of(sum.toAttribute(), key)));
        SubPlans.SubPlan subPlan = subPlans.next();
        assertThat(subPlan.id(), equalTo(0));
        assertThat(as(subPlan.plan(), Aggregate.class).aggregates(), equalTo(List.of(sum, key)));
    }

    /**
     * A rewrite may find that a join adds nothing to the plan and remove it with its sub-plan, which then does not run.
     */
    public void testRewriteRemovesJoinWhoseSubPlanIsNotRead() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        Alias count = new Alias(Source.EMPTY, "c", new Count(Source.EMPTY, key));
        LogicalPlan right = new Aggregate(Source.EMPTY, new StubRelation(Source.EMPTY, List.of(key)), List.of(key), List.of(count, key));
        InlineJoin join = new InlineJoin(Source.EMPTY, relation(key), right, JoinTypes.LEFT, List.of(key), List.of(key));
        // The aggregate is not read, and without it the sub-plan has only the join key, which the left side has too
        SubPlans subPlans = SubPlans.of(new Project(Source.EMPTY, join, List.of(key)));
        assertThat(subPlans.next().id(), equalTo(0));

        subPlans.rewrite(new PruneColumns()::apply);

        assertThat(subPlans.mainPlan().anyMatch(p -> p instanceof SubPlanJoin || p instanceof PendingSubPlan), is(false));
        assertThat(subPlans.next(), nullValue());
    }

    /**
     * A rewrite that is not the result of a sub-plan, as approximation makes, reaches the sub-plans that have not run.
     */
    public void testRewriteReachesPendingSubPlans() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        FieldAttribute rightKey = getFieldAttribute("a", DataType.INTEGER);
        LogicalPlan right = new Limit(Source.EMPTY, Literal.integer(Source.EMPTY, 10), relation(rightKey));
        SubPlans subPlans = SubPlans.of(semiJoin(new Limit(Source.EMPTY, Literal.integer(Source.EMPTY, 10), relation(key)), right, key));

        subPlans.rewrite(plan -> plan.transformUp(Limit.class, limit -> limit.withLimit(Literal.integer(Source.EMPTY, 5))));

        assertThat(as(as(subPlans.mainPlan(), SemiJoin.class).left(), Limit.class).limit().fold(null), equalTo(5));
        assertThat(as(subPlans.next().plan(), Limit.class).limit().fold(null), equalTo(5));
    }

    /**
     * A sub-plan whose join a rewrite removed from the main plan does not run.
     */
    public void testSubPlanWithoutReaderDoesNotRun() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        LogicalPlan left = relation(key);
        SubPlans subPlans = SubPlans.of(semiJoin(left, relation(getFieldAttribute("a", DataType.INTEGER)), key));
        assertThat(subPlans.next().id(), equalTo(0));

        subPlans.rewrite(plan -> plan instanceof SemiJoin join ? join.left() : plan);

        assertThat(subPlans.mainPlan(), sameInstance(left));
        assertThat(subPlans.next(), nullValue());
    }

    /**
     * The same subquery in two joins is two sub-plans, of which one runs. The other is named with it, with the columns of the result
     * as its own join knows them, and gets the result too.
     */
    public void testSameSubqueryInTwoJoinsRunsOnce() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        LogicalPlan firstRight = new Limit(
            Source.EMPTY,
            Literal.integer(Source.EMPTY, 10),
            relation(getFieldAttribute("a", DataType.INTEGER))
        );
        LogicalPlan secondRight = new Limit(
            Source.EMPTY,
            Literal.integer(Source.EMPTY, 10),
            relation(getFieldAttribute("a", DataType.INTEGER))
        );
        assertThat(firstRight, not(equalTo(secondRight)));

        SubPlans subPlans = SubPlans.of(semiJoin(semiJoin(relation(key), firstRight, key), secondRight, key));
        assertThat(subPlans.dependencies(), equalTo(Map.of(0, Set.of(), 1, Set.of())));

        SubPlans.SubPlan subPlan = subPlans.next();
        assertThat(subPlan.id(), equalTo(0));
        assertThat(subPlan.plan(), sameInstance(firstRight));
        assertThat(subPlan.sharedWith(), equalTo(List.of(1)));
        runShared(subPlans, subPlan, 1);

        assertThat(subPlans.next(), nullValue());
        Filter outerFilter = as(subPlans.mainPlan(), Filter.class);
        assertThat(outerFilter.condition(), instanceOf(In.class));
        assertThat(as(outerFilter.child(), Filter.class).condition(), instanceOf(In.class));
    }

    /**
     * Two subqueries that differ in anything but their attribute ids each run.
     */
    public void testDifferentSubqueriesAreNotShared() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        LogicalPlan firstRight = new Limit(
            Source.EMPTY,
            Literal.integer(Source.EMPTY, 10),
            relation(getFieldAttribute("a", DataType.INTEGER))
        );
        LogicalPlan secondRight = new Limit(
            Source.EMPTY,
            Literal.integer(Source.EMPTY, 20),
            relation(getFieldAttribute("a", DataType.INTEGER))
        );
        SubPlans subPlans = SubPlans.of(semiJoin(semiJoin(relation(key), firstRight, key), secondRight, key));

        assertThat(subPlans.next().sharedWith(), empty());
        subPlans.complete(0, result(firstRight, 1), CONTEXT);
        SubPlans.SubPlan second = subPlans.next();
        assertThat(second.id(), equalTo(1));
        assertThat(second.sharedWith(), empty());
    }

    /**
     * A subquery that samples gives other rows each time it runs, so each use of it runs.
     */
    public void testSampledSubqueryIsNotShared() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        LogicalPlan firstRight = new Sample(
            Source.EMPTY,
            Literal.fromDouble(Source.EMPTY, 0.5),
            relation(getFieldAttribute("a", DataType.INTEGER))
        );
        LogicalPlan secondRight = new Sample(
            Source.EMPTY,
            Literal.fromDouble(Source.EMPTY, 0.5),
            relation(getFieldAttribute("a", DataType.INTEGER))
        );
        assertThat(SameQuery.exceptIds(firstRight, secondRight), is(true));
        SubPlans subPlans = SubPlans.of(semiJoin(semiJoin(relation(key), firstRight, key), secondRight, key));

        assertThat(subPlans.next().sharedWith(), empty());
    }

    /**
     * Two uses of a subquery that has a subquery of its own: the inner one runs once for both, and only then are the outer ones the
     * same query, because each has the inner result in place.
     */
    public void testSameNestedSubqueryRunsOnce() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        LogicalPlan firstInner = relation(getFieldAttribute("b", DataType.INTEGER));
        LogicalPlan secondInner = relation(getFieldAttribute("b", DataType.INTEGER));
        FieldAttribute firstOuterKey = getFieldAttribute("a", DataType.INTEGER);
        FieldAttribute secondOuterKey = getFieldAttribute("a", DataType.INTEGER);
        LogicalPlan firstOuter = semiJoin(relation(firstOuterKey), firstInner, firstOuterKey);
        LogicalPlan secondOuter = semiJoin(relation(secondOuterKey), secondInner, secondOuterKey);

        SubPlans subPlans = SubPlans.of(semiJoin(semiJoin(relation(key), firstOuter, key), secondOuter, key));
        assertThat(subPlans.dependencies(), equalTo(Map.of(0, Set.of(), 1, Set.of(0), 2, Set.of(), 3, Set.of(2))));

        SubPlans.SubPlan inner = subPlans.next();
        assertThat(inner.id(), equalTo(0));
        assertThat(inner.sharedWith(), equalTo(List.of(2)));
        runShared(subPlans, inner, 1);

        // The second inner one took its result before its turn, because the left side of its join has no holder
        SubPlans.SubPlan outer = subPlans.next();
        assertThat(outer.id(), equalTo(1));
        assertThat(outer.sharedWith(), equalTo(List.of(3)));
        runShared(subPlans, outer, 2);

        assertThat(subPlans.next(), nullValue());
        assertThat(subPlans.mainPlan().anyMatch(p -> p instanceof SubPlanHolder), is(false));
    }

    /**
     * A shared result reaches its join only once the left side of that join has no holder. Here the left side of the second
     * {@code IN} holds a join whose sub-plan has not run, and whose result can still change what that {@code IN} becomes: the
     * {@code IN} decides between a filter and a hash join from what its left side reads.
     */
    public void testSharedResultWaitsForTheHoldersOnTheLeft() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        FieldAttribute middleKey = getFieldAttribute("c", DataType.INTEGER);
        LogicalPlan firstCopy = relation(getFieldAttribute("b", DataType.INTEGER));
        LogicalPlan secondCopy = relation(getFieldAttribute("b", DataType.INTEGER));
        // The first copy is inside the subquery of the middle join, which is on the left of the join that reads the second copy
        LogicalPlan middleRight = semiJoin(relation(middleKey), firstCopy, middleKey);
        SubPlans subPlans = SubPlans.of(semiJoin(semiJoin(relation(key), middleRight, key), secondCopy, key));
        assertThat(subPlans.dependencies(), equalTo(Map.of(0, Set.of(), 1, Set.of(0), 2, Set.of())));

        SubPlans.SubPlan first = subPlans.next();
        assertThat(first.id(), equalTo(0));
        assertThat(first.sharedWith(), equalTo(List.of(2)));
        runShared(subPlans, first, 1);

        SubPlans.SubPlan middle = subPlans.next();
        assertThat(middle.id(), equalTo(1));
        assertThat("the second copy is still waiting", holderIds(subPlans.mainPlan()), equalTo(List.of(1, 2)));
        runShared(subPlans, middle, 1);

        assertThat(subPlans.next(), nullValue());
        assertThat(holderIds(subPlans.mainPlan()), empty());
    }

    /**
     * A shared result is kept for a sub-plan that a rewrite changes before its turn. It is the same query no more, so it runs, and
     * the page it was kept is released.
     */
    public void testSharedResultOfASubPlanChangedSinceIsNotUsed() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        FieldAttribute middleKey = getFieldAttribute("c", DataType.INTEGER);
        LogicalPlan firstCopy = relation(getFieldAttribute("b", DataType.INTEGER));
        LogicalPlan secondCopy = relation(getFieldAttribute("b", DataType.INTEGER));
        LogicalPlan middleRight = semiJoin(relation(middleKey), firstCopy, middleKey);
        SubPlans subPlans = SubPlans.of(semiJoin(semiJoin(relation(key), middleRight, key), secondCopy, key));

        runShared(subPlans, subPlans.next(), 1);
        // A rewrite between phases limits the second copy
        subPlans.rewrite(
            plan -> plan.transformUp(
                LogicalPlan.class,
                p -> p instanceof PendingSubPlan pendingSubPlan && pendingSubPlan.id() == 2
                    ? pendingSubPlan.replaceChild(new Limit(Source.EMPTY, Literal.integer(Source.EMPTY, 1), pendingSubPlan.child()))
                    : p
            )
        );
        runShared(subPlans, subPlans.next(), 1);

        SubPlans.SubPlan second = subPlans.next();
        assertThat(second.id(), equalTo(2));
        assertThat(second.plan(), instanceOf(Limit.class));
        assertThat("the page kept for it is released", pageHolders.get(1).get(), nullValue());
        runShared(subPlans, second, 1);
        assertThat(subPlans.next(), nullValue());
    }

    /**
     * Two plans are the same query only if the ids of one map to the ids of the other one for one.
     */
    public void testSameQueryMapsIdsOneForOne() {
        FieldAttribute a = getFieldAttribute("a", DataType.INTEGER);
        FieldAttribute b = getFieldAttribute("b", DataType.INTEGER);
        FieldAttribute otherA = getFieldAttribute("a", DataType.INTEGER);
        FieldAttribute otherB = getFieldAttribute("b", DataType.INTEGER);
        LogicalPlan plan = new Filter(Source.EMPTY, relation(a, b), new IsNotNull(Source.EMPTY, a));

        assertThat(SameQuery.exceptIds(plan, plan), is(true));
        assertThat(
            SameQuery.exceptIds(plan, new Filter(Source.EMPTY, relation(otherA, otherB), new IsNotNull(Source.EMPTY, otherA))),
            is(true)
        );
        // The filter is on the other column
        assertThat(
            SameQuery.exceptIds(plan, new Filter(Source.EMPTY, relation(otherA, otherB), new IsNotNull(Source.EMPTY, otherB))),
            is(false)
        );
        // A column that is not the one the relation has
        assertThat(
            SameQuery.exceptIds(
                plan,
                new Filter(Source.EMPTY, relation(otherA, otherB), new IsNotNull(Source.EMPTY, getFieldAttribute("a", DataType.INTEGER)))
            ),
            is(false)
        );
    }

    /**
     * Each join has a holder of its own, also when it shares a result, so two joins must not read one holder.
     */
    public void testSecondReaderOfAResultIsRejected() {
        FieldAttribute key = getFieldAttribute("k", DataType.LONG);
        FieldAttribute rightKey = getFieldAttribute("a", DataType.LONG);
        LogicalPlan right = relation(rightKey);
        HashJoin join = new HashJoin(
            Source.EMPTY,
            relation(key),
            right,
            List.of(key),
            List.of(rightKey),
            List.of(),
            HashJoin.Kind.ESQL_INNER_JOIN
        );
        SubPlans subPlans = SubPlans.of(join);
        // The same holder on a second join
        subPlans.rewrite(plan -> plan instanceof HashJoin reader ? reader.replaceLeft(reader) : plan);

        Exception e = expectThrows(IllegalStateException.class, () -> subPlans.complete(0, result(right, 1), CONTEXT));
        assertThat(e.getMessage(), containsString("more than one join reads the result of sub-plan [0]"));
    }

    public void testPhaseIdsDoNotCollideWithHolderIds() {
        FieldAttribute key = getFieldAttribute("k", DataType.INTEGER);
        SubPlans subPlans = SubPlans.of(semiJoin(relation(key), relation(getFieldAttribute("a", DataType.INTEGER)), key));
        assertThat(subPlans.dependencies().keySet(), equalTo(Set.of(0)));
        assertThat(subPlans.dependencies().get(0), empty());
        assertThat(subPlans.newPhaseId(), equalTo(1));
        assertThat(subPlans.newPhaseId(), equalTo(2));
        assertThat(subPlans.next().id(), not(equalTo(1)));
    }

    private static SemiJoin semiJoin(LogicalPlan left, LogicalPlan right, Attribute leftField) {
        return new SemiJoin(Source.EMPTY, left, right, List.of(leftField), List.of(right.output().getFirst()));
    }

    private static LocalRelation relation(Attribute... output) {
        return new LocalRelation(Source.EMPTY, List.of(output), EmptyLocalSupplier.EMPTY);
    }

    /**
     * Runs a sub-plan as the session does: its result goes to its own join, and each sub-plan that shares it gets a page of its own
     * on the same blocks. Every page is made, and held where the test releases it, before the first join sees the result, which it
     * may release or fail on.
     */
    private void runShared(SubPlans subPlans, SubPlans.SubPlan subPlan, int value) {
        LocalRelation result = result(subPlan.plan(), value);
        Page page = result.supplier().get();
        for (int b = 0; b < page.getBlockCount(); b++) {
            sharedBlocks.add(page.getBlock(b));
        }
        SubPlanJoin.ResultContext context = context(page);
        List<SubPlanJoin.ResultContext> sharedContexts = new ArrayList<>();
        for (int i = 0; i < subPlan.sharedWith().size(); i++) {
            sharedContexts.add(context(page.shallowCopy()));
        }
        subPlans.complete(subPlan.id(), result, context);
        for (int i = 0; i < sharedContexts.size(); i++) {
            subPlans.shareResult(subPlan.sharedWith().get(i), Source.EMPTY, sharedContexts.get(i));
        }
    }

    private SubPlanJoin.ResultContext context(Page page) {
        AtomicReference<Page> holder = new AtomicReference<>(page);
        pageHolders.add(holder);
        return new SubPlanJoin.ResultContext(10, relation -> 0, TestBlockFactory.getNonBreakingInstance(), holder);
    }

    /**
     * The ids of the holders left in a plan, from the top.
     */
    private static List<Integer> holderIds(LogicalPlan plan) {
        List<Integer> ids = new ArrayList<>();
        plan.forEachDown(SubPlanHolder.class, holder -> ids.add(holder.id()));
        return ids;
    }

    /**
     * A single row with {@code value} in every column of {@code plan}'s output.
     */
    private static LocalRelation result(LogicalPlan plan, int value) {
        List<Attribute> output = plan.output();
        Block[] blocks = new Block[output.size()];
        for (int i = 0; i < blocks.length; i++) {
            Object boxed = output.get(i).dataType() == DataType.LONG ? (Object) (long) value : (Object) value;
            blocks[i] = BlockUtils.constantBlock(TestBlockFactory.getNonBreakingInstance(), boxed, 1);
        }
        return new LocalRelation(Source.EMPTY, output, LocalSupplier.of(new Page(blocks)));
    }
}
