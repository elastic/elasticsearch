/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.query.BoolQueryBuilder;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.querydsl.query.ExistsQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.NestedQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.NotQuery;
import org.elasticsearch.xpack.esql.core.querydsl.query.Query;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.logical.local.EmptyLocalSupplier;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.EvalExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.LocalSourceExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.querydsl.query.SingleValueQuery;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicateSerializationTests.analyzedPredicate;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;

public class NestedPredicateLuceneTests extends ESTestCase {
    private static final LucenePushdownPredicates CHILDREN = PushNestedPredicateToSource.childFields(new EsqlFlags(true));
    private static final String EQUALS_A = "items.sku == \"a\"";
    private static final String NEVER_NULL = "items.sku IS NOT NULL";
    private static final String EQUALS_A_OR_B = "items.sku == \"a\" OR items.sku == \"b\"";
    private static final QueryBuilder SKU_MISSING = new NestedQuery(
        Source.EMPTY,
        "items",
        new NotQuery(Source.EMPTY, new ExistsQuery(Source.EMPTY, "items.sku")),
        ScoreMode.None
    ).toQueryBuilder();

    public void testAQueryableChildTranslatesToAnExactNestedQuery() {
        NestedPredicate predicate = predicate(EQUALS_A);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(translation.exact(), is(true));
        assertIsTheNestedQueryForSkuA(translation.query());
    }

    public void testAChildTheShardsCannotQueryDoesNotTranslate() {
        assertThat(PushNestedPredicateToSource.translate(predicate(EQUALS_A), CHILDREN, stats(Map.of())), is(nullValue()));
    }

    public void testAChildQueryableOnlyAsAnotherTypeDoesNotTranslate() {
        NestedPredicate predicate = predicate(EQUALS_A);
        Map<String, DataType> asAnotherType = Map.of("items.sku", DataType.INTEGER);

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, stats(asAnotherType)), is(nullValue()));
    }

    public void testAnUntranslatablePredicateDoesNotTranslate() {
        NestedPredicate predicate = predicate("items.qty + 1 > 2");
        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, stats(queryableAsRead(predicate))), is(nullValue()));
    }

    public void testANegatedTranslationOfAPredicateThatCanBeNullIsPushedAsMustNotAndRechecked() {
        NestedPredicate predicate = predicate(EQUALS_A);

        PushNestedPredicateToSource.Pushed pushed = PushNestedPredicateToSource.push(
            predicate,
            true,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(pushed.exact(), is(false));
        assertIsTheMustNotNestedQueryForSkuA(pushed.query());
    }

    public void testANegatedTranslationOfAPredicateThatIsNeverNullIsPushedAsMustNotExactly() {
        NestedPredicate predicate = predicate(NEVER_NULL);

        PushNestedPredicateToSource.Pushed pushed = PushNestedPredicateToSource.push(
            predicate,
            true,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(pushed.exact(), is(true));
        assertThat(pushed.query(), instanceOf(BoolQueryBuilder.class));
        assertThat(((BoolQueryBuilder) pushed.query()).mustNot(), hasSize(1));
    }

    public void testANegatedConjunctOfAPredicateThatCanBeNullStaysInTheFilterAfterItIsPushed() {
        NestedPredicate predicate = predicate(EQUALS_A);
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), new Not(Source.EMPTY, predicate));

        PhysicalPlan planned = new PushNestedPredicateToSource().apply(filter, context(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(FilterExec.class));
        assertThat(((FilterExec) planned).condition(), equalTo(new Not(Source.EMPTY, predicate)));
        assertThat(((EsQueryExec) ((FilterExec) planned).child()).query(), instanceOf(BoolQueryBuilder.class));
    }

    public void testANegatedConjunctOfAPredicateThatIsNeverNullLeavesTheFilter() {
        NestedPredicate predicate = predicate(NEVER_NULL);
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), new Not(Source.EMPTY, predicate));

        PhysicalPlan planned = new PushNestedPredicateToSource().apply(filter, context(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(EsQueryExec.class));
    }

    public void testANegatedComparisonOnSingleValuedChildrenIsPushedExactlyWithoutTheParentsOfUnknownChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);

        PushNestedPredicateToSource.Pushed pushed = PushNestedPredicateToSource.push(predicate, true, CHILDREN, singleValued(predicate));

        assertThat(pushed.exact(), is(true));
        assertThat(pushed.query(), instanceOf(BoolQueryBuilder.class));
        BoolQueryBuilder negated = (BoolQueryBuilder) pushed.query();
        assertThat(negated.mustNot(), hasSize(2));
        assertIsTheNestedQueryForSkuA(negated.mustNot().get(0));
        assertThat(negated.mustNot().get(1), equalTo(SKU_MISSING));
        assertThat(negated.must(), is(empty()));
        assertThat(negated.filter(), is(empty()));
    }

    public void testANegatedConjunctOfAComparisonOnSingleValuedChildrenLeavesTheFilter() {
        NestedPredicate predicate = predicate(EQUALS_A);
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), new Not(Source.EMPTY, predicate));

        PhysicalPlan planned = new PushNestedPredicateToSource().apply(filter, context(singleValued(predicate)));

        assertThat(planned, instanceOf(EsQueryExec.class));
    }

    public void testANegatedDisjunctionOnSingleValuedChildrenIsPushedAsMustNotAndRechecked() {
        NestedPredicate predicate = predicate(EQUALS_A_OR_B);

        PushNestedPredicateToSource.Pushed pushed = PushNestedPredicateToSource.push(predicate, true, CHILDREN, singleValued(predicate));

        assertThat(pushed.exact(), is(false));
    }

    public void testAComparisonOnSingleValuedChildrenTranslatesWithAQueryForItsUnknownChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            singleValued(predicate)
        );

        assertThat(translation.unknown(), equalTo(SKU_MISSING));
    }

    public void testAComparisonOnChildrenThatCanBeMultivaluedHasNoQueryForItsUnknownChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(translation.unknown(), is(nullValue()));
    }

    public void testADisjunctionOnSingleValuedChildrenHasNoQueryForItsUnknownChildren() {
        NestedPredicate predicate = predicate(EQUALS_A_OR_B);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            singleValued(predicate)
        );

        assertThat(translation.exact(), is(true));
        assertThat(translation.unknown(), is(nullValue()));
    }

    public void testAnUnnegatedExactTranslationIsPushedAsTheNestedQuery() {
        NestedPredicate predicate = predicate(EQUALS_A);

        PushNestedPredicateToSource.Pushed pushed = PushNestedPredicateToSource.push(
            predicate,
            false,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(pushed.exact(), is(true));
        assertIsTheNestedQueryForSkuA(pushed.query());
    }

    public void testNothingTranslatesWhenTheShardsRefuseExpensiveQueries() {
        NestedPredicate onAChild = predicate(EQUALS_A);
        NestedPredicate onTheCollection = analyzedPredicate("FROM ne | WHERE NESTED_ANY(items, true) | LIMIT 10");
        SearchStats refusing = stats(queryableAsRead(onAChild), false);

        assertThat(PushNestedPredicateToSource.translate(onAChild, CHILDREN, refusing), is(nullValue()));
        assertThat(PushNestedPredicateToSource.translate(onTheCollection, CHILDREN, refusing), is(nullValue()));
        assertThat(PushNestedPredicateToSource.push(onAChild, false, CHILDREN, refusing), is(nullValue()));
    }

    public void testEvalKeepsReadingChildrenWhenTheShardsRefuseExpensiveQueries() {
        NestedPredicate predicate = predicate(EQUALS_A);
        EvalExec eval = eval(predicate);
        LocalPhysicalOptimizerContext refusing = context(stats(queryableAsRead(predicate), false));

        assertThat(new EvaluateNestedPredicateInLucene().apply(eval, refusing), equalTo(eval));
    }

    public void testAPredicateTheShardsCannotQueryIsNotPushed() {
        assertThat(PushNestedPredicateToSource.push(predicate(EQUALS_A), false, CHILDREN, stats(Map.of())), is(nullValue()));
    }

    public void testFilterOfAnExactPredicateIsEvaluatedByLucene() {
        NestedPredicate predicate = predicate(EQUALS_A);
        assertEvaluatedByTheNestedQuery(new FilterExec(Source.EMPTY, source(), predicate), predicate);
    }

    public void testEvalOfAPredicateThatCanBeNullIsEvaluatedByReadingTheChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);
        EvalExec eval = eval(predicate);

        assertThat(new EvaluateNestedPredicateInLucene().apply(eval, context(queryableAsRead(predicate))), equalTo(eval));
    }

    public void testEvalOfAPredicateThatIsNeverNullIsEvaluatedByLucene() {
        NestedPredicate predicate = predicate(NEVER_NULL);
        PhysicalPlan planned = new EvaluateNestedPredicateInLucene().apply(eval(predicate), context(queryableAsRead(predicate)));

        assertThat(only(planned).queryBuilder(), is(notNullValue()));
    }

    public void testNegatedFilterOfAPredicateThatCanBeNullIsEvaluatedByReadingTheChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);
        FilterExec filter = new FilterExec(Source.EMPTY, source(), new Not(Source.EMPTY, predicate));

        assertThat(new EvaluateNestedPredicateInLucene().apply(filter, context(queryableAsRead(predicate))), equalTo(filter));
    }

    public void testNegatedFilterOfAPredicateThatIsNeverNullIsEvaluatedByLucene() {
        NestedPredicate predicate = predicate(NEVER_NULL);
        FilterExec filter = new FilterExec(Source.EMPTY, source(), new Not(Source.EMPTY, predicate));

        assertThat(
            only(new EvaluateNestedPredicateInLucene().apply(filter, context(queryableAsRead(predicate)))).queryBuilder(),
            is(notNullValue())
        );
    }

    public void testPredicateUnderIsNullInAFilterIsEvaluatedByReadingTheChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);
        FilterExec filter = new FilterExec(Source.EMPTY, source(), new IsNull(Source.EMPTY, predicate));

        assertThat(new EvaluateNestedPredicateInLucene().apply(filter, context(queryableAsRead(predicate))), equalTo(filter));
    }

    public void testPredicateInADisjunctionAndConjunctionOfAFilterIsEvaluatedByLucene() {
        NestedPredicate predicate = predicate(EQUALS_A);
        Expression condition = new Or(Source.EMPTY, new And(Source.EMPTY, predicate, Literal.TRUE), Literal.FALSE);
        FilterExec filter = new FilterExec(Source.EMPTY, source(), condition);

        PhysicalPlan planned = new EvaluateNestedPredicateInLucene().apply(filter, context(queryableAsRead(predicate)));

        assertThat(only(planned).queryBuilder(), is(notNullValue()));
    }

    public void testPredicateBelowANegatedDisjunctionIsEvaluatedByReadingTheChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);
        FilterExec filter = new FilterExec(Source.EMPTY, source(), new Not(Source.EMPTY, new Or(Source.EMPTY, predicate, Literal.FALSE)));

        assertThat(new EvaluateNestedPredicateInLucene().apply(filter, context(queryableAsRead(predicate))), equalTo(filter));
    }

    public void testEvalOfAComparisonOnSingleValuedChildrenIsEvaluatedByLuceneWithItsUnknownChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);

        NestedPredicate lucene = only(new EvaluateNestedPredicateInLucene().apply(eval(predicate), context(singleValued(predicate))));

        assertIsTheNestedQueryForSkuA(lucene.queryBuilder());
        assertThat(lucene.unknownQueryBuilder(), equalTo(SKU_MISSING));
    }

    public void testPredicateUnderIsNullInAFilterOnSingleValuedChildrenIsEvaluatedByLuceneWithItsUnknownChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);
        FilterExec filter = new FilterExec(Source.EMPTY, source(), new IsNull(Source.EMPTY, predicate));

        NestedPredicate lucene = only(new EvaluateNestedPredicateInLucene().apply(filter, context(singleValued(predicate))));

        assertIsTheNestedQueryForSkuA(lucene.queryBuilder());
        assertThat(lucene.unknownQueryBuilder(), equalTo(SKU_MISSING));
    }

    public void testFilterOfAComparisonOnSingleValuedChildrenNeedsNoQueryForItsUnknownChildren() {
        NestedPredicate predicate = predicate(EQUALS_A);
        FilterExec filter = new FilterExec(Source.EMPTY, source(), predicate);

        NestedPredicate lucene = only(new EvaluateNestedPredicateInLucene().apply(filter, context(singleValued(predicate))));

        assertIsTheNestedQueryForSkuA(lucene.queryBuilder());
        assertThat(lucene.unknownQueryBuilder(), is(nullValue()));
    }

    public void testEvalOfADisjunctionOnSingleValuedChildrenIsEvaluatedByReadingTheChildren() {
        NestedPredicate predicate = predicate(EQUALS_A_OR_B);
        EvalExec eval = eval(predicate);

        assertThat(new EvaluateNestedPredicateInLucene().apply(eval, context(singleValued(predicate))), equalTo(eval));
    }

    public void testAPredicateTheShardsCannotQueryIsLeftToTheChildren() {
        EvalExec eval = eval(predicate(EQUALS_A));
        assertThat(new EvaluateNestedPredicateInLucene().apply(eval, context(Map.of())), equalTo(eval));
    }

    public void testAPredicateThatAlreadyHasAQueryKeepsIt() {
        NestedPredicate predicate = predicate(EQUALS_A);
        QueryBuilder existing = QueryBuilders.matchAllQuery();
        EvalExec eval = eval(predicate.withQueryBuilder(existing));

        PhysicalPlan planned = new EvaluateNestedPredicateInLucene().apply(eval, context(queryableAsRead(predicate)));

        assertThat(only(planned).queryBuilder(), sameInstance(existing));
    }

    private static void assertEvaluatedByTheNestedQuery(PhysicalPlan plan, NestedPredicate predicate) {
        PhysicalPlan planned = new EvaluateNestedPredicateInLucene().apply(plan, context(queryableAsRead(predicate)));

        NestedPredicate lucene = only(planned);
        assertIsTheNestedQueryForSkuA(lucene.queryBuilder());
        assertThat(lucene, not(equalTo(predicate)));
    }

    private static void assertIsTheMustNotNestedQueryForSkuA(QueryBuilder query) {
        assertThat(query, instanceOf(BoolQueryBuilder.class));
        BoolQueryBuilder negated = (BoolQueryBuilder) query;
        assertThat(negated.mustNot(), hasSize(1));
        assertIsTheNestedQueryForSkuA(negated.mustNot().getFirst());
        assertThat(negated.must(), is(empty()));
        assertThat(negated.filter(), is(empty()));
    }

    private static void assertIsTheNestedQueryForSkuA(QueryBuilder query) {
        assertThat(query, instanceOf(NestedQueryBuilder.class));
        NestedQueryBuilder nested = (NestedQueryBuilder) query;
        assertThat(nested.path(), equalTo("items"));
        assertThat(nested.scoreMode(), equalTo(ScoreMode.None));
        assertThat(nested.ignoreUnmapped(), is(true));
        assertThat(nested.boost(), equalTo(Query.NO_SCORE_BOOST));
        assertThat(nested.query(), instanceOf(SingleValueQuery.Builder.class));
        SingleValueQuery.Builder child = (SingleValueQuery.Builder) nested.query();
        assertThat(child.field(), equalTo("items.sku"));
        assertThat(child.next(), equalTo(QueryBuilders.termQuery("items.sku", "a").boost(Query.NO_SCORE_BOOST)));
    }

    private static NestedPredicate only(PhysicalPlan plan) {
        List<NestedPredicate> found = new ArrayList<>();
        plan.forEachExpression(NestedPredicate.class, found::add);
        assertThat(found, hasSize(1));
        return found.getFirst();
    }

    private static EvalExec eval(NestedPredicate predicate) {
        return new EvalExec(Source.EMPTY, source(), List.of(new Alias(Source.EMPTY, "h", predicate)));
    }

    private static EsQueryExec scan() {
        return new EsQueryExec(Source.EMPTY, "ne", IndexMode.STANDARD, List.of(), null, null, null, List.of());
    }

    private static LocalSourceExec source() {
        return new LocalSourceExec(Source.EMPTY, List.of(), EmptyLocalSupplier.EMPTY);
    }

    private static LocalPhysicalOptimizerContext context(Map<String, DataType> queryable) {
        return context(stats(queryable));
    }

    private static LocalPhysicalOptimizerContext context(SearchStats stats) {
        return new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            EsqlTestUtils.TEST_CFG,
            FoldContext.small(),
            stats
        );
    }

    /**
     * {@link SearchStats} that a real shard answers from its mappings, which this test does not need: only the answer to whether a
     * child field is queryable as a given type.
     */
    private static SearchStats stats(Map<String, DataType> queryable) {
        return stats(queryable, true, Set.of());
    }

    private static SearchStats stats(Map<String, DataType> queryable, boolean nestedQueriesAllowed) {
        return stats(queryable, nestedQueriesAllowed, Set.of());
    }

    /** Stats of shards where every child field of {@code predicate} is queryable as read and has at most one value per child. */
    private static SearchStats singleValued(NestedPredicate predicate) {
        return stats(queryableAsRead(predicate), true, Set.copyOf(predicate.fieldNames()));
    }

    private static SearchStats stats(Map<String, DataType> queryable, boolean nestedQueriesAllowed, Set<String> singleValued) {
        return new SearchStats.UnsupportedSearchStats() {
            @Override
            public boolean nestedQueriesAllowed() {
                return nestedQueriesAllowed;
            }

            @Override
            public boolean nestedFieldIsQueryable(FieldAttribute.FieldName field, DataType type) {
                return queryable.get(field.string()) == type;
            }

            @Override
            public boolean nestedFieldIsSingleValued(FieldAttribute.FieldName field) {
                return singleValued.contains(field.string());
            }
        };
    }

    private static Map<String, DataType> queryableAsRead(NestedPredicate predicate) {
        Map<String, DataType> queryable = new HashMap<>();
        for (int i = 0; i < predicate.inputs().size(); i++) {
            queryable.put(predicate.fieldNames().get(i), predicate.inputs().get(i).dataType());
        }
        return queryable;
    }

    private static NestedPredicate predicate(String body) {
        return analyzedPredicate("FROM ne | WHERE NESTED_ANY(" + body + ") | LIMIT 10");
    }
}
