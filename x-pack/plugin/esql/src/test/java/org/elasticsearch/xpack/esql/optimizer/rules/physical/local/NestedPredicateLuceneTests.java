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
import org.elasticsearch.index.query.RangeQueryBuilder;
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
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicateTests;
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
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicateSerializationTests.analyzedPredicate;
import static org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicateTests.withParentFieldConjunct;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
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
    private static final String MV_IN_RANGE = "MV_IN_RANGE(items.price, 1.0, 5.0)";
    private static final String UNTRANSLATABLE = "items.qty > LENGTH(items.sku)";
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

    public void testAPredicateOverReferenceInputsTranslatesToTheSameNestedQuery() {
        NestedPredicate predicate = NestedPredicateTests.boundOverReferences(predicate(EQUALS_A));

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

    public void testAComparisonOfAChildFieldWithAChildFieldDoesNotTranslate() {
        NestedPredicate predicate = predicate("items.qty > items.qty");

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, singleValued(predicate)), is(nullValue()));
        assertThat(PushNestedPredicateToSource.push(predicate, true, CHILDREN, singleValued(predicate)), is(nullValue()));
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

    public void testEachChildFieldIsCheckedOnTheShardsOnceHoweverManyConjunctsReadIt() {
        NestedPredicate predicate = predicate("items.qty > 1 AND items.qty < 5 AND items.qty != 3");
        Map<String, DataType> queryable = queryableAsRead(predicate);
        AtomicInteger checks = new AtomicInteger();
        SearchStats counting = new SearchStats.UnsupportedSearchStats() {
            @Override
            public boolean nestedQueriesAllowed() {
                return true;
            }

            @Override
            public boolean nestedFieldIsQueryable(FieldAttribute.FieldName field, DataType type) {
                checks.incrementAndGet();
                return queryable.get(field.string()) == type;
            }
        };

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, counting), is(notNullValue()));
        assertThat(checks.get(), is(1));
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

    public void testATranslatableConjunctBesideAnUntranslatableOneTranslatesToASupersetQuery() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND " + UNTRANSLATABLE);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(translation.exact(), is(false));
        assertIsTheNestedQueryForSkuA(translation.query());
    }

    public void testUntranslatableConjunctsInEitherOrderLeaveTheSameSupersetQuery() {
        NestedPredicate predicate = predicate(UNTRANSLATABLE + " AND " + EQUALS_A);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(translation.exact(), is(false));
        assertIsTheNestedQueryForSkuA(translation.query());
    }

    public void testAPartiallyTranslatedPredicateIsPushedAndStillEvaluated() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND " + UNTRANSLATABLE);

        PushNestedPredicateToSource.Pushed pushed = PushNestedPredicateToSource.push(
            predicate,
            false,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(pushed.exact(), is(false));
        assertIsTheNestedQueryForSkuA(pushed.query());
    }

    public void testANegatedPartiallyTranslatedPredicateIsNotPushed() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND " + UNTRANSLATABLE);

        assertThat(PushNestedPredicateToSource.push(predicate, true, CHILDREN, stats(queryableAsRead(predicate))), is(nullValue()));
    }

    public void testADisjunctionWithAnUntranslatableSideDoesNotTranslate() {
        NestedPredicate predicate = predicate(EQUALS_A + " OR " + UNTRANSLATABLE);

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, stats(queryableAsRead(predicate))), is(nullValue()));
    }

    public void testConjunctsThatAreAllUntranslatableDoNotTranslate() {
        NestedPredicate predicate = predicate(UNTRANSLATABLE + " AND items.qty < LENGTH(items.sku) + 3");

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, stats(queryableAsRead(predicate))), is(nullValue()));
    }

    public void testAConjunctOnAChildTheShardsCannotQueryIsLeftOutOfTheSupersetQuery() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND items.qty > 1");
        Map<String, DataType> onlySku = Map.of("items.sku", DataType.KEYWORD);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(predicate, CHILDREN, stats(onlySku));

        assertThat(translation.exact(), is(false));
        assertIsTheNestedQueryForSkuA(translation.query());
    }

    public void testAPartiallyTranslatedPredicateIsNotEvaluatedByLuceneInEval() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND " + UNTRANSLATABLE);
        EvalExec eval = eval(predicate);

        assertThat(new EvaluateNestedPredicateInLucene().apply(eval, context(queryableAsRead(predicate))), equalTo(eval));
    }

    public void testAConjunctOnAUnionTypedChildIsLeftOutOfTheSupersetQuery() {
        NestedPredicate predicate = analyzedPredicate(
            "FROM ne_types | WHERE NESTED_ANY(TO_LONG(items.v) == 1 AND items.small > 1) | LIMIT 10"
        );

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(translation.exact(), is(false));
        assertThat(childClauseFields(translation.query()), contains("items.small"));
    }

    public void testAPredicateOnlyOnAUnionTypedChildDoesNotTranslate() {
        NestedPredicate predicate = analyzedPredicate("FROM ne_types | WHERE NESTED_ANY(TO_LONG(items.v) == 1) | LIMIT 10");

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, stats(queryableAsRead(predicate))), is(nullValue()));
    }

    public void testTheRuleKeepsThePartiallyPushedPredicateInAFilter() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND " + UNTRANSLATABLE);
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), predicate);

        PhysicalPlan planned = new PushNestedPredicateToSource().apply(filter, context(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(FilterExec.class));
        FilterExec kept = (FilterExec) planned;
        assertThat(kept.condition(), equalTo(predicate));
        assertThat(kept.child(), instanceOf(EsQueryExec.class));
        assertIsTheNestedQueryForSkuA(((EsQueryExec) kept.child()).query());
    }

    public void testTheRuleDropsTheFilterOfAFullyPushedPredicate() {
        NestedPredicate predicate = predicate(EQUALS_A);
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), predicate);

        PhysicalPlan planned = new PushNestedPredicateToSource().apply(filter, context(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(EsQueryExec.class));
        assertIsTheNestedQueryForSkuA(((EsQueryExec) planned).query());
    }

    public void testTheRuleLeavesANegatedPartiallyPushedPredicateInAFilterWithoutAQuery() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND " + UNTRANSLATABLE);
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), new Not(Source.EMPTY, predicate));

        assertThat(new PushNestedPredicateToSource().apply(filter, context(queryableAsRead(predicate))), equalTo(filter));
    }

    public void testAConjunctOnAParentFieldIsLeftOutOfTheSupersetQuery() {
        NestedPredicate predicate = withParentFieldConjunct(predicate(EQUALS_A));

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(translation.exact(), is(false));
        assertIsTheNestedQueryForSkuA(translation.query());
    }

    public void testANegatedPredicateWithAConjunctOnAParentFieldIsNotPushed() {
        NestedPredicate predicate = withParentFieldConjunct(predicate(EQUALS_A));

        assertThat(PushNestedPredicateToSource.push(predicate, true, CHILDREN, stats(queryableAsRead(predicate))), is(nullValue()));
    }

    public void testEveryTranslatableConjunctIsPushedBesideAnUntranslatableOne() {
        NestedPredicate partial = predicate(EQUALS_A + " AND items.qty > 1 AND " + UNTRANSLATABLE);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            partial,
            CHILDREN,
            stats(queryableAsRead(partial))
        );

        assertThat(translation.exact(), is(false));
        assertThat(childClauseFields(translation.query()), containsInAnyOrder("items.sku", "items.qty"));
    }

    public void testAnApproximateConjunctBesideAnExactOneIsPushedButNeedsARecheck() {
        NestedPredicate predicate = analyzedPredicate(
            "FROM ne_price | WHERE NESTED_ANY(" + EQUALS_A + " AND " + MV_IN_RANGE + ") | LIMIT 10"
        );

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(translation.exact(), is(false));
        assertThat(childClauseFields(translation.query()), containsInAnyOrder("items.sku", "items.price"));
    }

    public void testTheRuleKeepsTheFilterOfAPredicateWhoseEveryConjunctIsPushedButOneIsApproximate() {
        NestedPredicate predicate = analyzedPredicate(
            "FROM ne_price | WHERE NESTED_ANY(" + EQUALS_A + " AND " + MV_IN_RANGE + ") | LIMIT 10"
        );
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), predicate);

        PhysicalPlan planned = new PushNestedPredicateToSource().apply(filter, context(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(FilterExec.class));
        assertThat(((FilterExec) planned).condition(), equalTo(predicate));
        assertThat(((EsQueryExec) ((FilterExec) planned).child()).query(), instanceOf(NestedQueryBuilder.class));
    }

    public void testANegatedPredicateWithAnApproximateConjunctIsNotPushed() {
        NestedPredicate predicate = analyzedPredicate(
            "FROM ne_price | WHERE NESTED_ANY(" + EQUALS_A + " AND " + MV_IN_RANGE + ") | LIMIT 10"
        );

        assertThat(PushNestedPredicateToSource.push(predicate, true, CHILDREN, stats(queryableAsRead(predicate))), is(nullValue()));
    }

    public void testApplyingTheRuleToItsOwnOutputChangesNothing() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND " + UNTRANSLATABLE);
        LocalPhysicalOptimizerContext context = context(queryableAsRead(predicate));
        PhysicalPlan once = new PushNestedPredicateToSource().apply(new FilterExec(Source.EMPTY, scan(), predicate), context);

        assertThat(new PushNestedPredicateToSource().apply(once, context), equalTo(once));
    }

    public void testATrueConjunctBesideATranslatableOneTranslatesToTheNestedQueryOfTheTranslatableOne() {
        NestedPredicate predicate = predicate(EQUALS_A + " AND true");

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            stats(queryableAsRead(predicate))
        );

        assertThat(translation.exact(), is(true));
        assertIsTheNestedQueryForSkuA(translation.query());
    }

    public void testATrueConjunctBesideAnUntranslatableOneDoesNotTranslate() {
        NestedPredicate predicate = predicate("true AND " + UNTRANSLATABLE);

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, stats(queryableAsRead(predicate))), is(nullValue()));
    }

    public void testAMatchOnAKeywordChildTranslatesToAnExactNestedMatchQuery() {
        NestedPredicate predicate = predicate("MATCH(items.sku, \"a\")");

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            statsSearchable(Map.of("items.sku", DataType.KEYWORD))
        );

        assertThat(translation.exact(), is(true));
        assertThat(childQuery(translation.query()), equalTo(QueryBuilders.matchQuery("items.sku", "a").lenient(true)));
    }

    public void testAMatchOnATextChildTranslatesWithoutDocValuesWhenTheShardsSearchIt() {
        NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a b\")) | LIMIT 10");

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            statsSearchable(Map.of("items.note", DataType.TEXT))
        );

        assertThat(translation.exact(), is(true));
        assertThat(childQuery(translation.query()), equalTo(QueryBuilders.matchQuery("items.note", "a b").lenient(true)));
    }

    public void testAMatchPhraseAndAMatchOperatorOnATextChildTranslate() {
        for (String body : List.of("MATCH_PHRASE(items.note, \"a b\")", "items.note : \"a\"")) {
            NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(" + body + ") | LIMIT 10");

            PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
                predicate,
                CHILDREN,
                statsSearchable(Map.of("items.note", DataType.TEXT))
            );

            assertThat(body, translation.exact(), is(true));
        }
    }

    public void testAMatchOnAChildTheShardsCannotSearchDoesNotTranslate() {
        NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\")) | LIMIT 10");

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, statsSearchable(Map.of())), is(nullValue()));
    }

    public void testAMatchChildIsNotCheckedForDocValues() {
        NestedPredicate predicate = analyzedPredicate("FROM ne_text | WHERE NESTED_ANY(MATCH(items.note, \"a\")) | LIMIT 10");
        SearchStats noDocValues = new SearchStats.UnsupportedSearchStats() {
            @Override
            public boolean nestedQueriesAllowed() {
                return true;
            }

            @Override
            public boolean nestedFieldIsQueryable(FieldAttribute.FieldName field, DataType type) {
                throw new AssertionError("a full-text search of [" + field.string() + "] does not compare values as read");
            }

            @Override
            public boolean nestedFieldIsSearchableAs(FieldAttribute.FieldName field, DataType type) {
                return true;
            }
        };

        assertThat(PushNestedPredicateToSource.translate(predicate, CHILDREN, noDocValues), is(notNullValue()));
    }

    public void testAMatchBesideAnUntranslatableConjunctIsPushedAsASupersetAndRechecked() {
        NestedPredicate predicate = predicate("MATCH(items.sku, \"a\") AND " + UNTRANSLATABLE);
        Map<String, DataType> searchable = Map.of("items.sku", DataType.KEYWORD);

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            statsSearchable(searchable)
        );

        assertThat(translation.exact(), is(false));
        assertThat(childQuery(translation.query()), equalTo(QueryBuilders.matchQuery("items.sku", "a").lenient(true)));
    }

    public void testAMatchBesideAConjunctOverTheSameChildChecksTheChildForDocValuesToo() {
        NestedPredicate predicate = predicate("MATCH(items.sku, \"a\") AND items.sku == \"a\"");

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            statsSearchable(Map.of("items.sku", DataType.KEYWORD), Map.of())
        );

        assertThat(childQuery(translation.query()), equalTo(QueryBuilders.matchQuery("items.sku", "a").lenient(true)));
        assertThat(translation.exact(), is(false));
    }

    public void testANegatedMatchIsPushedAsAMustNotInsideTheNestedQuery() {
        NestedPredicate predicate = predicate("NOT MATCH(items.sku, \"a\")");

        PushNestedPredicateToSource.Translation translation = PushNestedPredicateToSource.translate(
            predicate,
            CHILDREN,
            statsSearchable(Map.of("items.sku", DataType.KEYWORD))
        );

        assertThat(translation.exact(), is(true));
        BoolQueryBuilder negated = (BoolQueryBuilder) ((NestedQueryBuilder) translation.query()).query();
        assertThat(negated.mustNot(), hasSize(1));
    }

    public void testTheRuleLeavesNoFilterForAnExactMatchAndNestsItInTheScan() {
        NestedPredicate predicate = predicate("MATCH(items.sku, \"a\")");
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), predicate);

        PhysicalPlan planned = new PushNestedPredicateToSource().apply(
            filter,
            context(statsSearchable(Map.of("items.sku", DataType.KEYWORD)))
        );

        assertThat(planned, instanceOf(EsQueryExec.class));
        assertThat(((EsQueryExec) planned).query(), instanceOf(NestedQueryBuilder.class));
    }

    public void testTheRuleKeepsTheFilterOfAMatchTheShardsCannotSearch() {
        NestedPredicate predicate = predicate("MATCH(items.sku, \"a\")");
        FilterExec filter = new FilterExec(Source.EMPTY, scan(), predicate);

        assertThat(new PushNestedPredicateToSource().apply(filter, context(statsSearchable(Map.of()))), equalTo(filter));
    }

    public void testEvalOfAMatchIsEvaluatedByLucene() {
        for (String body : List.of("MATCH(items.sku, \"a\")", "NOT MATCH(items.sku, \"a\")")) {
            NestedPredicate predicate = predicate(body);
            PhysicalPlan planned = new EvaluateNestedPredicateInLucene().apply(
                eval(predicate),
                context(statsSearchable(Map.of("items.sku", DataType.KEYWORD)))
            );

            assertThat(body, only(planned).queryBuilder(), is(notNullValue()));
        }
    }

    public void testEvalOfAMatchBesideAConjunctThatCanBeNullIsEvaluatedByReadingTheChildren() {
        NestedPredicate predicate = predicate("MATCH(items.sku, \"a\") AND items.qty > 1");
        EvalExec eval = eval(predicate);
        Map<String, DataType> searchable = Map.of("items.sku", DataType.KEYWORD, "items.qty", DataType.LONG);

        assertThat(new EvaluateNestedPredicateInLucene().apply(eval, context(statsSearchable(searchable))), equalTo(eval));
    }

    public void testANegatedMatchIsPushedAsMustNotExactly() {
        PushNestedPredicateToSource.Pushed pushed = PushNestedPredicateToSource.push(
            predicate("MATCH(items.sku, \"a\")"),
            true,
            CHILDREN,
            statsSearchable(Map.of("items.sku", DataType.KEYWORD))
        );

        assertThat(pushed.exact(), is(true));
    }

    private static List<String> childClauseFields(QueryBuilder query) {
        assertThat(query, instanceOf(NestedQueryBuilder.class));
        NestedQueryBuilder nested = (NestedQueryBuilder) query;
        assertThat(nested.path(), equalTo("items"));
        List<QueryBuilder> clauses = new ArrayList<>();
        if (nested.query() instanceof BoolQueryBuilder bool) {
            clauses.addAll(bool.must());
            clauses.addAll(bool.filter());
            assertThat(bool.mustNot(), is(empty()));
            assertThat(bool.should(), is(empty()));
        } else {
            clauses.add(nested.query());
        }
        List<String> fields = new ArrayList<>();
        for (QueryBuilder clause : clauses) {
            if (clause instanceof SingleValueQuery.Builder single) {
                fields.add(single.field());
            } else {
                assertThat(clause, instanceOf(RangeQueryBuilder.class));
                fields.add(((RangeQueryBuilder) clause).fieldName());
            }
        }
        return fields;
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
        Map<String, DataType> queryable = queryableAsRead(predicate);
        return stats(queryable, true, queryable.keySet());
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

    /** {@link SearchStats} where the shards can search the given child fields, and compare the given ones as read. */
    private static SearchStats statsSearchable(Map<String, DataType> searchable) {
        return statsSearchable(searchable, Map.of());
    }

    private static SearchStats statsSearchable(Map<String, DataType> searchable, Map<String, DataType> queryable) {
        return new SearchStats.UnsupportedSearchStats() {
            @Override
            public boolean nestedQueriesAllowed() {
                return true;
            }

            @Override
            public boolean nestedFieldIsQueryable(FieldAttribute.FieldName field, DataType type) {
                return queryable.get(field.string()) == type;
            }

            @Override
            public boolean nestedFieldIsSearchableAs(FieldAttribute.FieldName field, DataType type) {
                return searchable.get(field.string()) == type;
            }
        };
    }

    private static QueryBuilder childQuery(QueryBuilder query) {
        assertThat(query, instanceOf(NestedQueryBuilder.class));
        NestedQueryBuilder nested = (NestedQueryBuilder) query;
        assertThat(nested.path(), equalTo("items"));
        assertThat(nested.scoreMode(), equalTo(ScoreMode.None));
        assertThat(nested.ignoreUnmapped(), is(true));
        return nested.query();
    }

    private static Map<String, DataType> queryableAsRead(NestedPredicate predicate) {
        Map<String, DataType> queryable = new HashMap<>();
        for (int i = 0; i < predicate.inputs().size(); i++) {
            queryable.put(predicate.path() + "." + predicate.relativePaths().get(i), predicate.inputs().get(i).dataType());
        }
        return queryable;
    }

    private static NestedPredicate predicate(String body) {
        return analyzedPredicate("FROM ne | WHERE NESTED_ANY(" + body + ") | LIMIT 10");
    }
}
