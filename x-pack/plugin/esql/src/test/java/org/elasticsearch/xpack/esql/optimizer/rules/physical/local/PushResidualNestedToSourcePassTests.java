/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.util.TestUtils;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.Predicates;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.session.Configuration;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicateSerializationTests.analyzedPredicate;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;

/**
 * With the {@code source_pass} pragma a {@code NESTED_ANY} the plan still evaluates moves into the source, which reads the children of
 * each parent in the same pass as the parents. The exact conjuncts of its predicate become a Lucene query over the child documents.
 */
public class PushResidualNestedToSourcePassTests extends ESTestCase {
    private static final String MIXED = "items.sku == \"a\" AND items.qty * 2 > 4";
    private static final String UNTRANSLATABLE = "items.qty + 1 > 2";

    public void testAnUntranslatablePredicateMovesIntoTheSource() {
        NestedPredicate predicate = predicate(UNTRANSLATABLE);

        EsQueryExec source = movedInto(filter(predicate), true, stats(queryableAsRead(predicate)));

        assertThat(source.residualFilter(), equalTo(predicate));
        assertThat(((NestedPredicate) source.residualFilter()).childFilter(), is(nullValue()));
    }

    public void testTheExactConjunctOfAMixedPredicateBecomesAChildFilter() {
        NestedPredicate predicate = predicate(MIXED);

        EsQueryExec source = movedInto(filter(predicate), true, stats(queryableAsRead(predicate)));

        NestedPredicate moved = (NestedPredicate) source.residualFilter();
        assertThat(moved.childFilter(), notNullValue());
        assertThat(moved.childFilter().toString(), org.hamcrest.Matchers.containsString("items.sku"));
        assertThat(moved.body().toString(), is("items.qty * 2 > 4"));
        assertThat(moved.fieldNames(), equalTo(List.of("items.qty")));
    }

    public void testTheChildFilterIsLeftOutWhenTheShardsRefuseExpensiveQueries() {
        NestedPredicate predicate = predicate(MIXED);

        EsQueryExec source = movedInto(filter(predicate), true, stats(queryableAsRead(predicate), false));

        assertThat(source.residualFilter(), equalTo(predicate));
    }

    public void testTheChildFilterIsLeftOutWhenTheShardsCannotQueryTheChild() {
        NestedPredicate predicate = predicate(MIXED);

        EsQueryExec source = movedInto(filter(predicate), true, stats(Map.of()));

        assertThat(source.residualFilter(), equalTo(predicate));
    }

    public void testANegatedPredicateMovesIntoTheSourceWithItsWholeBody() {
        NestedPredicate predicate = predicate(MIXED);
        Not negated = new Not(Source.EMPTY, predicate);

        EsQueryExec source = movedInto(filter(negated), true, stats(queryableAsRead(predicate)));

        assertThat(source.residualFilter(), equalTo(negated));
        assertThat(((NestedPredicate) ((Not) source.residualFilter()).field()).childFilter(), is(nullValue()));
    }

    public void testANegatedPredicateBesideAPositiveOneKeepsOnlyThePositiveChildFilter() {
        NestedPredicate positive = predicate(MIXED);
        NestedPredicate negated = predicate(MIXED);

        EsQueryExec source = movedInto(
            filter(Predicates.combineAnd(List.of(positive, new Not(Source.EMPTY, negated)))),
            true,
            stats(queryableAsRead(positive))
        );

        List<Expression> conjuncts = Predicates.splitAnd(source.residualFilter());
        assertThat(((NestedPredicate) conjuncts.get(0)).childFilter(), notNullValue());
        assertThat(conjuncts.get(1), equalTo(new Not(Source.EMPTY, negated)));
    }

    public void testAParentConjunctMovesBesideThePredicate() {
        NestedPredicate predicate = predicate(UNTRANSLATABLE);
        Expression parent = new GreaterThan(Source.EMPTY, parentField(), Literal.integer(Source.EMPTY, 1));

        EsQueryExec source = movedInto(filter(Predicates.combineAnd(List.of(parent, predicate))), true, stats(queryableAsRead(predicate)));

        assertThat(Predicates.splitAnd(source.residualFilter()), equalTo(List.of(parent, predicate)));
    }

    public void testWithoutThePragmaTheFilterStaysInThePlan() {
        NestedPredicate predicate = predicate(UNTRANSLATABLE);

        PhysicalPlan planned = apply(filter(predicate), false, stats(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(FilterExec.class));
    }

    public void testAPredicateInsideADisjunctionStaysInThePlan() {
        NestedPredicate predicate = predicate(UNTRANSLATABLE);
        Expression disjunction = new Or(
            Source.EMPTY,
            predicate,
            new GreaterThan(Source.EMPTY, parentField(), Literal.integer(Source.EMPTY, 1))
        );

        PhysicalPlan planned = apply(filter(disjunction), true, stats(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(FilterExec.class));
    }

    public void testAPredicateLuceneAlreadyEvaluatesStaysInThePlan() {
        NestedPredicate predicate = predicate(UNTRANSLATABLE).withQueryBuilder(QueryBuilders.matchAllQuery());

        PhysicalPlan planned = apply(filter(predicate), true, stats(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(FilterExec.class));
    }

    public void testAConjunctThatIsNotANestedPredicateOrItsNegationStaysInThePlan() {
        NestedPredicate predicate = predicate(UNTRANSLATABLE);
        Expression notOfDisjunction = new Not(
            Source.EMPTY,
            new Or(Source.EMPTY, predicate, new GreaterThan(Source.EMPTY, parentField(), Literal.integer(Source.EMPTY, 1)))
        );

        PhysicalPlan planned = apply(filter(notOfDisjunction), true, stats(queryableAsRead(predicate)));

        assertThat(planned, instanceOf(FilterExec.class));
    }

    public void testAPredicateOverAChildTypeTheSourceDoesNotLoadStaysInThePlan() {
        NestedPredicate predicate = analyzedPredicate("FROM ne | WHERE NESTED_ANY(items.sku == \"a\") | LIMIT 10");
        NestedPredicate geo = new NestedPredicate(
            predicate.source(),
            predicate.path(),
            predicate.body(),
            predicate.inputs().stream().map(input -> input.withDataType(DataType.GEO_POINT)).toList(),
            predicate.relativePaths(),
            null,
            predicate.configuration()
        );

        PhysicalPlan planned = apply(filter(geo), true, stats(Map.of()));

        assertThat(planned, instanceOf(FilterExec.class));
    }

    private static EsQueryExec movedInto(FilterExec filter, boolean pragma, SearchStats stats) {
        PhysicalPlan planned = apply(filter, pragma, stats);
        assertThat(planned, instanceOf(EsQueryExec.class));
        return (EsQueryExec) planned;
    }

    private static PhysicalPlan apply(FilterExec filter, boolean pragma, SearchStats stats) {
        Configuration configuration = EsqlTestUtils.configuration(new QueryPragmas(Settings.builder().put("source_pass", pragma).build()));
        return new PushResidualToSourcePass().apply(
            filter,
            new LocalPhysicalOptimizerContext(PlannerSettings.DEFAULTS, new EsqlFlags(true), configuration, FoldContext.small(), stats)
        );
    }

    private static FilterExec filter(Expression condition) {
        EsQueryExec source = new EsQueryExec(
            Source.EMPTY,
            "ne",
            IndexMode.STANDARD,
            List.of(parentField()),
            null,
            null,
            null,
            List.of(new EsQueryExec.QueryBuilderAndTags(null, List.of()))
        );
        return new FilterExec(Source.EMPTY, source, condition);
    }

    private static FieldAttribute parentField() {
        return TestUtils.getFieldAttribute("id", DataType.INTEGER);
    }

    private static NestedPredicate predicate(String body) {
        return analyzedPredicate("FROM ne | WHERE NESTED_ANY(" + body + ") | LIMIT 10");
    }

    /**
     * {@link SearchStats} that a real shard answers from its mappings, which this test does not need: only whether nested queries
     * are allowed and whether a child field is queryable as a given type.
     */
    private static SearchStats stats(Map<String, DataType> queryable) {
        return stats(queryable, true);
    }

    private static SearchStats stats(Map<String, DataType> queryable, boolean nestedQueriesAllowed) {
        return new SearchStats.UnsupportedSearchStats() {
            @Override
            public boolean nestedQueriesAllowed() {
                return nestedQueriesAllowed;
            }

            @Override
            public boolean nestedFieldIsQueryable(FieldAttribute.FieldName field, DataType type) {
                return queryable.get(field.string()) == type;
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
}
