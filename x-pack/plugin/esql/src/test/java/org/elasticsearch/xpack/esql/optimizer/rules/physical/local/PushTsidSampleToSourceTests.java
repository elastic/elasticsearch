/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.optimizer.rules.physical.local;

import org.elasticsearch.index.IndexMode;
import org.elasticsearch.index.query.QueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FoldContext;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.MetadataAttribute;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.approximate.TsidHash;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.optimizer.LocalPhysicalOptimizerContext;
import org.elasticsearch.xpack.esql.plan.physical.EsQueryExec;
import org.elasticsearch.xpack.esql.plan.physical.FilterExec;
import org.elasticsearch.xpack.esql.plan.physical.PhysicalPlan;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.querydsl.query.TsidSampleQueryBuilder;
import org.elasticsearch.xpack.esql.stats.SearchStats;

import java.util.List;

import static org.elasticsearch.index.query.QueryBuilders.boolQuery;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.as;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests that {@code TSID_HASH(_tsid, seed) < probability}, which samples whole time series in query approximation, is pushed
 * down to Lucene as a {@link TsidSampleQueryBuilder}.
 */
public class PushTsidSampleToSourceTests extends ESTestCase {

    public void testPushesTsidSample() {
        double probability = randomDouble();
        long seed = randomLong();
        FilterExec filter = new FilterExec(Source.EMPTY, esQuery(null), tsidSample(seed, probability));

        PhysicalPlan plan = applyRule(filter);

        EsQueryExec queryExec = as(plan, EsQueryExec.class);
        assertThat(queryExec.query(), equalTo(new TsidSampleQueryBuilder(probability, seed)));
    }

    public void testCombinesWithQueryAndKeepsOtherConditions() {
        double probability = randomDouble();
        long seed = randomLong();
        QueryBuilder existingQuery = QueryBuilders.termQuery("host", "a");
        Expression otherCondition = new GreaterThan(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, null, "x", DataType.DOUBLE),
            Literal.fromDouble(Source.EMPTY, 1.0)
        );
        FilterExec filter = new FilterExec(
            Source.EMPTY,
            esQuery(existingQuery),
            new And(Source.EMPTY, tsidSample(seed, probability), otherCondition)
        );

        PhysicalPlan plan = applyRule(filter);

        FilterExec remainingFilter = as(plan, FilterExec.class);
        assertThat(remainingFilter.condition(), equalTo(otherCondition));
        EsQueryExec queryExec = as(remainingFilter.child(), EsQueryExec.class);
        assertThat(queryExec.query(), equalTo(boolQuery().filter(existingQuery).filter(new TsidSampleQueryBuilder(probability, seed))));
    }

    private static PhysicalPlan applyRule(FilterExec filter) {
        LocalPhysicalOptimizerContext context = new LocalPhysicalOptimizerContext(
            PlannerSettings.DEFAULTS,
            new EsqlFlags(true),
            TEST_CFG,
            FoldContext.small(),
            SearchStats.EMPTY
        );
        return new PushTsidSampleToSource().rule(filter, context);
    }

    private static EsQueryExec esQuery(QueryBuilder query) {
        List<EsQueryExec.QueryBuilderAndTags> queries = query == null
            ? List.of()
            : List.of(new EsQueryExec.QueryBuilderAndTags(query, List.of()));
        return new EsQueryExec(Source.EMPTY, "test", IndexMode.TIME_SERIES, List.of(), null, null, null, queries);
    }

    private static Expression tsidSample(long seed, double probability) {
        return new LessThan(
            Source.EMPTY,
            new TsidHash(Source.EMPTY, tsid(), Literal.fromLong(Source.EMPTY, seed)),
            Literal.fromDouble(Source.EMPTY, probability)
        );
    }

    private static MetadataAttribute tsid() {
        return new MetadataAttribute(Source.EMPTY, MetadataAttribute.TSID_FIELD, DataType.TSID_DATA_TYPE, false);
    }
}
