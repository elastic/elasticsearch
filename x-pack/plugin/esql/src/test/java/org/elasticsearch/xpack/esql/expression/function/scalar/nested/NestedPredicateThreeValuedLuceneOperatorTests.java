/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.expression.function.scalar.nested;

import org.apache.lucene.search.join.ScoreMode;
import org.elasticsearch.index.query.NestedQueryBuilder;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;

import java.util.List;

/**
 * Evaluates {@code items.score > THRESHOLD} through two nested queries, one for a {@code true} child and one for a child without a
 * score, with the same results as reading the children. The body is never {@code true} for any child, so only the queries can
 * produce a {@code true} parent, and a parent with no {@code true} child is {@code null} only through the second query.
 */
public class NestedPredicateThreeValuedLuceneOperatorTests extends NestedPredicateThreeValuedOperatorTests {
    @Override
    NestedPredicate predicate() {
        NestedQueryBuilder matching = new NestedQueryBuilder("items", QueryBuilders.rangeQuery("items.score").gt(THRESHOLD), ScoreMode.None)
            .ignoreUnmapped(true);
        NestedQueryBuilder unknown = new NestedQueryBuilder(
            "items",
            QueryBuilders.boolQuery().mustNot(QueryBuilders.existsQuery("items.score")),
            ScoreMode.None
        ).ignoreUnmapped(true);
        return new NestedPredicate(
            Source.EMPTY,
            "items",
            new GreaterThan(Source.EMPTY, SCORE, new Literal(Source.EMPTY, Long.MAX_VALUE, DataType.LONG)),
            List.of(SCORE),
            List.of("score"),
            matching,
            unknown,
            EsqlTestUtils.TEST_CFG
        );
    }
}
