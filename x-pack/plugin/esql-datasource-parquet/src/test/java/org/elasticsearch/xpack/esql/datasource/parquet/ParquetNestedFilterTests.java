/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

public class ParquetNestedFilterTests extends ESTestCase {
    public void testPlainNegatedAndAliasedConjuncts() {
        NestedPredicate predicate = predicate(DataType.LONG);
        ParquetNestedFilter filter = new ParquetNestedFilter(
            List.of(
                predicate,
                new Not(Source.EMPTY, predicate),
                new Alias(Source.EMPTY, "a", predicate),
                new Alias(Source.EMPTY, "b", new Not(Source.EMPTY, predicate)),
                new Alias(Source.EMPTY, "c", new Alias(Source.EMPTY, "d", new Not(Source.EMPTY, predicate)))
            )
        );
        List<ParquetNestedFilter.Conjunct> conjuncts = filter.conjuncts();
        assertThat(conjuncts.stream().map(ParquetNestedFilter.Conjunct::negated).toList(), contains(false, true, false, true, true));
        assertThat(conjuncts.stream().map(ParquetNestedFilter.Conjunct::column).toList(), contains(null, null, "a", "b", "c"));
        assertThat(filter.columns(), contains("a", "b", "c"));
    }

    public void testIsEvaluableAcceptsSupportedLeafTypes() {
        for (DataType type : List.of(DataType.INTEGER, DataType.LONG, DataType.DOUBLE, DataType.KEYWORD, DataType.BOOLEAN)) {
            NestedPredicate predicate = predicate(type);
            assertTrue(type.toString(), ParquetNestedFilter.isEvaluable(predicate));
            assertTrue(type.toString(), ParquetNestedFilter.isEvaluable(new Not(Source.EMPTY, predicate)));
            assertTrue(type.toString(), ParquetNestedFilter.isEvaluable(new Alias(Source.EMPTY, "x", predicate)));
        }
    }

    public void testIsEvaluableRefusesOtherLeafTypes() {
        assertFalse(ParquetNestedFilter.isEvaluable(predicate(DataType.DATETIME)));
        assertFalse(ParquetNestedFilter.isEvaluable(predicate(DataType.UNSIGNED_LONG)));
    }

    public void testIsEvaluableRefusesReferencesToTheOuterRow() {
        Attribute ttl = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
        Attribute outer = new ReferenceAttribute(Source.EMPTY, "limit", DataType.LONG);
        NestedPredicate predicate = new NestedPredicate(
            Source.EMPTY,
            "answers",
            new LessThan(Source.EMPTY, ttl, outer, null),
            List.of(ttl),
            List.of("ttl"),
            null,
            TEST_CFG
        );
        assertFalse(ParquetNestedFilter.isEvaluable(predicate));
    }

    public void testIsEvaluableRefusesOtherExpressions() {
        Expression flat = new Equals(
            Source.EMPTY,
            new ReferenceAttribute(Source.EMPTY, "question", DataType.LONG),
            new Literal(Source.EMPTY, 1L, DataType.LONG),
            null
        );
        assertFalse(ParquetNestedFilter.isEvaluable(flat));
        assertFalse(ParquetNestedFilter.isEvaluable(new Not(Source.EMPTY, flat)));
        assertFalse(ParquetNestedFilter.isEvaluable(new Not(Source.EMPTY, new Not(Source.EMPTY, predicate(DataType.LONG)))));
    }

    public void testAConjunctThatIsNotANestedAnyIsRefused() {
        Expression flat = new Alias(
            Source.EMPTY,
            "x",
            new Equals(
                Source.EMPTY,
                new ReferenceAttribute(Source.EMPTY, "question", DataType.LONG),
                new Literal(Source.EMPTY, 1L, DataType.LONG),
                null
            )
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> new ParquetNestedFilter(List.of(flat)));
        assertThat(e.getMessage(), containsString("expected a NESTED_ANY"));
        assertThat(ParquetNestedFilter.isEvaluable(flat), equalTo(false));
    }

    private static NestedPredicate predicate(DataType type) {
        Attribute leaf = new ReferenceAttribute(Source.EMPTY, "answers.leaf", type);
        Expression body = new Equals(Source.EMPTY, leaf, new Literal(Source.EMPTY, null, type), null);
        return new NestedPredicate(Source.EMPTY, "answers", body, List.of(leaf), List.of("leaf"), null, TEST_CFG);
    }
}
