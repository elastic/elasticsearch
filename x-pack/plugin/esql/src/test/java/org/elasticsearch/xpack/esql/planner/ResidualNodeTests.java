/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.planner;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.optimizer.rules.physical.local.LucenePushdownPredicates;
import org.elasticsearch.xpack.esql.planner.ResidualNode.Evaluated;
import org.elasticsearch.xpack.esql.planner.ResidualNode.Native;

import java.util.Map;

import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.notNullValue;

public class ResidualNodeTests extends ESTestCase {
    private static final Source SRC = Source.EMPTY;
    private static final LucenePushdownPredicates PREDICATES = LucenePushdownPredicates.DEFAULT;

    private final FieldAttribute k = queryable("k", DataType.KEYWORD);
    private final FieldAttribute c = queryable("c", DataType.INTEGER);
    private final FieldAttribute a = queryable("a", DataType.INTEGER);
    private final FieldAttribute b = queryable("b", DataType.INTEGER);
    private final FieldAttribute opaque = new FieldAttribute(
        SRC,
        "opaque",
        new EsField("opaque", DataType.KEYWORD, Map.of(), false, EsField.TimeSeriesFieldType.NONE)
    );

    public void testAMixedOrHasANativeBranchAndAnEvaluatedOne() {
        Expression kIsX = keywordEquals(k, "x");
        Expression aGreaterThanB = new GreaterThan(SRC, a, b, null);

        ResidualNode node = ResidualNode.of(new Or(SRC, kIsX, aGreaterThanB), PREDICATES);

        ResidualNode.Disjunction or = as(node, ResidualNode.Disjunction.class);
        assertThat(or.branches(), hasSize(2));
        assertThat(as(or.branches().get(0), Native.class).expression(), equalTo(kIsX));
        assertThat(as(or.branches().get(0), Native.class).query(), notNullValue());
        assertThat(as(or.branches().get(1), Evaluated.class).expression(), equalTo(aGreaterThanB));
    }

    public void testAnOrOfEvaluatedBranchesStaysOneEvaluatedExpression() {
        Expression or = new Or(SRC, new GreaterThan(SRC, a, b, null), new GreaterThan(SRC, b, c, null));

        assertThat(as(ResidualNode.of(or, PREDICATES), Evaluated.class).expression(), equalTo(or));
    }

    public void testAnOrOfSeveralBranchesIsFlattened() {
        Expression or = new Or(SRC, new Or(SRC, keywordEquals(k, "x"), keywordEquals(k, "y")), new GreaterThan(SRC, a, b, null));

        ResidualNode.Disjunction node = as(ResidualNode.of(or, PREDICATES), ResidualNode.Disjunction.class);

        assertThat(node.branches(), hasSize(3));
        assertThat(node.branches().get(0), instanceOf(Native.class));
        assertThat(node.branches().get(1), instanceOf(Native.class));
        assertThat(node.branches().get(2), instanceOf(Evaluated.class));
    }

    public void testAnAndInsideAnOrSplitsItsNativeAndEvaluatedConjuncts() {
        Expression left = new And(SRC, keywordEquals(k, "x"), new GreaterThan(SRC, a, b, null));
        Expression right = new Equals(SRC, c, new Literal(SRC, 1, DataType.INTEGER), null);

        ResidualNode.Disjunction or = as(ResidualNode.of(new Or(SRC, left, right), PREDICATES), ResidualNode.Disjunction.class);

        ResidualNode.Conjunction and = as(or.branches().get(0), ResidualNode.Conjunction.class);
        assertThat(and.conjuncts(), hasSize(2));
        assertThat(and.conjuncts().get(0), instanceOf(Native.class));
        assertThat(and.conjuncts().get(1), instanceOf(Evaluated.class));
        assertThat(or.branches().get(1), instanceOf(Native.class));
    }

    public void testAConjunctThatIsNotAnOrIsNeverSplit() {
        Expression kIsX = keywordEquals(k, "x");

        assertThat(as(ResidualNode.of(kIsX, PREDICATES), Evaluated.class).expression(), equalTo(kIsX));
    }

    public void testANegatedOrStaysOneEvaluatedExpression() {
        Expression not = new Not(SRC, new Or(SRC, keywordEquals(k, "x"), new GreaterThan(SRC, a, b, null)));

        assertThat(as(ResidualNode.of(not, PREDICATES), Evaluated.class).expression(), equalTo(not));
    }

    public void testABranchOnAFieldLuceneCannotQueryIsEvaluated() {
        Expression or = new Or(SRC, keywordEquals(opaque, "x"), keywordEquals(k, "y"));

        ResidualNode.Disjunction node = as(ResidualNode.of(or, PREDICATES), ResidualNode.Disjunction.class);

        assertThat(node.branches().get(0), instanceOf(Evaluated.class));
        assertThat(node.branches().get(1), instanceOf(Native.class));
    }

    public void testAnOrWithNothingNativeToGainIsNotSplitEvenWhenItIsNested() {
        Expression inner = new Or(SRC, new GreaterThan(SRC, a, b, null), new GreaterThan(SRC, b, c, null));
        Expression or = new Or(SRC, inner, new GreaterThan(SRC, c, a, null));

        assertThat(ResidualNode.of(or, PREDICATES), instanceOf(Evaluated.class));
        assertThat(ResidualNode.of(or, PREDICATES).expression(), equalTo(or));
    }

    public void testTheBranchesKeepTheirOrder() {
        Expression x = keywordEquals(k, "x");
        Expression y = new GreaterThan(SRC, a, b, null);
        Expression z = keywordEquals(k, "z");

        ResidualNode.Disjunction node = as(ResidualNode.of(new Or(SRC, new Or(SRC, x, y), z), PREDICATES), ResidualNode.Disjunction.class);

        assertThat(node.branches().stream().map(ResidualNode::expression).toList(), contains(x, y, z));
    }

    private static <T> T as(ResidualNode node, Class<T> type) {
        assertThat(node, instanceOf(type));
        return type.cast(node);
    }

    private static FieldAttribute queryable(String name, DataType type) {
        return new FieldAttribute(SRC, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    private static Expression keywordEquals(FieldAttribute field, String value) {
        return new Equals(SRC, field, new Literal(SRC, new BytesRef(value), DataType.KEYWORD), null);
    }
}
