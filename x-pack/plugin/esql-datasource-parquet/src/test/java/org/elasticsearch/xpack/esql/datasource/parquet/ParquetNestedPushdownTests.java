/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.core.type.MultiTypeEsField;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.PushdownResult;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;

import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.nullValue;

/**
 * What the Parquet pushdown does with a {@code NESTED_ANY}: it takes the ones its translation answers exactly, carries them in
 * the pushed filter with the element fields they read, and leaves everything else to the caller to refuse.
 */
public class ParquetNestedPushdownTests extends ESTestCase {

    private final ParquetFilterPushdownSupport pushdown = new ParquetFilterPushdownSupport();
    private final Attribute type = new ReferenceAttribute(Source.EMPTY, "answers.type", DataType.KEYWORD);
    private final Attribute ttl = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
    private final Attribute code = new ReferenceAttribute(Source.EMPTY, "answers.meta.code", DataType.KEYWORD);
    private final Attribute question = new ReferenceAttribute(Source.EMPTY, "question", DataType.KEYWORD);
    private final Attribute hits = new ReferenceAttribute(Source.EMPTY, "answers.hits", DataType.INTEGER);

    public void testExactPredicateIsTakenWithTheFieldsItReads() {
        NestedPredicate predicate = predicate(startsWithC(), type, ttl);

        PushdownResult result = pushdown.pushFilters(List.of(predicate));

        ParquetPushedExpressions filter = filterOf(result);
        assertThat(filter.expressions(), empty());
        assertThat(filter.nestedQueries(), hasSize(1));
        ParquetNestedQuery query = filter.nestedQueries().getFirst();
        assertThat(query.path(), equalTo("answers"));
        assertThat(query.negated(), equalTo(false));
        assertThat(query.conjuncts(), equalTo(List.of(startsWithC())));
        assertThat(query.fields().stream().map(ParquetNestedQuery.Field::path).toList(), equalTo(List.of("type")));
        // The predicate stays out of the pushed expressions: those are re-translated per file and carry no element fields.
        assertThat(result.pushedExpressions(), empty());
        assertThat(result.remainder(), empty());
    }

    public void testNegatedExactPredicateIsTaken() {
        PushdownResult result = pushdown.pushFilters(List.of(new Not(Source.EMPTY, predicate(Literal.TRUE))));

        assertThat(filterOf(result).nestedQueries().getFirst().negated(), equalTo(true));
        assertThat(result.remainder(), empty());
    }

    /** One conjunct the source answers exactly and one it only rechecks make the whole predicate a recheck. */
    public void testMixedConjunctsAreARecheckAndAreLeftToTheCaller() {
        Expression predicate = predicate(new And(Source.EMPTY, startsWithC(), isShort()), type, ttl);
        assertThat(pushdown.canPush(predicate), equalTo(Pushability.RECHECK));

        PushdownResult result = pushdown.pushFilters(List.of(predicate));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(predicate)));
    }

    /** A body holding another {@code NESTED_ANY} is not translated: the reader has no elements for the inner one. */
    public void testPredicateInsideAPredicateIsNotTranslated() {
        Expression inner = predicate(startsWithC(), type);
        Expression outer = predicate(new And(Source.EMPTY, startsWithC(), inner), type);

        assertThat(pushdown.canPush(outer), equalTo(Pushability.NO));
        assertThat(pushdown.pushFilters(List.of(outer)).remainder(), equalTo(List.of(outer)));
    }

    public void testRecheckedPredicateIsLeftToTheCaller() {
        Expression predicate = predicate(isCname(), type);
        assertThat(pushdown.canPush(predicate), equalTo(Pushability.RECHECK));

        PushdownResult result = pushdown.pushFilters(List.of(predicate));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(predicate)));
    }

    public void testRefusedPredicateIsLeftToTheCaller() {
        Expression predicate = predicate(new Equals(Source.EMPTY, type, question, null), type);
        assertThat(pushdown.canPush(predicate), equalTo(Pushability.NO));

        PushdownResult result = pushdown.pushFilters(List.of(predicate));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(predicate)));
    }

    public void testNegatedPredicateOverANullableBodyIsARecheck() {
        Expression negated = new Not(Source.EMPTY, predicate(startsWithC(), type));
        assertThat(pushdown.canPush(negated), equalTo(Pushability.RECHECK));

        PushdownResult result = pushdown.pushFilters(List.of(negated));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(negated)));
    }

    public void testConjunctReadingAColumnOutsideTheElementIsLeftOut() {
        Expression body = new And(Source.EMPTY, startsWithC(), new StartsWith(Source.EMPTY, question, keyword("q")));
        Expression predicate = predicate(body, type);
        assertThat(pushdown.canPush(predicate), equalTo(Pushability.RECHECK));

        PushdownResult result = pushdown.pushFilters(List.of(predicate));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(predicate)));
    }

    public void testNegatedPredicateWithAConjunctLeftOutIsRefused() {
        Expression body = new And(Source.EMPTY, startsWithC(), new StartsWith(Source.EMPTY, question, keyword("q")));
        Expression negated = new Not(Source.EMPTY, predicate(body, type));
        assertThat(pushdown.canPush(negated), equalTo(Pushability.NO));

        PushdownResult result = pushdown.pushFilters(List.of(negated));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(negated)));
    }

    /** Only a bare or singly negated predicate is translated; a double negation is neither, so the caller refuses it. */
    public void testDoubleNegationIsNotTranslated() {
        Expression doubleNegated = new Not(Source.EMPTY, new Not(Source.EMPTY, predicate(startsWithC(), type)));

        assertThat(pushdown.canPush(doubleNegated), equalTo(Pushability.NO));
        PushdownResult result = pushdown.pushFilters(List.of(doubleNegated));
        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(doubleNegated)));
    }

    public void testCanPushAnswersTheTranslation() {
        assertThat(pushdown.canPush(predicate(startsWithC(), type)), equalTo(Pushability.YES));
        assertThat(pushdown.canPush(new Not(Source.EMPTY, predicate(isCname(), type))), equalTo(Pushability.NO));
    }

    public void testPredicateBesideAnOrdinaryConjunct() {
        NestedPredicate predicate = predicate(startsWithC(), type);
        Expression ordinary = new LessThan(Source.EMPTY, question, keyword("q"), null);

        PushdownResult result = pushdown.pushFilters(List.of(predicate, ordinary));

        ParquetPushedExpressions filter = filterOf(result);
        assertThat(filter.nestedQueries(), hasSize(1));
        assertThat(filter.expressions(), equalTo(List.of(ordinary)));
        assertThat(result.pushedExpressions(), equalTo(List.of(ordinary)));
        // An ordinary comparison is a recheck, so it stays in the FilterExec while the nested predicate does not.
        assertThat(result.remainder(), equalTo(List.of(ordinary)));
    }

    public void testTakenConjunctsAndFieldsKeepTheirOrder() {
        NestedPredicate predicate = predicate(new And(Source.EMPTY, startsWithC(), codeStartsWithA()), type, code);

        ParquetNestedQuery query = filterOf(pushdown.pushFilters(List.of(predicate))).nestedQueries().getFirst();

        assertThat(query.conjuncts(), equalTo(List.of(startsWithC(), codeStartsWithA())));
        assertThat(query.fields().stream().map(ParquetNestedQuery.Field::attribute).toList(), equalTo(List.of(type, code)));
    }

    /** A body that is {@code TRUE} for every element reads no field, so the reader has nothing to decode for it. */
    public void testATrueBodyTakesNoConjunctAndNoField() {
        ParquetNestedQuery query = filterOf(pushdown.pushFilters(List.of(predicate(Literal.TRUE)))).nestedQueries().getFirst();

        assertThat(query.conjuncts(), empty());
        assertThat(query.fields(), empty());
    }

    /** The guard in the planner counts what reached the source, so two taken predicates have to be two queries, in order. */
    public void testTwoPredicatesAreBothCountedAndKeptInOrder() {
        PushdownResult result = pushdown.pushFilters(List.of(predicate(startsWithC(), type), predicate(codeStartsWithA(), code)));

        ParquetPushedExpressions filter = filterOf(result);
        assertThat(filter.nestedPredicateCount(), equalTo(2));
        assertThat(
            filter.nestedQueries().stream().flatMap(query -> query.fields().stream()).map(ParquetNestedQuery.Field::attribute).toList(),
            equalTo(List.of(type, code))
        );
    }

    /**
     * An {@code OR} is one conjunct of the body, but no {@code OR} is fully evaluable by the reader, so the translation is a
     * recheck and the caller refuses it. The same holds for {@code p1 OR p2 AND p3}, which parses as one {@code OR}.
     */
    public void testAnOrInTheBodyIsARecheck() {
        Expression body = new Or(Source.EMPTY, startsWithC(), codeStartsWithA());
        Expression predicate = predicate(body, type, code);
        assertThat(pushdown.canPush(predicate), equalTo(Pushability.RECHECK));

        PushdownResult result = pushdown.pushFilters(List.of(predicate));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(predicate)));
    }

    /** A predicate under an {@code OR} is no translation target, and the ordinary path cannot convert it, so nothing is taken. */
    public void testPredicateUnderAnOrIsLeftToTheCaller() {
        Expression or = new Or(Source.EMPTY, predicate(startsWithC(), type), new Equals(Source.EMPTY, question, keyword("q"), null));
        assertThat(pushdown.canPush(or), equalTo(Pushability.NO));

        PushdownResult result = pushdown.pushFilters(List.of(or));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(or)));
    }

    /** An element field of two types reads through a conversion the reader has no bound for, so its conjunct is left out. */
    public void testConjunctOverAUnionTypedElementFieldIsLeftOut() {
        Attribute union = new FieldAttribute(
            Source.EMPTY,
            "answers.type",
            new MultiTypeEsField("answers.type", DataType.KEYWORD, false, Map.of(), EsField.TimeSeriesFieldType.NONE, null)
        );
        Expression predicate = predicate(new StartsWith(Source.EMPTY, union, keyword("C")), union);

        assertThat(pushdown.canPush(predicate), equalTo(Pushability.NO));
        PushdownResult result = pushdown.pushFilters(List.of(predicate));
        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(predicate)));
    }

    /**
     * Only the LIKE family is fully evaluable, so a comparison body is a recheck however well its literal converts. It is the
     * reason no taken conjunct carries a rewritten literal yet.
     */
    public void testAComparisonInTheBodyIsARecheck() {
        Expression body = new LessThanOrEqual(Source.EMPTY, hits, new Literal(Source.EMPTY, 3_000_000_000L, DataType.LONG), null);
        Expression predicate = predicate(body, hits);
        assertThat(pushdown.canPush(predicate), equalTo(Pushability.RECHECK));

        PushdownResult result = pushdown.pushFilters(List.of(predicate));

        assertThat(result.pushedFilter(), nullValue());
        assertThat(result.remainder(), equalTo(List.of(predicate)));
    }

    private static ParquetPushedExpressions filterOf(PushdownResult result) {
        assertThat(result.pushedFilter(), instanceOf(ParquetPushedExpressions.class));
        return (ParquetPushedExpressions) result.pushedFilter();
    }

    private Expression startsWithC() {
        return new StartsWith(Source.EMPTY, type, keyword("C"));
    }

    private Expression isCname() {
        return new Equals(Source.EMPTY, type, keyword("CNAME"), null);
    }

    private Expression codeStartsWithA() {
        return new StartsWith(Source.EMPTY, code, keyword("A"));
    }

    private Expression isShort() {
        return new LessThan(Source.EMPTY, ttl, new Literal(Source.EMPTY, 60L, DataType.LONG), null);
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static NestedPredicate predicate(Expression body, Attribute... inputs) {
        List<String> relative = List.of(inputs).stream().map(input -> input.name().substring("answers.".length())).toList();
        return new NestedPredicate(Source.EMPTY, "answers", body, List.of(inputs), relative, null, TEST_CFG);
    }

}
