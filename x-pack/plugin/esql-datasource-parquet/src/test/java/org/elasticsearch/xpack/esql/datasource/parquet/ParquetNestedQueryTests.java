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
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.expression.function.scalar.math.Abs;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.DatasetNestedPredicates;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.EndsWith;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.In;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks how much of a {@code NESTED_ANY} {@link ParquetNestedQuery#translate} hands to the reader, which is only what pushdown of
 * ordinary columns converts, and which fields and conjuncts it keeps.
 */
public class ParquetNestedQueryTests extends ESTestCase {
    private final Attribute type = new ReferenceAttribute(Source.EMPTY, "answers.type", DataType.KEYWORD);
    private final Attribute ttl = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
    private final Attribute location = new ReferenceAttribute(Source.EMPTY, "answers.location", DataType.GEO_POINT);
    private final Attribute question = new ReferenceAttribute(Source.EMPTY, "question", DataType.KEYWORD);

    public void testConjunctsThatPushdownRunsExactlyAreTranslatedExactly() {
        DatasetNestedPredicate predicate = predicate(and(startsWithC(), endsWithName()), type);
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(Pushability.YES));
        ParquetNestedQuery filter = translation.filter();
        assertThat(filter.conjuncts(), equalTo(List.of(startsWithC(), endsWithName())));
        assertThat(filter.fields().stream().map(Attribute::name).toList(), equalTo(List.of("answers.type")));
        assertThat(filter.negated(), equalTo(false));
    }

    public void testConjunctsThatPushdownRechecksAreTranslatedAsARecheck() {
        DatasetNestedPredicate predicate = predicate(and(isCname(), isShort()), type, ttl);
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(Pushability.RECHECK));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(isCname(), isShort())));
        assertThat(translation.filter().fields().stream().map(Attribute::name).toList(), equalTo(List.of("answers.type", "answers.ttl")));
    }

    public void testConjunctOverAnUnsupportedFieldIsLeftToARecheck() {
        DatasetNestedPredicate predicate = predicate(and(startsWithC(), isLocated()), type, location);
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(Pushability.RECHECK));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(startsWithC())));
        assertThat(translation.filter().fields().stream().map(Attribute::name).toList(), equalTo(List.of("answers.type")));
    }

    public void testConjunctThatPushdownDoesNotConvertIsLeftToARecheck() {
        DatasetNestedPredicate predicate = predicate(and(startsWithC(), absoluteTtlIsLong()), type, ttl);
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(Pushability.RECHECK));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(startsWithC())));
        assertThat(translation.filter().fields().stream().map(Attribute::name).toList(), equalTo(List.of("answers.type")));
    }

    public void testConjunctOverAnOuterColumnIsLeftToARecheck() {
        Expression sameQuestion = new Equals(Source.EMPTY, question, keyword("r0"), null);
        DatasetNestedPredicate predicate = predicate(and(startsWithC(), sameQuestion), type);
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(Pushability.RECHECK));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(startsWithC())));
    }

    public void testNothingTheReaderCanRunIsNotTranslated() {
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate(isLocated(), location), false);
        assertThat(translation.pushability(), equalTo(Pushability.NO));
        assertThat(translation.filter(), nullValue());
        assertThat(ParquetNestedQuery.translate(predicate(absoluteTtlIsLong(), ttl), false).pushability(), equalTo(Pushability.NO));
    }

    public void testNegationIsTranslatedOnlyWhenTheTranslationIsExact() {
        ParquetNestedQuery.Translation exact = ParquetNestedQuery.translate(predicate(Literal.TRUE), true);
        assertThat(exact.pushability(), equalTo(Pushability.YES));
        assertThat(exact.filter().negated(), equalTo(true));
        ParquetNestedQuery.Translation recheck = ParquetNestedQuery.translate(predicate(isCname(), type), true);
        assertThat(recheck.pushability(), equalTo(Pushability.NO));
        assertThat(recheck.filter(), nullValue());
        ParquetNestedQuery.Translation partial = ParquetNestedQuery.translate(
            predicate(and(startsWithC(), isLocated()), type, location),
            true
        );
        assertThat(partial.pushability(), equalTo(Pushability.NO));
        assertThat(partial.filter(), nullValue());
    }

    public void testNegationOfABodyThatCanBeNullIsARecheck() {
        for (Expression body : List.of(startsWithC(), and(startsWithC(), endsWithName()), new Not(Source.EMPTY, startsWithC()))) {
            ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate(body, type), true);
            assertThat(body.toString(), translation.pushability(), equalTo(Pushability.RECHECK));
            assertThat(body.toString(), translation.filter().negated(), equalTo(true));
        }
    }

    public void testTrueBodyReadsNoFieldAndKeepsRowsWithAnElement() {
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate(Literal.TRUE), false);
        assertThat(translation.pushability(), equalTo(Pushability.YES));
        assertThat(translation.filter().fields(), empty());
        assertThat(translation.filter().conjuncts(), empty());
    }

    public void testTrueConjunctIsDropped() {
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate(and(Literal.TRUE, startsWithC()), type), false);
        assertThat(translation.pushability(), equalTo(Pushability.YES));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(startsWithC())));
    }

    public void testConjunctThatMixesSupportedAndUnsupportedFieldsIsLeftOutWhole() {
        Expression either = new Or(Source.EMPTY, isCname(), isLocated());
        ParquetNestedQuery.Translation none = ParquetNestedQuery.translate(predicate(either, type, location), false);
        assertThat(none.pushability(), equalTo(Pushability.NO));
        ParquetNestedQuery.Translation some = ParquetNestedQuery.translate(predicate(and(either, startsWithC()), type, location), false);
        assertThat(some.pushability(), equalTo(Pushability.RECHECK));
        assertThat(some.filter().conjuncts(), equalTo(List.of(startsWithC())));
        assertThat(some.filter().fields().stream().map(Attribute::name).toList(), equalTo(List.of("answers.type")));
    }

    public void testNegatedTrueBodyIsTranslated() {
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate(Literal.TRUE), true);
        assertThat(translation.pushability(), equalTo(Pushability.YES));
        assertThat(translation.filter().negated(), equalTo(true));
        assertThat(translation.filter().fields(), empty());
        assertThat(translation.filter().conjuncts(), empty());
    }

    public void testEveryTypeThatPushdownSupportsIsTaken() {
        List<DataType> supported = Arrays.stream(DataType.values()).filter(ParquetFilterPushdownSupport.TYPE_SUPPORTED).toList();
        assertThat(supported, not(empty()));
        for (DataType dataType : supported) {
            Attribute field = new ReferenceAttribute(Source.EMPTY, "answers.value", dataType);
            ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(
                predicate(new IsNull(Source.EMPTY, field), field),
                false
            );
            assertThat(dataType.typeName(), translation.pushability(), not(equalTo(Pushability.NO)));
            assertThat(dataType.typeName(), translation.filter().conjuncts().size(), equalTo(1));
        }
    }

    public void testConstantBodiesThatAreNotTrueAreNotTranslated() {
        for (Literal constant : List.of(Literal.FALSE, Literal.NULL)) {
            ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate(constant), false);
            assertThat(translation.pushability(), equalTo(Pushability.NO));
            assertThat(translation.filter(), nullValue());
        }
    }

    public void testNegationInsideTheBodyFollowsPushdown() {
        ParquetNestedQuery.Translation exact = ParquetNestedQuery.translate(predicate(new Not(Source.EMPTY, startsWithC()), type), false);
        assertThat(exact.pushability(), equalTo(Pushability.YES));
        ParquetNestedQuery.Translation recheck = ParquetNestedQuery.translate(predicate(new Not(Source.EMPTY, isCname()), type), false);
        assertThat(recheck.pushability(), equalTo(Pushability.RECHECK));
        assertThat(
            ParquetNestedQuery.translate(predicate(new Not(Source.EMPTY, isCname()), type), true).pushability(),
            equalTo(Pushability.NO)
        );
    }

    public void testConjunctThatMixesElementAndOuterColumnsIsLeftOut() {
        Expression sameAsQuestion = new Equals(Source.EMPTY, type, question, null);
        DatasetNestedPredicate predicate = predicate(and(startsWithC(), sameAsQuestion), type);
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(Pushability.RECHECK));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(startsWithC())));
        assertThat(ParquetNestedQuery.translate(predicate(sameAsQuestion, type), false).pushability(), equalTo(Pushability.NO));
    }

    public void testFieldsKeepTheirPathInsideTheElementAndTheOrderOfTheInputs() {
        Attribute code = new ReferenceAttribute(Source.EMPTY, "answers.meta.code", DataType.KEYWORD);
        Expression codeStartsWithC = new StartsWith(Source.EMPTY, code, keyword("C"));
        DatasetNestedPredicate predicate = predicate(and(codeStartsWithC, startsWithC()), type, code);
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(Pushability.YES));
        assertThat(
            translation.filter().fields().stream().map(Attribute::name).toList(),
            equalTo(List.of("answers.type", "answers.meta.code"))
        );
        assertThat(translation.filter().conjuncts(), equalTo(List.of(codeStartsWithC, startsWithC())));
    }

    public void testConjunctOverAFieldReadThroughACastIsLeftToARecheck() {
        EsField casted = new MultiTypeEsField("answers.ttl", DataType.LONG, true, Map.of(), EsField.TimeSeriesFieldType.NONE, null);
        Attribute castedTtl = new FieldAttribute(Source.EMPTY, "answers.ttl", casted);
        Expression isShortCasted = new LessThan(Source.EMPTY, castedTtl, new Literal(Source.EMPTY, 60L, DataType.LONG), null);
        ParquetNestedQuery.Translation some = ParquetNestedQuery.translate(
            predicate(and(startsWithC(), isShortCasted), type, castedTtl),
            false
        );
        assertThat(some.pushability(), equalTo(Pushability.RECHECK));
        assertThat(some.filter().conjuncts(), equalTo(List.of(startsWithC())));
        assertThat(some.filter().fields().stream().map(Attribute::name).toList(), equalTo(List.of("answers.type")));
        assertThat(ParquetNestedQuery.translate(predicate(isShortCasted, castedTtl), false).pushability(), equalTo(Pushability.NO));
    }

    public void testTakenConjunctIsTheRewrittenOne() {
        Attribute port = new ReferenceAttribute(Source.EMPTY, "answers.port", DataType.INTEGER);
        Expression wideBound = new LessThanOrEqual(Source.EMPTY, port, new Literal(Source.EMPTY, 3_000_000_000L, DataType.LONG), null);
        Expression mixedList = new In(
            Source.EMPTY,
            port,
            List.of(new Literal(Source.EMPTY, 1, DataType.INTEGER), new Literal(Source.EMPTY, 3_000_000_000L, DataType.LONG))
        );
        for (Expression conjunct : List.of(wideBound, mixedList)) {
            ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate(conjunct, port), false);
            assertThat(conjunct.toString(), translation.pushability(), not(equalTo(Pushability.NO)));
            List<Expression> taken = translation.filter().conjuncts();
            assertThat(conjunct.toString(), taken.size(), equalTo(1));
            assertThat(conjunct.toString(), taken.getFirst(), not(equalTo(conjunct)));
            assertThat(conjunct.toString(), taken.getFirst(), equalTo(PushdownLiteralConversion.rewrite(conjunct)));
            assertThat(conjunct.toString(), ParquetFilterPushdownSupport.canConvert(taken.getFirst()), equalTo(true));
        }
    }

    public void testInputsWithoutPathsAreNotTranslated() {
        DatasetField list = DatasetField.list(
            "answers",
            true,
            DatasetField.struct("answers", true, Map.of("type", DatasetField.value("type", DataType.KEYWORD, true)))
        );
        DatasetNestedPredicate predicate = new DatasetNestedPredicate(
            Source.EMPTY,
            "answers",
            isCname(),
            List.of(type),
            List.of(),
            list,
            TEST_CFG
        );
        assertThat(ParquetNestedQuery.translate(predicate, false).pushability(), equalTo(Pushability.NO));
    }

    private Expression isCname() {
        return new Equals(Source.EMPTY, type, keyword("CNAME"), null);
    }

    private Expression startsWithC() {
        return new StartsWith(Source.EMPTY, type, keyword("C"));
    }

    private Expression endsWithName() {
        return new EndsWith(Source.EMPTY, type, keyword("AME"));
    }

    private Expression isShort() {
        return new LessThan(Source.EMPTY, ttl, new Literal(Source.EMPTY, 60L, DataType.LONG), null);
    }

    private Expression absoluteTtlIsLong() {
        return new GreaterThan(Source.EMPTY, new Abs(Source.EMPTY, ttl), new Literal(Source.EMPTY, 60L, DataType.LONG), null);
    }

    private Expression isLocated() {
        return new IsNull(Source.EMPTY, location);
    }

    private static Expression and(Expression left, Expression right) {
        return new And(Source.EMPTY, left, right);
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static DatasetNestedPredicate predicate(Expression body, Attribute... inputs) {
        List<String> relative = List.of(inputs).stream().map(input -> input.name().substring("answers.".length())).toList();
        return DatasetNestedPredicates.of(Source.EMPTY, "answers", body, List.of(inputs), relative, TEST_CFG);
    }
}
