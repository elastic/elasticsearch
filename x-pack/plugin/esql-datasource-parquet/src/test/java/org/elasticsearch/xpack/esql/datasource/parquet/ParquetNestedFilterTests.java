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
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Or;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;

import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Checks how much of a {@code NESTED_ANY} {@link ParquetNestedFilter#translate} hands to the reader, and which fields and conjuncts it
 * keeps.
 */
public class ParquetNestedFilterTests extends ESTestCase {
    private final Attribute type = new ReferenceAttribute(Source.EMPTY, "answers.type", DataType.KEYWORD);
    private final Attribute ttl = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
    private final Attribute seen = new ReferenceAttribute(Source.EMPTY, "answers.seen", DataType.DATETIME);
    private final Attribute question = new ReferenceAttribute(Source.EMPTY, "question", DataType.KEYWORD);

    public void testEveryConjunctOverSupportedFieldsIsTranslatedExactly() {
        NestedPredicate predicate = predicate(and(isCname(), isShort()), type, ttl);
        ParquetNestedFilter.Translation translation = ParquetNestedFilter.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(ParquetNestedFilter.Pushability.YES));
        ParquetNestedFilter filter = translation.filter();
        assertThat(filter.path(), equalTo("answers"));
        assertThat(filter.conjuncts(), equalTo(List.of(isCname(), isShort())));
        assertThat(filter.fields().stream().map(ParquetNestedFilter.Field::path).toList(), equalTo(List.of("type", "ttl")));
        assertThat(filter.negated(), equalTo(false));
    }

    public void testConjunctOverAnUnsupportedFieldIsLeftToARecheck() {
        NestedPredicate predicate = predicate(and(isCname(), isRecent()), type, seen);
        ParquetNestedFilter.Translation translation = ParquetNestedFilter.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(ParquetNestedFilter.Pushability.RECHECK));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(isCname())));
        assertThat(translation.filter().fields().stream().map(ParquetNestedFilter.Field::path).toList(), equalTo(List.of("type")));
    }

    public void testConjunctOverAnOuterColumnIsLeftToARecheck() {
        Expression sameQuestion = new Equals(Source.EMPTY, question, keyword("r0"), null);
        NestedPredicate predicate = predicate(and(isCname(), sameQuestion), type);
        ParquetNestedFilter.Translation translation = ParquetNestedFilter.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(ParquetNestedFilter.Pushability.RECHECK));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(isCname())));
    }

    public void testNothingTheReaderCanRunIsNotTranslated() {
        ParquetNestedFilter.Translation translation = ParquetNestedFilter.translate(predicate(isRecent(), seen), false);
        assertThat(translation.pushability(), equalTo(ParquetNestedFilter.Pushability.NO));
        assertThat(translation.filter(), nullValue());
    }

    public void testNegationIsTranslatedOnlyWhenNothingIsLeftOut() {
        ParquetNestedFilter.Translation exact = ParquetNestedFilter.translate(predicate(isCname(), type), true);
        assertThat(exact.pushability(), equalTo(ParquetNestedFilter.Pushability.YES));
        assertThat(exact.filter().negated(), equalTo(true));
        ParquetNestedFilter.Translation partial = ParquetNestedFilter.translate(predicate(and(isCname(), isRecent()), type, seen), true);
        assertThat(partial.pushability(), equalTo(ParquetNestedFilter.Pushability.NO));
        assertThat(partial.filter(), nullValue());
    }

    public void testTrueBodyReadsNoFieldAndKeepsRowsWithAnElement() {
        ParquetNestedFilter.Translation translation = ParquetNestedFilter.translate(predicate(Literal.TRUE), false);
        assertThat(translation.pushability(), equalTo(ParquetNestedFilter.Pushability.YES));
        assertThat(translation.filter().fields(), empty());
        assertThat(translation.filter().conjuncts(), empty());
    }

    public void testTrueConjunctIsDropped() {
        ParquetNestedFilter.Translation translation = ParquetNestedFilter.translate(predicate(and(Literal.TRUE, isCname()), type), false);
        assertThat(translation.pushability(), equalTo(ParquetNestedFilter.Pushability.YES));
        assertThat(translation.filter().conjuncts(), equalTo(List.of(isCname())));
    }

    public void testConjunctThatMixesSupportedAndUnsupportedFieldsIsLeftOutWhole() {
        Expression either = new Or(Source.EMPTY, isCname(), isRecent());
        ParquetNestedFilter.Translation none = ParquetNestedFilter.translate(predicate(either, type, seen), false);
        assertThat(none.pushability(), equalTo(ParquetNestedFilter.Pushability.NO));
        ParquetNestedFilter.Translation some = ParquetNestedFilter.translate(predicate(and(either, isShort()), type, seen, ttl), false);
        assertThat(some.pushability(), equalTo(ParquetNestedFilter.Pushability.RECHECK));
        assertThat(some.filter().conjuncts(), equalTo(List.of(isShort())));
        assertThat(some.filter().fields().stream().map(ParquetNestedFilter.Field::path).toList(), equalTo(List.of("ttl")));
    }

    public void testNegatedTrueBodyIsTranslated() {
        ParquetNestedFilter.Translation translation = ParquetNestedFilter.translate(predicate(Literal.TRUE), true);
        assertThat(translation.pushability(), equalTo(ParquetNestedFilter.Pushability.YES));
        assertThat(translation.filter().negated(), equalTo(true));
        assertThat(translation.filter().fields(), empty());
        assertThat(translation.filter().conjuncts(), empty());
    }

    public void testEveryTypeTheReaderSupportsIsTranslated() {
        for (DataType dataType : List.of(DataType.INTEGER, DataType.LONG, DataType.DOUBLE, DataType.KEYWORD, DataType.BOOLEAN)) {
            Attribute field = new ReferenceAttribute(Source.EMPTY, "answers.value", dataType);
            ParquetNestedFilter.Translation translation = ParquetNestedFilter.translate(
                predicate(new IsNull(Source.EMPTY, field), field),
                false
            );
            assertThat(dataType.typeName(), translation.pushability(), equalTo(ParquetNestedFilter.Pushability.YES));
        }
    }

    public void testInputsWithoutPathsAreNotTranslated() {
        NestedPredicate predicate = new NestedPredicate(Source.EMPTY, "answers", isCname(), List.of(type), List.of(), null, TEST_CFG);
        assertThat(ParquetNestedFilter.translate(predicate, false).pushability(), equalTo(ParquetNestedFilter.Pushability.NO));
    }

    private Expression isCname() {
        return new Equals(Source.EMPTY, type, keyword("CNAME"), null);
    }

    private Expression isShort() {
        return new LessThan(Source.EMPTY, ttl, new Literal(Source.EMPTY, 60L, DataType.LONG), null);
    }

    private Expression isRecent() {
        return new GreaterThan(Source.EMPTY, seen, new Literal(Source.EMPTY, 0L, DataType.DATETIME), null);
    }

    private static Expression and(Expression left, Expression right) {
        return new And(Source.EMPTY, left, right);
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static NestedPredicate predicate(Expression body, Attribute... inputs) {
        List<String> relative = List.of(inputs).stream().map(input -> input.name().substring("answers.".length())).toList();
        return new NestedPredicate(Source.EMPTY, "answers", body, List.of(inputs), relative, null, TEST_CFG);
    }
}
