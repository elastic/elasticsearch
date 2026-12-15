/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.expression.function.scalar.convert.ToLong;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.nulls.IsNull;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.junit.After;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.not;

/**
 * Checks which rows {@link ParquetNestedMaskBuilder} keeps for a translated {@code NESTED_ANY} and what the elements of each row say,
 * from the elements of a list of structs that the test lays out as a reader would. The rows cover every state a list can be in: absent
 * list, empty list, null element, null field and several elements.
 */
public class ParquetNestedMaskBuilderTests extends ESTestCase {
    record Answer(String type, Long ttl) {}

    private static List<List<Answer>> rows() {
        List<List<Answer>> rows = new ArrayList<>();
        rows.add(List.of(new Answer("CNAME", 30L), new Answer("A", 300L)));
        rows.add(List.of(new Answer("A", 60L)));
        rows.add(List.of());
        rows.add(List.of(new Answer("A", 10L), new Answer("CNAME", 300L)));
        rows.add(null);
        rows.add(Arrays.asList(new Answer("A", 60L), null));
        rows.add(List.of(new Answer("CNAME", null)));
        rows.add(List.of(new Answer("A", 5L), new Answer("CNAME", 59L)));
        return rows;
    }

    private final LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(16));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();
    private final DriverContext driverContext = new DriverContext(blockFactory.bigArrays(), blockFactory, null);
    private final Attribute type = new ReferenceAttribute(Source.EMPTY, "answers.type", DataType.KEYWORD);
    private final Attribute ttl = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);

    @After
    public void assertBreakerIsReleased() {
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testSeveralElementsKeepTheRowWhenOneElementSatisfiesTheBody() {
        assertThat(survivors(rows(), anyOf(cnameShort()), false), equalTo(rows("TFFFFFFT")));
    }

    public void testTheBodyIsEvaluatedPerElementNotAcrossElements() {
        Expression longA = new And(
            Source.EMPTY,
            new Equals(Source.EMPTY, type, keyword("A"), null),
            new GreaterThan(Source.EMPTY, ttl, longLiteral(100), null)
        );
        assertThat(survivors(rows(), anyOf(longA), false), equalTo(rows("TFFFFFFF")));
    }

    public void testNegatedPredicateKeepsRowsWithoutAMatchIncludingAbsentAndEmptyLists() {
        assertThat(survivors(rows(), anyOf(cnameShort()), true), equalTo(rows("FTTTTTFF")));
    }

    public void testAbsentAndEmptyListsMatchNothing() {
        Expression anyType = new Equals(Source.EMPTY, type, keyword("A"), null);
        List<Boolean> kept = survivors(rows(), anyOf(anyType), false);
        assertThat(kept.get(2), equalTo(false));
        assertThat(kept.get(4), equalTo(false));
        assertThat(kept, equalTo(rows("TTFTFTFT")));
    }

    public void testNullElementIsNotAChildAndDoesNotHideItsSiblings() {
        Expression longTtl = new GreaterThan(Source.EMPTY, ttl, longLiteral(50), null);
        assertThat(survivors(rows(), anyOf(longTtl), false), equalTo(rows("TTFTFTFT")));
        assertThat(survivors(rows(), anyOf(longTtl), true), equalTo(rows("FFTFTFFF")));
        Expression noTtl = new IsNull(Source.EMPTY, ttl);
        assertThat(survivors(rows(), anyOf(noTtl), false), equalTo(rows("FFFFFFTF")));
    }

    public void testListHoldingOnlyANullElementHasNoChildren() {
        List<List<Answer>> rows = List.of(Arrays.asList((Answer) null));
        Expression noTtl = new IsNull(Source.EMPTY, ttl);
        assertThat(survivors(rows, anyOf(noTtl), false), equalTo(rows("F")));
        assertThat(survivors(rows, anyOf(noTtl), true), equalTo(rows("T")));
    }

    public void testNegationOfAnUnknownAnswerDropsTheRow() {
        Expression shortTtl = new LessThan(Source.EMPTY, ttl, longLiteral(60), null);
        assertThat(survivors(rows(), anyOf(shortTtl), true), equalTo(rows("FTTFTTFF")));
    }

    public void testAnswersTellAnUnknownRowFromAFalseOne() {
        assertThat(answers(rows(), anyOf(cnameShort())), equalTo(rows("TFFFFFNT")));
    }

    public void testEvaluatorWarningsReachTheCallersDriverContext() {
        Expression body = new GreaterThan(Source.EMPTY, new ToLong(Source.EMPTY, type), longLiteral(0), null);
        assertThat(survivors(rows(), anyOf(body), false), equalTo(rows("FFFFFFFF")));
        driverContext.finish();
        assertThat(driverContext.warnings(), not(empty()));
    }

    public void testNullFieldDoesNotSatisfyAComparison() {
        Expression anyCname = new Equals(Source.EMPTY, type, keyword("CNAME"), null);
        Expression shortTtl = new LessThan(Source.EMPTY, ttl, longLiteral(60), null);
        assertThat(survivors(rows(), anyOf(anyCname), false), equalTo(rows("TFFTFFTT")));
        assertThat(survivors(rows(), anyOf(shortTtl), false), equalTo(rows("TFFTFFFT")));
    }

    public void testMultivaluedFieldIsUnknownAndNeverMatches() {
        ParquetNestedQuery filter = translated(anyOf(new Equals(Source.EMPTY, type, keyword("CNAME"), null)), false);
        try (
            ParquetNestedMaskBuilder builder = new ParquetNestedMaskBuilder(filter, driverContext);
            BytesRefBlock.Builder types = blockFactory.newBytesRefBlockBuilder(3)
        ) {
            types.beginPositionEntry().appendBytesRef(new BytesRef("CNAME")).appendBytesRef(new BytesRef("A")).endPositionEntry();
            types.appendBytesRef(new BytesRef("A"));
            types.appendBytesRef(new BytesRef("CNAME"));
            try (Block block = types.build()) {
                ParquetNestedMaskBuilder.Answers answers = builder.answers(new int[] { 0, 1, 2, 3 }, new Block[] { block });
                assertTrue(answers.isNull(0));
                assertTrue(answers.isFalse(1));
                assertTrue(answers.isTrue(2));
            }
        }
        driverContext.finish();
        assertThat(driverContext.warnings(), not(empty()));
    }

    public void testNotInsideTheBodyIsThreeValued() {
        Expression body = new Not(Source.EMPTY, new Equals(Source.EMPTY, type, keyword("A"), null));
        assertThat(survivors(rows(), anyOf(body), false), equalTo(rows("TFFTFFTT")));
    }

    public void testConstantBodyKeepsRowsWithAtLeastOneElement() {
        NestedPredicate anyElement = predicate(new Literal(Source.EMPTY, true, DataType.BOOLEAN));
        assertThat(survivors(rows(), anyElement, false), equalTo(rows("TTFTFTTT")));
        assertThat(survivors(rows(), anyElement, true), equalTo(rows("FFTFTFFF")));
    }

    public void testConstantNullBodyIsUnknownForEveryRowWithAnElement() {
        NestedPredicate nullBody = predicate(new Literal(Source.EMPTY, null, DataType.BOOLEAN));
        assertThat(answers(rows(), nullBody), equalTo(rows("NNFNFNNN")));
        assertThat(survivors(rows(), nullBody, false), equalTo(rows("FFFFFFFF")));
        assertThat(survivors(rows(), nullBody, true), equalTo(rows("FFTFTFFF")));
    }

    public void testOneBuilderServesSeveralBatches() {
        NestedPredicate predicate = anyOf(cnameShort());
        ParquetNestedQuery filter = translated(predicate, false);
        List<Boolean> kept = new ArrayList<>();
        try (ParquetNestedMaskBuilder builder = new ParquetNestedMaskBuilder(filter, driverContext)) {
            for (List<List<Answer>> batch : List.of(rows().subList(0, 3), rows().subList(3, 4), rows().subList(4, 8))) {
                for (boolean survivor : mask(builder, filter, batch)) {
                    kept.add(survivor);
                }
            }
        }
        assertThat(kept, equalTo(rows("TFFFFFFT")));
    }

    public void testElementsThatDoNotMatchTheFilterAreRefused() {
        NestedPredicate predicate = anyOf(cnameShort());
        ParquetNestedQuery filter = translated(predicate, false);
        try (ParquetNestedMaskBuilder builder = new ParquetNestedMaskBuilder(filter, driverContext)) {
            Block[] none = new Block[0];
            IllegalArgumentException tooFew = expectThrows(IllegalArgumentException.class, () -> builder.mask(new int[] { 0, 0 }, none));
            assertThat(tooFew.getMessage(), equalTo("expected [2] fields of elements, got [0]"));
            try (Block types = blockFactory.newConstantNullBlock(2); Block ttls = blockFactory.newConstantNullBlock(1)) {
                Block[] fields = { types, ttls };
                IllegalArgumentException mismatch = expectThrows(
                    IllegalArgumentException.class,
                    () -> builder.mask(new int[] { 0, 2 }, fields)
                );
                assertThat(mismatch.getMessage(), equalTo("field [ttl] has [1] values for [2] elements"));
            }
        }
    }

    public void testFirstPositionsThatAreNotOffsetsAreRefused() {
        ParquetNestedQuery filter = translated(predicate(new Literal(Source.EMPTY, true, DataType.BOOLEAN)), false);
        try (ParquetNestedMaskBuilder builder = new ParquetNestedMaskBuilder(filter, driverContext)) {
            Block[] none = new Block[0];
            expectThrows(IllegalArgumentException.class, () -> builder.mask(new int[0], none));
            expectThrows(IllegalArgumentException.class, () -> builder.mask(new int[] { 1, 1 }, none));
            expectThrows(IllegalArgumentException.class, () -> builder.mask(new int[] { 0, 2, 1 }, none));
        }
    }

    public void testRecheckFilterKeepsEveryRowWithAnElementThatSatisfiesWhatItTook() {
        Attribute question = new ReferenceAttribute(Source.EMPTY, "question", DataType.KEYWORD);
        Expression body = new And(
            Source.EMPTY,
            new Equals(Source.EMPTY, type, keyword("CNAME"), null),
            new Equals(Source.EMPTY, question, keyword("r0"), null)
        );
        NestedPredicate predicate = new NestedPredicate(Source.EMPTY, "answers", body, List.of(type), List.of("type"), null, TEST_CFG);
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, false);
        assertThat(translation.pushability(), equalTo(Pushability.RECHECK));
        try (ParquetNestedMaskBuilder builder = new ParquetNestedMaskBuilder(translation.filter(), driverContext)) {
            List<Boolean> kept = new ArrayList<>();
            for (boolean survivor : mask(builder, translation.filter(), rows())) {
                kept.add(survivor);
            }
            assertThat(kept, equalTo(rows("TFFTFFTT")));
        }
    }

    private List<Boolean> survivors(List<List<Answer>> rows, NestedPredicate predicate, boolean negated) {
        ParquetNestedQuery filter = translated(predicate, negated);
        try (ParquetNestedMaskBuilder builder = new ParquetNestedMaskBuilder(filter, driverContext)) {
            List<Boolean> survivors = new ArrayList<>();
            for (boolean survivor : mask(builder, filter, rows)) {
                survivors.add(survivor);
            }
            return survivors;
        }
    }

    private List<Boolean> answers(List<List<Answer>> rows, NestedPredicate predicate) {
        ParquetNestedQuery filter = translated(predicate, false);
        try (ParquetNestedMaskBuilder builder = new ParquetNestedMaskBuilder(filter, driverContext)) {
            return withElements(filter, rows, (first, fields) -> {
                ParquetNestedMaskBuilder.Answers answers = builder.answers(first, fields);
                List<Boolean> values = new ArrayList<>();
                for (int row = 0; row < rows.size(); row++) {
                    values.add(answers.isNull(row) ? null : answers.isTrue(row));
                }
                return values;
            });
        }
    }

    private boolean[] mask(ParquetNestedMaskBuilder builder, ParquetNestedQuery filter, List<List<Answer>> rows) {
        return withElements(filter, rows, builder::mask);
    }

    private static ParquetNestedQuery translated(NestedPredicate predicate, boolean negated) {
        ParquetNestedQuery.Translation translation = ParquetNestedQuery.translate(predicate, negated);
        assertThat(translation.pushability(), equalTo(Pushability.YES));
        return translation.filter();
    }

    private interface WithElements<T> {
        T apply(int[] first, Block[] fields);
    }

    /**
     * Lays the elements out as a reader hands them over: the position of the first element of each row, and one block per field of
     * the filter. A null element of a list is not a child, so it gets no position.
     */
    private <T> T withElements(ParquetNestedQuery filter, List<List<Answer>> rows, WithElements<T> action) {
        int[] first = new int[rows.size() + 1];
        List<Answer> elements = new ArrayList<>();
        for (int row = 0; row < rows.size(); row++) {
            first[row] = elements.size();
            if (rows.get(row) != null) {
                rows.get(row).stream().filter(answer -> answer != null).forEach(elements::add);
            }
        }
        first[rows.size()] = elements.size();
        Block[] fields = new Block[filter.fields().size()];
        try {
            for (int i = 0; i < fields.length; i++) {
                fields[i] = switch (filter.fields().get(i).path()) {
                    case "type" -> types(elements);
                    case "ttl" -> ttls(elements);
                    default -> throw new AssertionError("unexpected field [" + filter.fields().get(i).path() + "]");
                };
            }
            return action.apply(first, fields);
        } finally {
            Releasables.close(fields);
        }
    }

    private Block types(List<Answer> elements) {
        try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(elements.size())) {
            for (Answer element : elements) {
                if (element.type() == null) {
                    builder.appendNull();
                } else {
                    builder.appendBytesRef(new BytesRef(element.type()));
                }
            }
            return builder.build();
        }
    }

    private Block ttls(List<Answer> elements) {
        try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(elements.size())) {
            for (Answer element : elements) {
                if (element.ttl() == null) {
                    builder.appendNull();
                } else {
                    builder.appendLong(element.ttl());
                }
            }
            return builder.build();
        }
    }

    private static List<Boolean> rows(String pattern) {
        return pattern.chars().mapToObj(c -> c == 'N' ? null : Boolean.valueOf(c == 'T')).toList();
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static Literal longLiteral(long value) {
        return new Literal(Source.EMPTY, value, DataType.LONG);
    }

    private Expression cnameShort() {
        return new And(
            Source.EMPTY,
            new Equals(Source.EMPTY, type, keyword("CNAME"), null),
            new LessThan(Source.EMPTY, ttl, longLiteral(60), null)
        );
    }

    private NestedPredicate anyOf(Expression body) {
        List<Attribute> inputs = new ArrayList<>();
        List<String> relative = new ArrayList<>();
        body.forEachDown(Attribute.class, attribute -> {
            if (inputs.stream().noneMatch(i -> i.id().equals(attribute.id()))) {
                inputs.add(attribute);
                relative.add(attribute.name().substring("answers.".length()));
            }
        });
        return new NestedPredicate(Source.EMPTY, "answers", body, inputs, relative, null, TEST_CFG);
    }

    private static NestedPredicate predicate(Expression body) {
        return new NestedPredicate(Source.EMPTY, "answers", body, List.of(), List.of(), null, TEST_CFG);
    }
}
