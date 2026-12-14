/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.LimitedBreaker;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Alias;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.GreaterThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.junit.After;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * Checks, on Parquet files written by the test, which rows {@link ParquetNestedMaskBuilder#mask} keeps for a pushed {@code NESTED_ANY}
 * and which boolean columns it answers, row group by row group. The rows cover every state a list of structs can be in: absent list,
 * empty list, null element, null field and several elements.
 */
public class ParquetNestedMaskBuilderTests extends ESTestCase {
    private static final String SCHEMA = """
        message dns {
          required binary question (STRING);
          optional group answers (LIST) {
            repeated group list {
              optional group element {
                optional binary type (STRING);
                optional int64 ttl;
              }
            }
          }
        }
        """;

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

    private static final String TYPED_SCHEMA = """
        message typed {
          optional group items (LIST) {
            repeated group list {
              optional group element {
                optional int32 small;
                optional int32 big (UINT_32);
                optional float ratio;
                optional boolean flag;
              }
            }
          }
        }
        """;

    private final LimitedBreaker breaker = new LimitedBreaker("test", ByteSizeValue.ofMb(16));
    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(breaker).build();

    @After
    public void assertBreakerIsReleased() {
        assertThat(breaker.getUsed(), equalTo(0L));
    }

    public void testSeveralElementsKeepTheRowWhenOneElementSatisfiesTheBody() throws IOException {
        List<ParquetNestedMaskBuilder.Masks> masks = masks(rows(), 1024, List.of(anyOf(cnameShort())));
        assertThat(masks.size(), equalTo(1));
        assertThat(survivors(masks), equalTo(rows("TFFFFFFT")));
    }

    public void testTheBodyIsEvaluatedPerElementNotAcrossElements() throws IOException {
        Expression longA = new And(
            Source.EMPTY,
            new Equals(Source.EMPTY, type(), keyword("A"), null),
            new GreaterThan(Source.EMPTY, ttl(), longLiteral(100), null)
        );
        assertThat(survivors(masks(rows(), 1024, List.of(anyOf(longA)))), equalTo(rows("TFFFFFFF")));
    }

    public void testNegatedPredicateKeepsRowsWithoutAMatchIncludingAbsentAndEmptyLists() throws IOException {
        List<Expression> filters = List.of(new Not(Source.EMPTY, anyOf(cnameShort())));
        assertThat(survivors(masks(rows(), 1024, filters)), equalTo(rows("FTTTTTTF")));
    }

    public void testAbsentAndEmptyListsMatchNothing() throws IOException {
        Expression anyType = new Equals(Source.EMPTY, type(), keyword("A"), null);
        List<Boolean> kept = survivors(masks(rows(), 1024, List.of(anyOf(anyType))));
        assertThat(kept.get(2), equalTo(false));
        assertThat(kept.get(4), equalTo(false));
        assertThat(kept, equalTo(rows("TTFTFTFT")));
    }

    public void testNullElementDoesNotMatchAndDoesNotHideItsSiblings() throws IOException {
        Expression longTtl = new GreaterThan(Source.EMPTY, ttl(), longLiteral(50), null);
        assertThat(survivors(masks(rows(), 1024, List.of(anyOf(longTtl)))), equalTo(rows("TTFTFTFT")));
        assertThat(survivors(masks(rows(), 1024, List.of(new Not(Source.EMPTY, anyOf(longTtl))))), equalTo(rows("FFTFTFTF")));
    }

    public void testNullFieldDoesNotSatisfyAComparison() throws IOException {
        Expression anyCname = new Equals(Source.EMPTY, type(), keyword("CNAME"), null);
        Expression shortTtl = new LessThan(Source.EMPTY, ttl(), longLiteral(60), null);
        assertThat(survivors(masks(rows(), 1024, List.of(anyOf(anyCname)))), equalTo(rows("TFFTFFTT")));
        assertThat(survivors(masks(rows(), 1024, List.of(anyOf(shortTtl)))), equalTo(rows("TFFTFFFT")));
    }

    public void testNotInsideTheBodyIsThreeValued() throws IOException {
        Expression body = new Not(Source.EMPTY, new Equals(Source.EMPTY, type(), keyword("A"), null));
        assertThat(survivors(masks(rows(), 1024, List.of(anyOf(body)))), equalTo(rows("TFFTFFTT")));
    }

    public void testConstantBodyKeepsRowsWithAtLeastOneElement() throws IOException {
        NestedPredicate anyElement = new NestedPredicate(
            Source.EMPTY,
            "answers",
            new Literal(Source.EMPTY, true, DataType.BOOLEAN),
            List.of(),
            List.of(),
            null,
            TEST_CFG
        );
        assertThat(survivors(masks(rows(), 1024, List.of(anyElement))), equalTo(rows("TTFTFTTT")));
    }

    public void testConjunctsAreAnded() throws IOException {
        Expression longTtl = new GreaterThan(Source.EMPTY, ttl(), longLiteral(100), null);
        List<Expression> filters = List.of(anyOf(longTtl), new Not(Source.EMPTY, anyOf(cnameShort())));
        assertThat(survivors(masks(rows(), 1024, filters)), equalTo(rows("FFFTFFFF")));
    }

    public void testEvalAnswerColumnsFilterNothingAndCarryTheAnswer() throws IOException {
        List<Expression> filters = List.of(new Alias(Source.EMPTY, "short_cname", anyOf(cnameShort())));
        List<ParquetNestedMaskBuilder.Masks> masks = masks(rows(), 1024, filters);
        assertThat(survivors(masks), equalTo(rows("TTTTTTTT")));
        assertThat(column(masks, 0), equalTo(rows("TFFFFFFT")));
    }

    public void testEvalAnswerColumnOverNegatedPredicateAnswersTheNegation() throws IOException {
        List<Expression> filters = List.of(new Alias(Source.EMPTY, "no_short_cname", new Not(Source.EMPTY, anyOf(cnameShort()))));
        List<ParquetNestedMaskBuilder.Masks> masks = masks(rows(), 1024, filters);
        assertThat(survivors(masks), equalTo(rows("TTTTTTTT")));
        assertThat(column(masks, 0), equalTo(rows("FTTTTTTF")));
    }

    public void testAnswerColumnsAreIndependentOfTheFilterThatDropsTheRow() throws IOException {
        Expression anyA = new Equals(Source.EMPTY, type(), keyword("A"), null);
        List<Expression> filters = List.of(
            anyOf(anyA),
            new Alias(Source.EMPTY, "short_cname", anyOf(cnameShort())),
            new Alias(Source.EMPTY, "no_a", new Not(Source.EMPTY, anyOf(anyA)))
        );
        List<ParquetNestedMaskBuilder.Masks> masks = masks(rows(), 1024, filters);
        assertThat(survivors(masks), equalTo(rows("TTFTFTFT")));
        assertThat(column(masks, 0), equalTo(rows("TFFFFFFT")));
        assertThat(column(masks, 1), equalTo(rows("FFTFTFTF")));
    }

    public void testMasksFollowRowGroupBoundaries() throws IOException {
        List<Expression> filters = List.of(anyOf(cnameShort()), new Alias(Source.EMPTY, "no_cname", new Not(Source.EMPTY, cname())));
        for (int rowGroupRows : new int[] { 1, 2, 3, 5, 1024 }) {
            List<ParquetNestedMaskBuilder.Masks> masks = masks(rows(), rowGroupRows, filters);
            assertThat(masks.size(), equalTo((rows().size() + rowGroupRows - 1) / rowGroupRows));
            for (int g = 0; g < masks.size(); g++) {
                int expected = Math.min(rowGroupRows, rows().size() - g * rowGroupRows);
                assertThat(masks.get(g).survivors().length, equalTo(expected));
                assertThat(masks.get(g).columns().get(0).length, equalTo(expected));
            }
            assertThat(survivors(masks), equalTo(rows("TFFFFFFT")));
            assertThat(column(masks, 0), equalTo(rows("FTTFTTFF")));
        }
    }

    public void testRowGroupHoldingOnlyAbsentAndEmptyListsMatchesNothingAndSatisfiesTheNegation() throws IOException {
        List<List<Answer>> rows = new ArrayList<>();
        rows.add(null);
        rows.add(List.of());
        rows.add(null);
        rows.add(List.of(new Answer("CNAME", 30L)));
        List<ParquetNestedMaskBuilder.Masks> masks = masks(rows, 3, List.of(anyOf(cnameShort())));
        assertThat(masks.size(), equalTo(2));
        assertThat(survivors(masks), equalTo(rows("FFFT")));
        assertThat(survivors(masks(rows, 3, List.of(new Not(Source.EMPTY, anyOf(cnameShort()))))), equalTo(rows("TTTF")));
    }

    public void testListAbsentFromTheFileMatchesNothing() throws IOException {
        Attribute ref = new ReferenceAttribute(Source.EMPTY, "other.type", DataType.KEYWORD);
        NestedPredicate predicate = new NestedPredicate(
            Source.EMPTY,
            "other",
            new Equals(Source.EMPTY, ref, keyword("A"), null),
            List.of(ref),
            List.of("type"),
            null,
            TEST_CFG
        );
        assertThat(survivors(masks(rows(), 1024, List.of(predicate))), equalTo(rows("FFFFFFFF")));
        assertThat(survivors(masks(rows(), 1024, List.of(new Not(Source.EMPTY, predicate)))), equalTo(rows("TTTTTTTT")));
    }

    public void testChildAbsentFromTheFileReadsAsNull() throws IOException {
        Attribute missing = new ReferenceAttribute(Source.EMPTY, "answers.class", DataType.KEYWORD);
        NestedPredicate onlyMissing = new NestedPredicate(
            Source.EMPTY,
            "answers",
            new Equals(Source.EMPTY, missing, keyword("IN"), null),
            List.of(missing),
            List.of("class"),
            null,
            TEST_CFG
        );
        assertThat(survivors(masks(rows(), 1024, List.of(onlyMissing))), equalTo(rows("FFFFFFFF")));
    }

    public void testNestedAliasesKeepTheNegation() throws IOException {
        Alias inner = new Alias(Source.EMPTY, "inner", new Not(Source.EMPTY, anyOf(cnameShort())));
        List<ParquetNestedMaskBuilder.Masks> masks = masks(rows(), 1024, List.of(new Alias(Source.EMPTY, "outer", inner)));
        assertThat(column(masks, 0), equalTo(rows("FTTTTTTF")));
    }

    public void testOneLeafReadAsTwoTypesIsRefused() throws IOException {
        Attribute ttlAsInteger = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.INTEGER);
        Expression asInteger = new GreaterThan(Source.EMPTY, ttlAsInteger, new Literal(Source.EMPTY, 1, DataType.INTEGER), null);
        Expression asLong = new GreaterThan(Source.EMPTY, ttl(), longLiteral(1), null);
        List<Expression> filters = List.of(new Alias(Source.EMPTY, "a", anyOf(asLong)), new Alias(Source.EMPTY, "b", anyOf(asInteger)));
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> masks(rows(), 1024, filters));
        assertThat(e.getMessage(), containsString("reads Parquet leaf [answers.list.element.ttl] as both [LONG] and [INTEGER]"));
    }

    public void testLeafTypesOtherThanKeywordAndLong() throws IOException {
        Path file = createTempDir().resolve("typed.parquet");
        MessageType schema = MessageTypeParser.parseMessageType(TYPED_SCHEMA);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group first = factory.newGroup();
            Group element = first.addGroup("items").addGroup("list").addGroup("element");
            element.append("small", 1);
            element.append("big", (int) 3_000_000_000L);
            element.append("ratio", 0.5f);
            element.append("flag", true);
            writer.write(first);
            Group second = factory.newGroup();
            element = second.addGroup("items").addGroup("list").addGroup("element");
            element.append("small", 2);
            element.append("big", 5);
            element.append("ratio", 1.5f);
            element.append("flag", false);
            writer.write(second);
            writer.write(factory.newGroup());
        }
        Attribute small = new ReferenceAttribute(Source.EMPTY, "items.small", DataType.INTEGER);
        Attribute big = new ReferenceAttribute(Source.EMPTY, "items.big", DataType.LONG);
        Attribute ratio = new ReferenceAttribute(Source.EMPTY, "items.ratio", DataType.DOUBLE);
        Attribute flag = new ReferenceAttribute(Source.EMPTY, "items.flag", DataType.BOOLEAN);
        assertThat(
            survivors(
                masks(file, List.of(items(new Equals(Source.EMPTY, small, new Literal(Source.EMPTY, 1, DataType.INTEGER), null), small)))
            ),
            equalTo(rows("TFF"))
        );
        assertThat(
            survivors(masks(file, List.of(items(new GreaterThan(Source.EMPTY, big, longLiteral(100), null), big)))),
            equalTo(rows("TFF"))
        );
        assertThat(
            survivors(
                masks(
                    file,
                    List.of(items(new GreaterThan(Source.EMPTY, ratio, new Literal(Source.EMPTY, 1.0, DataType.DOUBLE), null), ratio))
                )
            ),
            equalTo(rows("FTF"))
        );
        assertThat(
            survivors(
                masks(file, List.of(items(new Equals(Source.EMPTY, flag, new Literal(Source.EMPTY, true, DataType.BOOLEAN), null), flag)))
            ),
            equalTo(rows("TFF"))
        );
    }

    public void testPredicateOverAScalarIsRefused() throws IOException {
        Attribute question = new ReferenceAttribute(Source.EMPTY, "question.type", DataType.KEYWORD);
        NestedPredicate predicate = new NestedPredicate(
            Source.EMPTY,
            "question",
            new Equals(Source.EMPTY, question, keyword("A"), null),
            List.of(question),
            List.of("type"),
            null,
            TEST_CFG
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> masks(rows(), 1024, List.of(predicate)));
        assertThat(e.getMessage(), containsString("NESTED_ANY cannot read [question] from this Parquet file"));
    }

    public void testLeafOfAnotherTypeIsRefused() throws IOException {
        Attribute ttlAsKeyword = new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.KEYWORD);
        NestedPredicate predicate = new NestedPredicate(
            Source.EMPTY,
            "answers",
            new Equals(Source.EMPTY, ttlAsKeyword, keyword("30"), null),
            List.of(ttlAsKeyword),
            List.of("ttl"),
            null,
            TEST_CFG
        );
        IllegalArgumentException e = expectThrows(IllegalArgumentException.class, () -> masks(rows(), 1024, List.of(predicate)));
        assertThat(e.getMessage(), containsString("cannot read Parquet leaf [answers.list.element.ttl] of type [INT64] as [KEYWORD]"));
    }

    private List<ParquetNestedMaskBuilder.Masks> masks(List<List<Answer>> rows, int rowGroupRows, List<Expression> filters)
        throws IOException {
        return masks(write(rows, rowGroupRows), filters);
    }

    private List<ParquetNestedMaskBuilder.Masks> masks(Path file, List<Expression> filters) throws IOException {
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (
            ParquetNestedMaskBuilder builder = new ParquetNestedMaskBuilder(new ParquetNestedFilter(filters), blockFactory);
            ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file), options)
        ) {
            builder.bind(reader.getFooter().getFileMetaData().getSchema());
            reader.setRequestedSchema(builder.requestedSchema());
            String createdBy = reader.getFooter().getFileMetaData().getCreatedBy();
            List<ParquetNestedMaskBuilder.Masks> masks = new ArrayList<>();
            PageReadStore rowGroup;
            while ((rowGroup = reader.readNextRowGroup()) != null) {
                masks.add(builder.mask(rowGroup, createdBy));
            }
            return masks;
        }
    }

    private Path write(List<List<Answer>> rows, int rowGroupRows) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA);
        Path file = createTempDir().resolve("dns.parquet");
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withRowGroupRowCountLimit(rowGroupRows)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int r = 0; r < rows.size(); r++) {
                Group group = factory.newGroup();
                group.add("question", "r" + r);
                List<Answer> row = rows.get(r);
                if (row != null) {
                    Group list = group.addGroup("answers");
                    for (Answer answer : row) {
                        Group slot = list.addGroup("list");
                        if (answer != null) {
                            Group element = slot.addGroup("element");
                            if (answer.type() != null) {
                                element.append("type", answer.type());
                            }
                            if (answer.ttl() != null) {
                                element.append("ttl", answer.ttl());
                            }
                        }
                    }
                }
                writer.write(group);
            }
        }
        return file;
    }

    private static List<Boolean> survivors(List<ParquetNestedMaskBuilder.Masks> masks) {
        List<Boolean> survivors = new ArrayList<>();
        for (ParquetNestedMaskBuilder.Masks mask : masks) {
            for (boolean survivor : mask.survivors()) {
                survivors.add(survivor);
            }
        }
        return survivors;
    }

    private static List<Boolean> column(List<ParquetNestedMaskBuilder.Masks> masks, int index) {
        List<Boolean> values = new ArrayList<>();
        for (ParquetNestedMaskBuilder.Masks mask : masks) {
            for (boolean value : mask.columns().get(index)) {
                values.add(value);
            }
        }
        return values;
    }

    private static List<Boolean> rows(String pattern) {
        return pattern.chars().mapToObj(c -> c == 'T').toList();
    }

    private static Attribute type() {
        return new ReferenceAttribute(Source.EMPTY, "answers.type", DataType.KEYWORD);
    }

    private static Attribute ttl() {
        return new ReferenceAttribute(Source.EMPTY, "answers.ttl", DataType.LONG);
    }

    private static Literal keyword(String value) {
        return new Literal(Source.EMPTY, new BytesRef(value), DataType.KEYWORD);
    }

    private static Literal longLiteral(long value) {
        return new Literal(Source.EMPTY, value, DataType.LONG);
    }

    private static NestedPredicate cname() {
        return anyOf(new Equals(Source.EMPTY, type(), keyword("CNAME"), null));
    }

    private static Expression cnameShort() {
        return new And(
            Source.EMPTY,
            new Equals(Source.EMPTY, type(), keyword("CNAME"), null),
            new LessThan(Source.EMPTY, ttl(), longLiteral(60), null)
        );
    }

    private static NestedPredicate items(Expression body, Attribute input) {
        return new NestedPredicate(
            Source.EMPTY,
            "items",
            body,
            List.of(input),
            List.of(input.name().substring("items.".length())),
            null,
            TEST_CFG
        );
    }

    private static NestedPredicate anyOf(Expression body) {
        List<Attribute> inputs = new ArrayList<>();
        List<String> relative = new ArrayList<>();
        body.forEachDown(Attribute.class, attribute -> {
            if (inputs.stream().noneMatch(i -> i.id().equals(attribute.id())) && attribute.name().startsWith("answers.")) {
                inputs.add(attribute);
                relative.add(attribute.name().substring("answers.".length()));
            }
        });
        return new NestedPredicate(Source.EMPTY, "answers", body, inputs, relative, null, TEST_CFG);
    }
}
