/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.pushdown.PushdownLiteralConversion;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.Pushability;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThan;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.LessThanOrEqual;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.equalTo;

/**
 * Every type the Parquet pushdown admits, read from the elements of a list of structs. A conjunct over an element field is
 * evaluated on a block the element decoder builds, so a type the decoder does not build would quietly match nothing; the
 * cases below read one of each.
 * <p>
 * These queries are built by hand, as only the LIKE family - so only {@code KEYWORD} - translates exactly today, and
 * {@link #testOnlyKeywordReachesTheReaderThroughThePushdown} pins that down: a comparison on any of these types is a recheck,
 * which {@code PushFiltersToSource} refuses rather than drops, so none of them is mis-evaluated while the translation stays
 * where it is.
 */
public class NestedQueryFilterTypeTests extends ListReadTestCase {

    /**
     * One element type.
     *
     * @param declaration the field as the file declares it, always named {@code v}
     * @param type        the type the dataset's schema gives the element field
     * @param match       the value the conjunct matches, as the writer takes it
     * @param other       a value the conjunct does not match
     * @param literal     {@code match} as an ESQL literal of {@code type}
     */
    private record Element(String declaration, DataType type, Object match, Object other, Object literal) {}

    private static final List<Element> TYPES = List.of(
        new Element("optional int32 v;", DataType.INTEGER, 7, 9, 7),
        new Element("optional int64 v;", DataType.LONG, 7L, 9L, 7L),
        new Element("optional int64 v (INTEGER(64,false));", DataType.UNSIGNED_LONG, 7L, 9L, ParquetColumnDecoding.encodeUnsignedLong(7L)),
        new Element("optional double v;", DataType.DOUBLE, 7.5, 9.5, 7.5),
        new Element("optional binary v (STRING);", DataType.KEYWORD, "ada", "bob", new BytesRef("ada")),
        new Element("optional boolean v;", DataType.BOOLEAN, true, false, true),
        new Element("optional int64 v (TIMESTAMP(MILLIS,true));", DataType.DATETIME, 7L, 9L, 7L),
        new Element("optional int64 v (TIMESTAMP(NANOS,true));", DataType.DATE_NANOS, 7L, 9L, 7L)
    );

    public void testEachTypeIsReadFromTheElements() throws IOException {
        for (Element element : TYPES) {
            Attribute field = new ReferenceAttribute(Source.EMPTY, "items.v", element.type());
            File file = file(
                element.declaration(),
                row(value(element.match())),
                row(value(element.other())),
                row(value(null)),
                row(value(element.other()), value(element.match()))
            );

            Expression conjunct = new Equals(Source.EMPTY, field, new Literal(Source.EMPTY, element.literal(), element.type()));
            ParquetNestedQuery query = new ParquetNestedQuery(
                "items",
                List.of(new ParquetNestedQuery.Field("v", field)),
                List.of(conjunct),
                false
            );

            assertThat(element.type().typeName(), survivors(file, 4, query), equalTo(List.of(0, 3)));
        }
    }

    /**
     * The pushdown takes a {@code NESTED_ANY} out of the {@code FilterExec} only when it answers every conjunct, which is the
     * LIKE family alone. A comparison on any element type is a recheck, so the predicate stays in the remainder and the
     * planner refuses the query rather than answering it from a filter that is only a superset.
     */
    public void testOnlyKeywordReachesTheReaderThroughThePushdown() {
        ParquetFilterPushdownSupport pushdown = new ParquetFilterPushdownSupport();
        for (Element element : TYPES) {
            Attribute field = new ReferenceAttribute(Source.EMPTY, "items.v", element.type());
            Expression conjunct = new Equals(Source.EMPTY, field, new Literal(Source.EMPTY, element.literal(), element.type()));

            assertThat(element.type().typeName(), pushdown.canPush(predicate(conjunct, field)), equalTo(Pushability.RECHECK));
        }
    }

    /**
     * A bound whose literal is of another type than the element field is converted before it is stored, and the reader runs
     * what was stored. The answers below are the ones the bound has before the conversion, so a conversion that narrowed or
     * widened the bound would change them.
     */
    public void testMixedLiteralsKeepTheAnswerOfTheBound() throws IOException {
        Attribute port = new ReferenceAttribute(Source.EMPTY, "items.v", DataType.INTEGER);
        // Above Integer.MAX_VALUE, so every port is below it.
        assertBound(
            "optional int32 v;",
            new LessThanOrEqual(Source.EMPTY, port, new Literal(Source.EMPTY, 3_000_000_000L, DataType.LONG), null),
            7,
            9,
            List.of(0, 1, 3)
        );

        Attribute millis = new ReferenceAttribute(Source.EMPTY, "items.v", DataType.DATETIME);
        assertBound(
            "optional int64 v (TIMESTAMP(MILLIS,true));",
            new LessThan(Source.EMPTY, millis, new Literal(Source.EMPTY, 9_000_000L, DataType.DATE_NANOS), null),
            7L,
            9L,
            List.of(0, 3)
        );

        Attribute nanos = new ReferenceAttribute(Source.EMPTY, "items.v", DataType.DATE_NANOS);
        assertBound(
            "optional int64 v (TIMESTAMP(NANOS,true));",
            new LessThan(Source.EMPTY, nanos, new Literal(Source.EMPTY, 9L, DataType.DATETIME), null),
            7_000_000L,
            11_000_000L,
            List.of(0, 3)
        );
    }

    /** Writes {@code match} and {@code other} as the four rows the other cases use, and runs the converted {@code bound}. */
    private void assertBound(String declaration, Expression bound, Object match, Object other, List<Integer> expected) throws IOException {
        File file = file(declaration, row(value(match)), row(value(other)), row(value(null)), row(value(other), value(match)));
        Expression stored = PushdownLiteralConversion.rewrite(bound);
        Attribute field = (Attribute) bound.children().getFirst();
        ParquetNestedQuery query = new ParquetNestedQuery(
            "items",
            List.of(new ParquetNestedQuery.Field("v", field)),
            List.of(stored),
            false
        );

        assertThat(bound.toString(), survivors(file, 4, query), equalTo(expected));
    }

    // ---- helpers ----

    private static NestedPredicate predicate(Expression body, Attribute... inputs) {
        List<String> paths = Arrays.stream(inputs).map(input -> input.name().substring("items.".length())).toList();
        return new NestedPredicate(Source.EMPTY, "items", body, List.of(inputs), paths, null, TEST_CFG);
    }

    private static List<Object> row(Object... elements) {
        return Arrays.asList(elements);
    }

    /** One element holding {@code v}, or an element with no value when it is {@code null}. */
    private static Map<String, Object> value(Object v) {
        Map<String, Object> element = new HashMap<>();
        if (v != null) {
            element.put("v", v);
        }
        return element;
    }

    /** The survivors of every row group of the file, as row numbers counted from its first row. */
    private List<Integer> survivors(File file, int rows, ParquetNestedQuery query) throws IOException {
        NestedQueryFilter filter = NestedQueryFilter.of(query, file.schema(), FILE, blockFactory);
        List<Integer> kept = new ArrayList<>();
        try (
            ParquetFileReader reader = ParquetFileReader.open(
                new ParquetStorageObjectAdapter(
                    ExpansionPlanTests.storageObject(file.data()),
                    FooterByteCache.fromSettings(Settings.EMPTY),
                    NoopCircuitBreaker.INSTANCE
                ),
                PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
            )
        ) {
            long before = 0;
            for (int ordinal = 0; ordinal < reader.getRowGroups().size(); ordinal++) {
                PageReadStore rowGroup = reader.readNextRowGroup();
                long inGroup = rowGroup.getRowCount();
                filter.startRowGroup(rowGroup, ordinal, inGroup, before, null, warnings::add);
                for (int row = 0; row < inGroup; row++) {
                    if (filter.keeps(row)) {
                        kept.add((int) (before + row));
                    }
                }
                before += inGroup;
            }
            assertEquals(rows, (int) before);
        }
        return kept;
    }
}
