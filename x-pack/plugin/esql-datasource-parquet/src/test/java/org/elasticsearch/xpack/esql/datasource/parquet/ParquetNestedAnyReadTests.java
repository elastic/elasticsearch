/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.PushdownResult;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.equalTo;

/**
 * A whole Parquet read with a {@code NESTED_ANY} pushed into it: the reader has to read the list's elements although no
 * column of the list is projected, and drop the rows no element satisfies before the projected columns are decoded.
 */
public class ParquetNestedAnyReadTests extends ListReadTestCase {

    private static final String SCHEMA = """
        message m {
          optional int64 id;
          optional binary label (STRING);
          optional group items (LIST) {
            repeated group list {
              optional group element {
                optional binary name (STRING);
                optional binary tag (STRING);
              }
            }
          }
        }
        """;

    private static final Attribute NAME = new ReferenceAttribute(Source.EMPTY, "items.name", DataType.KEYWORD);
    private static final Attribute TAG = new ReferenceAttribute(Source.EMPTY, "items.tag", DataType.KEYWORD);
    private static final Attribute LABEL = new ReferenceAttribute(Source.EMPTY, "label", DataType.KEYWORD);

    public void testOnlyTheRowsWithAMatchingElementAreEmitted() throws IOException {
        byte[] data = file(row(0, element("ada", "p")), row(1, element("bob", "p")), row(2, element("ada", "p"), element("bob", "p")));

        assertThat(read(data, pushed(startsWith(NAME, "b"), NAME), NO_LIMIT), equalTo(List.of(1L, 2L)));
    }

    public void testConjunctsMustHoldOnTheSameElement() throws IOException {
        byte[] data = file(
            row(0, element("ada", "pin")),
            row(1, element("ada", "tin"), element("bob", "pin")),
            row(2, element("ada", "pin"))
        );

        Expression both = new And(Source.EMPTY, startsWith(NAME, "a"), startsWith(TAG, "p"));
        assertThat(read(data, pushed(both, NAME, TAG), NO_LIMIT), equalTo(List.of(0L, 2L)));
    }

    public void testRowsWithoutElementsAreDropped() throws IOException {
        byte[] data = file(row(0), row(1, (Object) null), row(2, element("ada", "p")), row(3, element(null, "p")));

        assertThat(read(data, pushed(startsWith(NAME, "a"), NAME), NO_LIMIT), equalTo(List.of(2L)));
    }

    /** The limit counts the rows the predicate keeps, not the rows the file holds. */
    public void testLimitCountsSurvivors() throws IOException {
        List<Object> rows = new ArrayList<>();
        for (int id = 0; id < 50; id++) {
            rows.add(row(id, element(id % 2 == 0 ? "ada" : "bob", "p")));
        }
        byte[] data = file(rows.toArray());

        assertThat(read(data, pushed(startsWith(NAME, "a"), NAME), 3), equalTo(List.of(0L, 2L, 4L)));
    }

    /** A NESTED_ANY beside an ordinary conjunct: both are pushed, and the reader has to answer both. */
    public void testBesideAnOrdinaryPushedConjunct() throws IOException {
        byte[] data = file(
            row(0, "keep", element("ada", "p")),
            row(1, "skip", element("ada", "p")),
            row(2, "keep", element("bob", "p")),
            row(3, "keep", element("ada", "p"))
        );

        PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(
            List.of(predicate(startsWith(NAME, "a"), NAME), startsWith(LABEL, "k"))
        );
        ParquetPushedExpressions filter = (ParquetPushedExpressions) result.pushedFilter();
        assertEquals(1, filter.nestedQueries().size());
        assertEquals(1, filter.expressions().size());
        assertThat(read(data, filter, NO_LIMIT), equalTo(List.of(0L, 3L)));
    }

    /** Two predicates over the same element column each read it from the start, and each keeps its own existential result. */
    public void testTwoPredicatesOverTheSameFieldAreIndependent() throws IOException {
        byte[] data = file(
            row(0, element("ada", "p"), element("bob", "p")),
            row(1, element("ada", "p")),
            row(2, element("bob", "p")),
            row(3, element("bea", "p"), element("ava", "p"))
        );

        PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(
            List.of(predicate(startsWith(NAME, "a"), NAME), predicate(startsWith(NAME, "b"), NAME))
        );
        ParquetPushedExpressions filter = (ParquetPushedExpressions) result.pushedFilter();
        assertEquals(2, filter.nestedQueries().size());
        assertThat(read(data, filter, NO_LIMIT), equalTo(List.of(0L, 3L)));
    }

    /** A field in a shape the query cannot read matches nothing, and the response says so rather than only the node log. */
    public void testUnreadableFieldIsReportedToTheWarningSink() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message m { optional int64 id; optional binary label (STRING); optional group items (LIST) { repeated group list {"
                + " optional group element { repeated binary name (STRING); optional binary tag (STRING); } } } }"
        );
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        Group row = factory.newGroup().append("id", 0L).append("label", "keep");
        row.addGroup("items").addGroup(0).addGroup("element").append("name", "ada").append("tag", "p");
        byte[] data = write(schema, WriterVersion.PARQUET_1_0, false, 1 << 20, 1 << 20, List.of(row));

        assertThat(read(data, pushed(startsWith(NAME, "a"), NAME), NO_LIMIT), equalTo(List.of()));
        assertThat(readWarnings.stream().anyMatch(warning -> warning.contains("items.name")), equalTo(true));
    }

    /** The per-file re-mint of a drifted file re-pushes the expressions alone; the predicates must not be lost with it. */
    public void testReMintedFilterKeepsThePredicates() throws IOException {
        byte[] data = file(row(0, element("ada", "p")), row(1, element("bob", "p")));

        ParquetFormatReader reader = new ParquetFormatReader(blockFactory, true).withPushedFilter(pushed(startsWith(NAME, "a"), NAME));
        ParquetFormatReader reMinted = reader.withPushedFilter(new ParquetPushedExpressions(List.of()));

        assertThat(read(reMinted, data, NO_LIMIT), equalTo(List.of(0L)));
        assertThat(read(reader.withPushedFilter(null), data, NO_LIMIT), equalTo(List.of(0L)));
    }

    // ---- helpers ----

    private static final int NO_LIMIT = -1;

    private final List<String> readWarnings = new ArrayList<>();

    private List<Long> read(byte[] data, ParquetPushedExpressions filter, int limit) throws IOException {
        return read(new ParquetFormatReader(blockFactory, true).withPushedFilter(filter), data, limit);
    }

    private List<Long> read(ParquetFormatReader reader, byte[] data, int limit) throws IOException {
        FormatReadContext context = FormatReadContext.builder()
            .projectedColumns(List.of("id"))
            .batchSize(between(1, 16))
            .informationalWarningSink(readWarnings::add)
            .build();
        if (limit != NO_LIMIT) {
            context = context.withRowLimit(limit);
        }
        List<Long> ids = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader.read(ExpansionPlanTests.storageObject(data), context)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    LongBlock block = (LongBlock) page.getBlock(0);
                    for (int position = 0; position < block.getPositionCount(); position++) {
                        ids.add(block.getLong(block.getFirstValueIndex(position)));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    private static ParquetPushedExpressions pushed(Expression body, Attribute... inputs) {
        PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(List.of(predicate(body, inputs)));
        ParquetPushedExpressions filter = (ParquetPushedExpressions) result.pushedFilter();
        assertNotNull("the pushdown must take the predicate", filter);
        return filter;
    }

    private static NestedPredicate predicate(Expression body, Attribute... inputs) {
        List<String> paths = Arrays.stream(inputs).map(input -> input.name().substring("items.".length())).toList();
        return new NestedPredicate(Source.EMPTY, "items", body, List.of(inputs), paths, null, TEST_CFG);
    }

    private static Expression startsWith(Attribute field, String prefix) {
        return new StartsWith(Source.EMPTY, field, new Literal(Source.EMPTY, new BytesRef(prefix), DataType.KEYWORD));
    }

    private static List<Object> row(long id, Object... elements) {
        return row(id, "keep", elements);
    }

    /** The row's id and label, then its elements: {@code null} for a null one and none at all for a null list. */
    private static List<Object> row(long id, String label, Object... elements) {
        List<Object> row = new ArrayList<>(elements.length + 2);
        row.add(id);
        row.add(label);
        row.addAll(Arrays.asList(elements));
        return row;
    }

    private static Map<String, Object> element(String name, String tag) {
        Map<String, Object> element = new HashMap<>();
        if (name != null) {
            element.put("name", name);
        }
        if (tag != null) {
            element.put("tag", tag);
        }
        return element;
    }

    private static byte[] file(Object... rows) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        List<Group> groups = new ArrayList<>(rows.length);
        for (Object row : rows) {
            List<?> values = (List<?>) row;
            Group group = factory.newGroup().append("id", (Long) values.get(0)).append("label", (String) values.get(1));
            if (values.size() > 2) {
                Group items = group.addGroup("items");
                for (Object element : values.subList(2, values.size())) {
                    Group entry = items.addGroup(0);
                    if (element != null) {
                        Group fields = entry.addGroup("element");
                        ((Map<?, ?>) element).forEach((name, value) -> append(fields, (String) name, value));
                    }
                }
            }
            groups.add(group);
        }
        return write(schema, randomFrom(WriterVersion.values()), randomBoolean(), randomFrom(64, 512, 1 << 20), 1 << 20, groups);
    }
}
