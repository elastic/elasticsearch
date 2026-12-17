/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.lucene.util.BytesRef;
import org.apache.parquet.column.ParquetProperties.WriterVersion;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.expression.ReferenceAttribute;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.cache.FooterByteCache;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport.PushdownResult;
import org.elasticsearch.xpack.esql.expression.function.scalar.nested.NestedPredicate;
import org.elasticsearch.xpack.esql.expression.function.scalar.string.StartsWith;
import org.elasticsearch.xpack.esql.expression.predicate.logical.And;
import org.elasticsearch.xpack.esql.expression.predicate.logical.Not;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.TEST_CFG;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * Which rows of a Parquet file a pushed {@code NESTED_ANY} keeps. The conjunction has to hold on one element, an entry
 * without an element satisfies nothing, and the survivors are compared against a loop over the same data.
 * <p>
 * Every conjunct is of the LIKE family: those are the ones the Parquet pushdown answers exactly today, and only an exact
 * translation is taken, so no other shape reaches the reader.
 */
public class NestedQueryFilterTests extends ListReadTestCase {

    private static final String FIELDS = "optional binary name (STRING); optional binary tag (STRING);";

    private static final Attribute NAME = new ReferenceAttribute(Source.EMPTY, "items.name", DataType.KEYWORD);
    private static final Attribute TAG = new ReferenceAttribute(Source.EMPTY, "items.tag", DataType.KEYWORD);
    private static final Attribute ABSENT = new ReferenceAttribute(Source.EMPTY, "items.absent", DataType.KEYWORD);

    public void testKeepsOnlyTheRowsWithAMatchingElement() throws IOException {
        File file = file(FIELDS, row(element("ada", "p")), row(element("bob", "p")), row(element("ava", "p"), element("bea", "p")));

        assertThat(survivors(file, 3, query(startsWith(NAME, "b"), NAME)), equalTo(List.of(1, 2)));
    }

    /** Two conjuncts of one predicate are satisfied by one element or by none: elements are never mixed. */
    public void testConjunctsMustHoldOnTheSameElement() throws IOException {
        File file = file(
            FIELDS,
            row(element("ada", "pin")),
            row(element("ada", "tin"), element("bob", "pin")),
            row(element("bob", "tin"), element("ada", "pin"))
        );

        Expression both = new And(Source.EMPTY, startsWith(NAME, "a"), startsWith(TAG, "p"));
        assertThat(survivors(file, 3, query(both, NAME, TAG)), equalTo(List.of(0, 2)));
    }

    public void testNoElementNeverMatches() throws IOException {
        File file = file(
            FIELDS,
            null,                       // a null list
            row(),                      // an empty list
            row((Object) null),         // a null element
            row(element(null, "p")),    // an element whose read field is null
            row(element("ada", "p"))
        );

        // Nothing to satisfy but the predicate's own body, which is true: an entry with an element is enough.
        assertThat(survivors(file, 5, query(Literal.TRUE)), equalTo(List.of(3, 4)));
        assertThat(survivors(file, 5, query(startsWith(NAME, "a"), NAME)), equalTo(List.of(4)));
    }

    /**
     * Only a negation the translation answers exactly is taken, and a body that can be null is not one: the reader cannot
     * tell a row with no match from a row with an unknown one. A body that is never null leaves the rows with no element.
     */
    public void testNegatedKeepsTheRowsWithNoElement() throws IOException {
        File file = file(FIELDS, null, row(), row((Object) null), row(element("ada", "p")));

        assertThat(survivors(file, 4, negated(Literal.TRUE)), equalTo(List.of(0, 1, 2)));
    }

    public void testNegationOfANullableBodyIsNotTaken() {
        PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(
            List.of(new Not(Source.EMPTY, predicate(startsWith(NAME, "a"), NAME)))
        );

        assertNull(result.pushedFilter());
        assertThat(result.remainder(), hasSize(1));
    }

    /** A field the file does not have reads as null in every element, which satisfies no conjunct. */
    public void testFieldMissingFromTheFileMatchesNothing() throws IOException {
        File file = file(FIELDS, row(element("ada", "p")), row(element("bob", "p")));

        assertThat(survivors(file, 2, query(startsWith(ABSENT, "a"), ABSENT)), equalTo(List.of()));
    }

    /** A field in a shape that is no value of the element is null, as an inferred column at an uncoercible type is. */
    public void testFieldInAnotherShapeMatchesNothing() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(items("repeated binary name (STRING); optional binary tag (STRING);"));
        File file = file(schema, row(element("ada", "p")), row(element("bob", "p")));

        assertThat(survivors(file, 2, query(startsWith(NAME, "a"), NAME)), equalTo(List.of()));
        assertThat(warnings, hasSize(0));
    }

    public void testFileWithoutTheListMatchesNothing() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("message m { optional binary other (STRING); }");
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        List<Group> groups = List.of(factory.newGroup().append("other", "a"), factory.newGroup().append("other", "b"));
        File file = new File(schema, write(schema, WriterVersion.PARQUET_1_0, false, 1 << 20, 1 << 20, groups));

        assertThat(survivors(file, 2, query(startsWith(NAME, "a"), NAME)), equalTo(List.of()));
        assertThat(survivors(file, 2, negated(Literal.TRUE)), equalTo(List.of(0, 1)));
    }

    /** The two-level layout has no {@code element} group: the repeated group is the element. */
    public void testTwoLevelListLayout() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(
            "message m { optional group items (LIST) { repeated group list { " + FIELDS + " } } }"
        );
        File file = file(schema, row(element("ada", "p")), row(element("bob", "p")));

        assertThat(survivors(file, 2, query(startsWith(NAME, "b"), NAME)), equalTo(List.of(1)));
    }

    /** Random lists against a loop over the same data, over the pages and row groups the writer splits them into. */
    public void testAgainstAReferenceLoop() throws IOException {
        int rowCount = between(1, 400);
        List<List<String[]>> rows = new ArrayList<>(rowCount);
        List<Object> written = new ArrayList<>(rowCount);
        for (int r = 0; r < rowCount; r++) {
            if (rarely()) {
                rows.add(null);
                written.add(null);
                continue;
            }
            List<String[]> elements = new ArrayList<>();
            List<Object> groups = new ArrayList<>();
            for (int e = between(0, 4); e > 0; e--) {
                if (rarely()) {
                    elements.add(null);
                    groups.add(null);
                    continue;
                }
                String name = randomFrom("ada", "ava", "bob", "bea");
                String tag = randomFrom("pin", "pot", "tin", "top");
                elements.add(new String[] { name, tag });
                groups.add(element(name, tag));
            }
            rows.add(elements);
            written.add(row(groups.toArray()));
        }
        String namePrefix = randomFrom("a", "b", "ad", "be", "c");
        String tagPrefix = randomFrom("p", "t", "pi", "to", "c");
        File file = smallRowGroups(MessageTypeParser.parseMessageType(items(FIELDS)), written);

        List<Integer> expected = new ArrayList<>();
        for (int r = 0; r < rowCount; r++) {
            List<String[]> elements = rows.get(r);
            if (elements == null) {
                continue;
            }
            for (String[] element : elements) {
                if (element != null && element[0].startsWith(namePrefix) && element[1].startsWith(tagPrefix)) {
                    expected.add(r);
                    break;
                }
            }
        }

        Expression body = new And(Source.EMPTY, startsWith(NAME, namePrefix), startsWith(TAG, tagPrefix));
        assertThat(survivors(file, rowCount, query(body, NAME, TAG)), equalTo(expected));
    }

    /** Predicates over one list that read different fields share the pass and each holds on an element of its own. */
    public void testQueriesOverDifferentFieldsOfOneListAreSeparateExistentials() throws IOException {
        File file = file(
            FIELDS,
            row(element("ada", "tin"), element("bob", "pin")),
            row(element("ada", "pin")),
            row(element("bob", "tin"), element("bea", "tin"))
        );

        NestedQueryFilter filter = NestedQueryFilter.of(
            List.of(query(startsWith(NAME, "a"), NAME), query(startsWith(TAG, "p"), TAG)),
            file.schema(),
            FILE,
            blockFactory
        );
        List<Integer> kept = new ArrayList<>();
        try (filter; ParquetFileReader reader = open(file)) {
            PageReadStore rowGroup = reader.readNextRowGroup();
            filter.startRowGroup(rowGroup, 0, rowGroup.getRowCount(), 0, null, warnings::add);
            for (int row = 0; row < rowGroup.getRowCount(); row++) {
                if (filter.keeps(row)) {
                    kept.add(row);
                }
            }
        }

        assertThat(kept, equalTo(List.of(0, 1)));
    }

    /** The row masks scale with the row group, so they are charged to the breaker while the filter is open. */
    public void testRowMasksAreChargedToTheBreakerUntilClosed() throws IOException {
        File file = file(FIELDS, row(element("ada", "p")), row(element("bob", "p")));

        survivors(file, 2, query(startsWith(NAME, "a"), NAME), filter -> {
            assertThat(breaker.getUsed() > 0, equalTo(true));
            filter.close();
            assertThat(breaker.getUsed(), equalTo(0L));
        });
    }

    // ---- helpers ----

    /** The survivors of every row group of the file, as row numbers counted from its first row. */
    private List<Integer> survivors(File file, int rows, ParquetNestedQuery query) throws IOException {
        return survivors(file, rows, query, filter -> {});
    }

    /** As {@link #survivors(File, int, ParquetNestedQuery)}, calling {@code beforeClose} once every row group has been read. */
    private List<Integer> survivors(File file, int rows, ParquetNestedQuery query, Consumer<NestedQueryFilter> beforeClose)
        throws IOException {
        List<Integer> kept = new ArrayList<>();
        try (
            NestedQueryFilter filter = NestedQueryFilter.of(query, file.schema(), FILE, blockFactory);
            ParquetFileReader reader = open(file)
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
            beforeClose.accept(filter);
        }
        return kept;
    }

    private static ParquetFileReader open(File file) throws IOException {
        return ParquetFileReader.open(
            new ParquetStorageObjectAdapter(
                ExpansionPlanTests.storageObject(file.data()),
                FooterByteCache.fromSettings(Settings.EMPTY),
                NoopCircuitBreaker.INSTANCE
            ),
            PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build()
        );
    }

    private static ParquetNestedQuery query(Expression body, Attribute... inputs) {
        return translate(predicate(body, inputs));
    }

    private static ParquetNestedQuery negated(Expression body, Attribute... inputs) {
        return translate(new Not(Source.EMPTY, predicate(body, inputs)));
    }

    private static ParquetNestedQuery translate(Expression predicate) {
        PushdownResult result = new ParquetFilterPushdownSupport().pushFilters(List.of(predicate));
        ParquetPushedExpressions filter = (ParquetPushedExpressions) result.pushedFilter();
        assertNotNull("the pushdown must take the predicate", filter);
        assertEquals(1, filter.nestedQueries().size());
        return filter.nestedQueries().getFirst();
    }

    private static NestedPredicate predicate(Expression body, Attribute... inputs) {
        List<String> paths = Arrays.stream(inputs).map(input -> input.name().substring("items.".length())).toList();
        return new NestedPredicate(Source.EMPTY, "items", body, List.of(inputs), paths, null, TEST_CFG);
    }

    private static Expression startsWith(Attribute field, String prefix) {
        return new StartsWith(Source.EMPTY, field, new Literal(Source.EMPTY, new BytesRef(prefix), DataType.KEYWORD));
    }

    private static List<Object> row(Object... elements) {
        return Arrays.asList(elements);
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

    /** A file whose row groups hold a handful of rows each, so that the filter has to restart on every one. */
    private static File smallRowGroups(MessageType schema, List<Object> rows) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ExpansionPlanTests.outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withPageSize(randomFrom(64, 512, 1 << 20))
                .withRowGroupSize((long) randomFrom(256, 4096, 1 << 20))
                .withDictionaryEncoding(randomBoolean())
                .withWriterVersion(randomFrom(WriterVersion.values()))
                .build()
        ) {
            for (Group row : groups(schema, rows.toArray())) {
                writer.write(row);
            }
        }
        return new File(schema, bytes.toByteArray());
    }
}
