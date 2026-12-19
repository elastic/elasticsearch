/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources.spi;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.ElementType;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.topn.SharedNumericThreshold;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.IntConsumer;

import static org.elasticsearch.xpack.esql.EsqlTestUtils.elementOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * The behaviour of {@link FormatReader#withExpansion} that every format must share. A subclass writes each test's rows as a
 * file of its format and supplies a reader of that format. The planner tests run the same cases against a reader that
 * expands in memory. So the formats and the planner are checked against one description of the contract.
 * <p>
 * Every file has the columns of {@link #FILE_SCHEMA}: {@code id}, {@code name} and {@code items}. {@code items} is a list of
 * structs with the children {@code qty}, {@code sku} and {@code tags}, where {@code tags} is a list of keywords. A test can
 * ask for a file where {@code items} has another {@link ItemsShape}.
 */
public abstract class ExpansionContractTestCase extends ESTestCase {

    /** The columns of every file the tests describe. */
    public static final List<DatasetField> FILE_SCHEMA = List.of(
        DatasetField.value("id", DataType.LONG, false),
        DatasetField.value("name", DataType.KEYWORD, true),
        DatasetField.list(
            "items",
            true,
            DatasetField.struct(
                "element",
                true,
                Map.of(
                    "qty",
                    DatasetField.value("qty", DataType.LONG, true),
                    "sku",
                    DatasetField.value("sku", DataType.KEYWORD, true),
                    "tags",
                    DatasetField.list("tags", true, DatasetField.value("element", DataType.KEYWORD, true))
                )
            )
        )
    );

    /** A child that a column to expand can ask for, but that no file has. */
    private static final DatasetField COLOR = DatasetField.value("color", DataType.KEYWORD, true);

    /** One element of {@code items}. A null child is a missing value. */
    public record Element(@Nullable Long qty, @Nullable String sku, @Nullable List<String> tags) {
        /** An element whose {@code tags} is null. */
        public Element(@Nullable Long qty, @Nullable String sku) {
            this(qty, sku, null);
        }
    }

    /** One row of a file. {@code items} is null for a null list. A null entry in it is a null element. */
    public record Row(long id, @Nullable String name, @Nullable List<Element> items) {}

    /** A new reader of this format, as the registry would hand it out. Each test closes it. */
    protected abstract FormatReader newReader() throws IOException;

    /** What a file has under the name {@code items}. */
    public enum ItemsShape {
        /** The list of structs of {@link #FILE_SCHEMA}. */
        LIST_OF_STRUCTS,
        /** No column {@code items}: the file has {@code id} and {@code name} only. */
        ABSENT,
        /** A keyword column {@code items}: {@code "x"} for a row whose {@link Row#items()} is not null, else null. */
        KEYWORD,
        /**
         * The list of structs of {@link #FILE_SCHEMA}, and after it a fourth, top-level keyword column whose name is
         * literally {@code items.qty}, holding {@link #TOP_LEVEL_ITEMS_QTY} in every row.
         */
        LIST_OF_STRUCTS_AND_DOTTED_COLUMN
    }

    /** The value of the top-level column {@code items.qty} in a file of shape {@link ItemsShape#LIST_OF_STRUCTS_AND_DOTTED_COLUMN}. */
    public static final String TOP_LEVEL_ITEMS_QTY = "top";

    /** Writes {@code rows} as a file of this format, with {@code id}, {@code name}, and {@code items} shaped as {@code shape}. */
    protected abstract StorageObject writeFile(List<Row> rows, ItemsShape shape) throws IOException;

    /** The warnings the reader gives when it reads a file whose {@code items} has this shape. A reader may give none. */
    protected List<String> warningsFor(ItemsShape shape) {
        return List.of();
    }

    /** Writes {@code rows} as a file of this format with the columns of {@link #FILE_SCHEMA}. */
    protected final StorageObject writeFile(List<Row> rows) throws IOException {
        return writeFile(rows, ItemsShape.LIST_OF_STRUCTS);
    }

    /**
     * The context of every read. A format that needs more than the projection, the row limit and the read schema
     * overrides this to add it, and must keep {@code batchSize}.
     *
     * @param readSchema {@code null} unless a test passes one
     */
    protected FormatReadContext readContext(List<String> projection, int rowLimit, @Nullable List<DatasetField> readSchema, int batchSize) {
        return FormatReadContext.builder()
            .projectedColumns(projection)
            .batchSize(batchSize)
            .rowLimit(rowLimit)
            .readSchema(readSchema)
            .build();
    }

    /** A block factory that charges no breaker, for formats that need one. */
    protected static BlockFactory blockFactory() {
        return BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE).breaker(NoopCircuitBreaker.INSTANCE).build();
    }

    /** {@code items} with only the given children. Each is {@code qty}, {@code sku}, or {@code color}, which no file has. */
    protected static DatasetField items(String... children) {
        Map<String, DatasetField> fields = new HashMap<>();
        for (String child : children) {
            DatasetField field = switch (child) {
                case "qty", "sku" -> elementOf(FILE_SCHEMA.get(2)).children().get(child);
                case "color" -> COLOR;
                default -> throw new IllegalArgumentException("no child [" + child + "]");
            };
            fields.put(child, field);
        }
        return DatasetField.list("items", true, DatasetField.struct("element", true, fields));
    }

    protected static Element element(@Nullable Long qty, @Nullable String sku) {
        return new Element(qty, sku);
    }

    /** A list that may hold a null element, which {@link List#of} rejects. */
    protected static List<Element> elements(Element... elements) {
        return Arrays.asList(elements);
    }

    public void testOneRowPerElementRepeatingTheOtherColumns() throws IOException {
        StorageObject file = writeFile(
            List.of(new Row(1, "a", elements(element(10L, "x"), element(20L, "y"))), new Row(2, "b", elements(element(30L, "z"))))
        );
        assertEquals(
            List.of(List.of(1L, "a", 10L), List.of(1L, "a", 20L), List.of(2L, "b", 30L)),
            readExpanded(file, items("qty"), List.of("id", "name", "items.qty"), FormatReader.NO_LIMIT)
        );
    }

    public void testNullAndEmptyListEachGiveOneRowWithNullChildren() throws IOException {
        StorageObject file = writeFile(
            List.of(new Row(1, "a", null), new Row(2, "b", elements()), new Row(3, "c", elements(element(5L, "q"))))
        );
        assertEquals(
            List.of(row(1L, null, null), row(2L, null, null), row(3L, 5L, "q")),
            readExpanded(file, items("qty", "sku"), List.of("id", "items.qty", "items.sku"), FormatReader.NO_LIMIT)
        );
    }

    public void testNullElementGivesARowWithNullChildren() throws IOException {
        StorageObject file = writeFile(List.of(new Row(1, "a", elements(element(1L, "p"), null, element(3L, "r")))));
        assertEquals(
            List.of(row(1L, 1L, "p"), row(1L, null, null), row(1L, 3L, "r")),
            readExpanded(file, items("qty", "sku"), List.of("id", "items.qty", "items.sku"), FormatReader.NO_LIMIT)
        );
    }

    public void testMissingChildValueIsNull() throws IOException {
        StorageObject file = writeFile(List.of(new Row(1, "a", elements(element(null, "p"), element(2L, null)))));
        assertEquals(
            List.of(row(1L, null, "p"), row(1L, 2L, null)),
            readExpanded(file, items("qty", "sku"), List.of("id", "items.qty", "items.sku"), FormatReader.NO_LIMIT)
        );
    }

    public void testRowLimitCountsExpandedRowsAndCanEndInsideARow() throws IOException {
        StorageObject file = writeFile(
            List.of(
                new Row(1, "a", elements(element(1L, "p"), element(2L, "q"), element(3L, "r"))),
                new Row(2, "b", elements(element(4L, "s"), element(5L, "t")))
            )
        );
        List<String> projection = List.of("id", "items.qty");
        assertEquals(List.of(List.of(1L, 1L), List.of(1L, 2L)), readExpanded(file, items("qty"), projection, 2));
        assertEquals(
            List.of(List.of(1L, 1L), List.of(1L, 2L), List.of(1L, 3L), List.of(2L, 4L)),
            readExpanded(file, items("qty"), projection, 4)
        );
    }

    public void testOnlyTheRequestedChildrenInProjectionOrderAndAMissingChildIsNull() throws IOException {
        StorageObject file = writeFile(List.of(new Row(1, "a", elements(element(10L, "x"), element(20L, "y")))));
        assertEquals(
            List.of(row("x", "a", null, 10L), row("y", "a", null, 20L)),
            readExpanded(
                file,
                items("sku", "qty", "color"),
                List.of("items.sku", "name", "items.color", "items.qty"),
                FormatReader.NO_LIMIT
            )
        );
    }

    public void testNoChildrenAndNoElementColumnStillGiveOneRowPerElement() throws IOException {
        StorageObject file = writeFile(
            List.of(
                new Row(1, "a", elements(element(1L, "p"), element(2L, "q"), element(3L, "r"))),
                new Row(2, "b", null),
                new Row(3, "c", elements(element(4L, "s")))
            )
        );
        assertEquals(5, readExpanded(file, items(), List.of(), FormatReader.NO_LIMIT).size());
        assertEquals(
            List.of(List.of(1L), List.of(1L), List.of(1L), List.of(2L), List.of(3L)),
            readExpanded(file, items(), List.of("id"), FormatReader.NO_LIMIT)
        );
    }

    /**
     * A pushed filter on another column keeps or drops a file row together with all its elements. A format that applies the
     * filter itself ({@link FilterPushdownSupport.Pushability#YES}) returns exactly the elements of the matching rows. A format
     * that only uses it to skip data ({@link FilterPushdownSupport.Pushability#RECHECK}) may return more. The engine then
     * applies the filter again above the read, and this test does the same. After that, each matching row must have all its
     * elements, and no other row may remain. The test is skipped only for a format that takes no such filter.
     */
    public void testPushedFilterOnAnotherColumnRemovesARowWithItsElements() throws IOException {
        StorageObject file = writeFile(
            List.of(
                new Row(1, "a", elements(element(1L, "p"), element(2L, "q"))),
                new Row(2, "b", elements(element(3L, "r"), element(4L, "s"))),
                new Row(3, "c", elements(element(5L, "t")))
            )
        );
        FieldAttribute id = new FieldAttribute(
            Source.EMPTY,
            "id",
            new EsField("id", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Expression idIsTwo = new Equals(Source.EMPTY, id, new Literal(Source.EMPTY, 2L, DataType.LONG));
        List<List<Object>> expected = List.of(List.of(2L, 3L), List.of(2L, 4L));
        try (FormatReader reader = newReader()) {
            FilterPushdownSupport support = reader.filterPushdownSupport();
            FilterPushdownSupport.Pushability pushability = support == null
                ? FilterPushdownSupport.Pushability.NO
                : support.canPush(idIsTwo);
            assumeTrue("the format takes no filter of this shape", pushability != FilterPushdownSupport.Pushability.NO);
            Object pushed = support.pushFilters(List.of(idIsTwo)).pushedFilter();
            assertNotNull(pushed);
            try (
                FormatReader filtered = reader.withPushedFilter(pushed);
                FormatReader expanding = filtered.withExpansion(List.of(items("qty")))
            ) {
                List<List<Object>> rows = read(expanding, file, List.of("id", "items.qty"), FormatReader.NO_LIMIT);
                List<List<Object>> rechecked = rows.stream().filter(r -> Long.valueOf(2L).equals(r.get(0))).toList();
                assertEquals(expected, rechecked);
                if (pushability == FilterPushdownSupport.Pushability.YES) {
                    assertEquals(expected, rows);
                }
            }
        }
    }

    public void testAFileWithoutTheColumnGivesOneRowPerFileRowWithNullChildren() throws IOException {
        List<Row> rows = List.of(new Row(1, "a", elements(element(1L, "p"), element(2L, "q"))), new Row(2, "b", null));
        for (ItemsShape shape : List.of(ItemsShape.ABSENT, ItemsShape.KEYWORD)) {
            StorageObject file = writeFile(rows, shape);
            assertEquals(
                shape.toString(),
                List.of(row(1L, "a", null), row(2L, "b", null)),
                readExpanded(file, items("qty"), List.of("id", "name", "items.qty"), FormatReader.NO_LIMIT)
            );
            List<String> warnings = warningsFor(shape);
            if (warnings.isEmpty() == false) {
                assertWarnings(warnings.toArray(String[]::new));
            }
        }
    }

    /** A read schema may list a child under another type. The child keeps the type given by the column to expand. */
    public void testAChildHasTheTypeOfTheDescriptionNotOfTheReadSchema() throws IOException {
        StorageObject file = writeFile(List.of(new Row(1, "a", elements(element(10L, "x"), element(20L, "y")))));
        List<DatasetField> readSchema = List.of(FILE_SCHEMA.get(0), DatasetField.value("items.qty", DataType.KEYWORD, true));
        try (FormatReader reader = newReader(); FormatReader expanding = reader.withExpansion(List.of(items("qty")))) {
            assertEquals(
                List.of(List.of(1L, 10L), List.of(1L, 20L)),
                read(expanding, file, List.of("id", "items.qty"), FormatReader.NO_LIMIT, readSchema)
            );
        }
    }

    /**
     * The batch size counts the rows after expanding. A page may end early, at the end of a file row or of a block of the
     * file, so only its largest size is fixed.
     */
    public void testBatchSizeCountsExpandedRows() throws IOException {
        StorageObject file = writeFile(
            List.of(
                new Row(1, "a", elements(element(1L, "p"), element(2L, "q"), element(3L, "r"))),
                new Row(2, "b", elements(element(4L, "s"))),
                new Row(3, "c", elements(element(5L, "t"), element(6L, "u"), element(7L, "v"), element(8L, "w")))
            )
        );
        int batchSize = randomIntBetween(1, 2);
        List<Integer> pageSizes = new ArrayList<>();
        try (FormatReader reader = newReader(); FormatReader expanding = reader.withExpansion(List.of(items("qty")))) {
            assertEquals(
                List.of(
                    List.of(1L, 1L),
                    List.of(1L, 2L),
                    List.of(1L, 3L),
                    List.of(2L, 4L),
                    List.of(3L, 5L),
                    List.of(3L, 6L),
                    List.of(3L, 7L),
                    List.of(3L, 8L)
                ),
                read(expanding, file, List.of("id", "items.qty"), FormatReader.NO_LIMIT, batchSize, pageSizes::add)
            );
        }
        for (int pageSize : pageSizes) {
            assertThat(pageSizes.toString(), pageSize, lessThanOrEqualTo(batchSize));
        }
    }

    /**
     * A name below the expanded column reads the element's child, even when the file has a top-level column of that name.
     * Read without an expansion, the same name gives that top-level column, which shows the file has it.
     */
    public void testANameBelowTheColumnNeverReadsATopLevelColumnOfThatName() throws IOException {
        StorageObject file = writeFile(
            List.of(new Row(1, "a", elements(element(10L, "x"), element(20L, "y"))), new Row(2, "b", elements(element(30L, "z")))),
            ItemsShape.LIST_OF_STRUCTS_AND_DOTTED_COLUMN
        );
        try (FormatReader reader = newReader()) {
            assertEquals(
                List.of(List.of(1L, TOP_LEVEL_ITEMS_QTY), List.of(2L, TOP_LEVEL_ITEMS_QTY)),
                read(reader, file, List.of("id", "items.qty"), FormatReader.NO_LIMIT)
            );
        }
        assertEquals(
            List.of(List.of(1L, 10L), List.of(1L, 20L), List.of(2L, 30L)),
            readExpanded(file, items("qty"), List.of("id", "items.qty"), FormatReader.NO_LIMIT)
        );
    }

    public void testTheExpandedColumnItselfInTheProjectionIsRefused() throws IOException {
        StorageObject file = writeFile(List.of(new Row(1, "a", elements(element(1L, "p")))));
        expectThrows(IllegalStateException.class, () -> readExpanded(file, items("qty"), List.of("id", "items"), FormatReader.NO_LIMIT));
    }

    public void testASecondCallReplacesTheFirst() throws IOException {
        StorageObject file = writeFile(List.of(new Row(1, "a", elements(element(1L, "p"), element(2L, "q")))));
        try (
            FormatReader reader = newReader();
            FormatReader first = reader.withExpansion(List.of(items("qty")));
            FormatReader second = first.withExpansion(List.of(items("sku")))
        ) {
            assertEquals(
                List.of(List.of(1L, "p"), List.of(1L, "q")),
                read(second, file, List.of("id", "items.sku"), FormatReader.NO_LIMIT)
            );
        }
    }

    public void testAnEmptyListAfterAnExpansionReadsTheFileRows() throws IOException {
        StorageObject file = writeFile(List.of(new Row(1, "a", elements(element(1L, "p"), element(2L, "q")))));
        try (
            FormatReader reader = newReader();
            FormatReader expanding = reader.withExpansion(List.of(items("qty")));
            FormatReader cleared = expanding.withExpansion(List.of())
        ) {
            assertEquals(List.of(List.of(1L, "a")), read(cleared, file, List.of("id", "name"), FormatReader.NO_LIMIT));
        }
    }

    /**
     * The file source sets the expansion on its base reader. For each file it then sets a pushed filter, a dynamic threshold
     * when the reader takes one, the read config, the block factory and the schema, in that order. Every one of those copies
     * must keep the expansion. The filter and the threshold here keep every row, so only a lost expansion changes the rows.
     */
    public void testLaterSettingsKeepTheExpansion() throws IOException {
        StorageObject file = writeFile(
            List.of(new Row(1, "a", elements(element(10L, "x"), element(20L, "y"))), new Row(1, "b", elements(element(30L, "z"))))
        );
        FieldAttribute id = new FieldAttribute(
            Source.EMPTY,
            "id",
            new EsField("id", DataType.LONG, Map.of(), true, EsField.TimeSeriesFieldType.NONE)
        );
        Expression idIsOne = new Equals(Source.EMPTY, id, new Literal(Source.EMPTY, 1L, DataType.LONG));
        SharedNumericThreshold channel = new SharedNumericThreshold.Supplier(true, false).get();
        try (
            DynamicThreshold noBound = new DynamicThreshold("id", ElementType.LONG, true, false, channel);
            FormatReader reader = newReader();
            FormatReader expanding = reader.withExpansion(List.of(items("qty")));
            FormatReader filtered = expanding.withPushedFilter(pushedFilter(expanding, idIsOne));
            FormatReader thresholded = filtered instanceof DynamicThresholdAware aware ? aware.withDynamicThreshold(noBound) : filtered;
            FormatReader stamped = thresholded.withReadConfig("config");
            FormatReader bound = stamped.withBlockFactory(blockFactory());
            FormatReader withSchema = bound.withSchema(FILE_SCHEMA)
        ) {
            assertEquals(
                List.of(List.of(1L, 10L), List.of(1L, 20L), List.of(1L, 30L)),
                read(withSchema, file, List.of("id", "items.qty"), FormatReader.NO_LIMIT)
            );
        }
    }

    /** The filter the format makes of {@code filter}, or {@code null} when it takes none, as the file source sets then. */
    @Nullable
    private static Object pushedFilter(FormatReader reader, Expression filter) {
        FilterPushdownSupport support = reader.filterPushdownSupport();
        if (support == null || support.canPush(filter) == FilterPushdownSupport.Pushability.NO) {
            return null;
        }
        return support.pushFilters(List.of(filter)).pushedFilter();
    }

    public void testMoreThanOneColumnIsRefused() throws IOException {
        try (FormatReader reader = newReader()) {
            expectThrows(IllegalArgumentException.class, () -> reader.withExpansion(List.of(items("qty"), items("sku"))));
        }
    }

    public void testAColumnThatIsNotAListOfStructsIsRefused() throws IOException {
        DatasetField listOfLongs = DatasetField.list("items", true, DatasetField.value("element", DataType.LONG, true));
        try (FormatReader reader = newReader()) {
            expectThrows(IllegalArgumentException.class, () -> reader.withExpansion(List.of(listOfLongs)));
        }
    }

    public void testAnElementFieldThatIsAListIsRefused() throws IOException {
        DatasetField tags = DatasetField.list("tags", true, DatasetField.value("element", DataType.KEYWORD, true));
        DatasetField column = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("tags", tags)));
        try (FormatReader reader = newReader()) {
            expectThrows(IllegalArgumentException.class, () -> reader.withExpansion(List.of(column)));
        }
    }

    public void testTwoElementFieldsOfOnePathAreRefused() throws IOException {
        DatasetField a = DatasetField.struct("a", true, Map.of("b", DatasetField.value("b", DataType.LONG, true)));
        DatasetField dotted = DatasetField.value("a.b", DataType.LONG, true);
        DatasetField column = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of("a", a, "a.b", dotted)));
        try (FormatReader reader = newReader()) {
            expectThrows(IllegalArgumentException.class, () -> reader.withExpansion(List.of(column)));
        }
    }

    /**
     * A projection that names a field below the column to expand that the column does not describe is refused. Here that is
     * {@code items.sku}, a field the file's elements have. Reading it as null, or from a file column of that name, would give
     * a wrong answer without a word. A described field that the file lacks is another case: it reads null.
     */
    public void testANameBelowTheColumnThatTheDescriptionDoesNotHoldIsRefused() throws IOException {
        StorageObject file = writeFile(List.of(new Row(1, "a", elements(element(10L, "x")))));
        IllegalStateException e = expectThrows(
            IllegalStateException.class,
            () -> readExpanded(file, items("qty"), List.of("id", "items.qty", "items.sku"), FormatReader.NO_LIMIT)
        );
        assertThat(e.getMessage(), containsString("items.sku"));
        assertThat("names the column to expand too", e.getMessage().replace("items.sku", ""), containsString("items"));
    }

    public void testNoColumnsReadsTheFileRowsUnchanged() throws IOException {
        StorageObject file = writeFile(
            List.of(new Row(1, "a", elements(element(1L, "p"), element(2L, "q"))), new Row(2, "b", null), new Row(3, "c", elements()))
        );
        try (FormatReader reader = newReader()) {
            FormatReader unchanged = reader.withExpansion(List.of());
            assertSame(reader, unchanged);
            assertEquals(
                List.of(List.of(1L, "a"), List.of(2L, "b"), List.of(3L, "c")),
                read(unchanged, file, List.of("id", "name"), FormatReader.NO_LIMIT)
            );
        }
    }

    /** Reads {@code file} with a reader of this format that expands {@code column}. */
    protected final List<List<Object>> readExpanded(StorageObject file, DatasetField column, List<String> projection, int rowLimit)
        throws IOException {
        try (FormatReader reader = newReader(); FormatReader expanding = reader.withExpansion(List.of(column))) {
            return read(expanding, file, projection, rowLimit);
        }
    }

    /** Every row {@code reader} returns, with one value per projected column. A keyword is a {@link String}. */
    protected final List<List<Object>> read(FormatReader reader, StorageObject file, List<String> projection, int rowLimit)
        throws IOException {
        return read(reader, file, projection, rowLimit, null);
    }

    /**
     * Like {@link #read(FormatReader, StorageObject, List, int)}, with a read schema in the read's context. The batch size
     * is random and small.
     */
    protected final List<List<Object>> read(
        FormatReader reader,
        StorageObject file,
        List<String> projection,
        int rowLimit,
        @Nullable List<DatasetField> readSchema
    ) throws IOException {
        int batchSize = randomIntBetween(1, 3);
        return read(reader, file, projection, readContext(projection, rowLimit, readSchema, batchSize), size -> {});
    }

    /** Like {@link #read(FormatReader, StorageObject, List, int)}, with a fixed batch size. Each page's size goes to {@code pageSizes}. */
    protected final List<List<Object>> read(
        FormatReader reader,
        StorageObject file,
        List<String> projection,
        int rowLimit,
        int batchSize,
        IntConsumer pageSizes
    ) throws IOException {
        return read(reader, file, projection, readContext(projection, rowLimit, null, batchSize), pageSizes);
    }

    private static List<List<Object>> read(
        FormatReader reader,
        StorageObject file,
        List<String> projection,
        FormatReadContext context,
        IntConsumer pageSizes
    ) throws IOException {
        List<List<Object>> rows = new ArrayList<>();
        try (CloseableIterator<Page> pages = reader.read(file, context)) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    pageSizes.accept(page.getPositionCount());
                    assertEquals("one block per projected column", projection.size(), page.getBlockCount());
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        List<Object> row = new ArrayList<>(projection.size());
                        for (int b = 0; b < page.getBlockCount(); b++) {
                            row.add(value(page.getBlock(b), p));
                        }
                        rows.add(row);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return rows;
    }

    private static Object value(Block block, int position) {
        Object value = BlockUtils.toJavaObject(block, position);
        return value instanceof BytesRef bytes ? bytes.utf8ToString() : value;
    }

    /** A row of values that may hold nulls, which {@link List#of} rejects. */
    protected static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }
}
