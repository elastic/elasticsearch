/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.compute.operator.DriverContext;
import org.elasticsearch.compute.operator.SourceOperator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.FieldAttribute;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.tree.Source;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.core.type.EsField;
import org.elasticsearch.xpack.esql.datasources.glob.GlobExpander;
import org.elasticsearch.xpack.esql.datasources.spi.AdmissionTracker;
import org.elasticsearch.xpack.esql.datasources.spi.ColumnExtractorAware;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase.Element;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase.Row;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.FileList;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceOperatorContext;
import org.elasticsearch.xpack.esql.datasources.spi.StorageChildren;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProvider;
import org.elasticsearch.xpack.esql.datasources.spi.StorageProviderFactory;
import org.elasticsearch.xpack.esql.datasources.spi.StripeColumnScope;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;

import java.io.IOException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.itemsWithQty;
import static org.elasticsearch.xpack.esql.datasources.ExpandedColumnsFixtures.listOfStructs;
import static org.hamcrest.Matchers.not;

/**
 * Tests how {@link FileSourceFactory#operatorFactory()} hands columns to expand to the reader. Three things around that call
 * would otherwise treat element rows as file rows: the pruning conditions, the statistics a read harvests, and a read of no
 * column at all. The reader is the in-memory one that expands, wrapped to record what it was given.
 */
public class FileSourceFactoryExpansionTests extends ESTestCase {

    private static final BlockFactory BLOCK_FACTORY = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();
    private static final StoragePath PATH = StoragePath.of("s3://bucket/data.mem");

    /** {@code items} with only {@code qty}, as the scan passes it on. */
    private static final DatasetField ITEMS_QTY = itemsWithQty(DataType.LONG);
    /** {@code items} with an empty element, as a scan narrowed to no element field passes it on. */
    private static final DatasetField ITEMS_NONE = DatasetField.list("items", true, DatasetField.struct("element", true, Map.of()));

    private static final List<Row> ROWS = List.of(
        new Row(1, "a", Arrays.asList(new Element(10L, "x"), new Element(20L, "y"))),
        new Row(2, "b", null),
        new Row(3, "c", Arrays.asList(new Element(30L, "z")))
    );

    private final FieldAttribute id = field("id", DataType.LONG);
    private final FieldAttribute qty = field("items.qty", DataType.LONG);

    public void testTheReaderIsGivenTheColumnWithTheProjectionFilterAndLimit() throws IOException {
        Recording recording = new Recording();
        Object pushed = keepIdOne();
        SourceOperatorContext context = context(List.of(id, qty)).expandedColumns(List.of(ITEMS_QTY))
            .pushedFilter(pushed)
            .rowLimit(10)
            .build();

        List<List<Object>> rows = drive(factory(recording, false), context);

        assertEquals(List.of(List.of(ITEMS_QTY)), recording.expansions);
        ExpansionRequest.of(recording.expansions.getFirst().getFirst());
        assertEquals(pushed, recording.pushedFilter);
        assertEquals(1, recording.reads.size());
        assertEquals(List.of("id", "items.qty"), recording.reads.getFirst().projectedColumns());
        assertEquals(10, recording.reads.getFirst().rowLimit());
        assertEquals(List.of(List.of(1L, 10L), List.of(1L, 20L)), rows);
    }

    public void testNoColumnToExpandCallsNothing() throws IOException {
        Recording recording = new Recording();
        List<List<Object>> rows = drive(factory(recording, false), context(List.of(id)).build());
        assertEquals(List.of(), recording.expansions);
        assertEquals(List.of(List.of(1L), List.of(2L), List.of(3L)), rows);
    }

    /**
     * A format that keeps the default {@link FormatReader#withExpansion} cannot expand. Creating the operator factory fails,
     * and the message names the format and the column.
     */
    public void testAFormatThatCannotExpandRefusesTheRead() {
        FileSourceFactory factory = fileSourceFactory(new DefaultOnlyReader(), false);
        UnsupportedOperationException e = expectThrows(
            UnsupportedOperationException.class,
            () -> factory.operatorFactory().create(context(List.of(id, qty)).expandedColumns(List.of(ITEMS_QTY)).build())
        );
        assertEquals("format [in-memory] cannot expand [items]", e.getMessage());
    }

    /** The file cannot be pruned by a condition on an element field. A condition on another column still prunes. */
    public void testNoPruningConditionOnAnElementField() {
        Recording recording = new Recording();
        Expression onId = new Equals(Source.EMPTY, id, new Literal(Source.EMPTY, 1L, DataType.LONG));
        Expression onQty = new Equals(Source.EMPTY, qty, new Literal(Source.EMPTY, 10L, DataType.LONG));
        SourceOperatorContext.Builder context = context(List.of(id, qty)).pruningConditions(List.of(onId, onQty));

        fileSourceFactory(new RecordingReader(new InMemoryExpandingFormatReader(BLOCK_FACTORY), recording), false).operatorFactory()
            .create(context.build());
        assertEquals("the control: without an expansion both bind", 2, recording.pruning.size());

        fileSourceFactory(new RecordingReader(new InMemoryExpandingFormatReader(BLOCK_FACTORY), recording), false).operatorFactory()
            .create(context.expandedColumns(List.of(ITEMS_QTY)).build());
        assertEquals(List.of(onId), recording.pruning);
    }

    /** The rename gives {@code amount} the name {@code items.qty} in the file, so it is an element field too. */
    public void testNoPruningConditionOnARenamedElementField() {
        Recording recording = new Recording();
        FieldAttribute amount = field("amount", DataType.LONG);
        Expression onAmount = new Equals(Source.EMPTY, amount, new Literal(Source.EMPTY, 10L, DataType.LONG));
        Expression onId = new Equals(Source.EMPTY, id, new Literal(Source.EMPTY, 1L, DataType.LONG));
        SourceOperatorContext context = context(List.of(id, amount)).declaredReadSpec(DeclaredReadSpec.of(Map.of("amount", "items.qty")))
            .pruningConditions(List.of(onId, onAmount))
            .expandedColumns(List.of(ITEMS_QTY))
            .build();
        fileSourceFactory(new RecordingReader(new InMemoryExpandingFormatReader(BLOCK_FACTORY), recording), false).operatorFactory()
            .create(context);
        assertEquals(List.of(onId), recording.pruning);
    }

    /** An expanding read harvests no statistics. Its rows are elements, not file rows. */
    public void testAnExpandingReadHarvestsNoStatistics() throws IOException {
        Recording plain = new Recording();
        drive(factory(plain, true), context(List.of(id)).build());
        assertThat("the control: the cache on harvests", plain.reads.getFirst().statsColumnScope(), not(StripeColumnScope.NONE));

        Recording expanding = new Recording();
        drive(factory(expanding, true), context(List.of(id, qty)).expandedColumns(List.of(ITEMS_QTY)).build());
        assertEquals(StripeColumnScope.NONE, expanding.reads.getFirst().statsColumnScope());
    }

    /**
     * A scan narrowed to no element field reads no column, but still passes the column to expand to the reader. So the read
     * gives one row per element, and one for the file row with a null list.
     */
    public void testNoColumnsReadStillExpands() throws IOException {
        Recording recording = new Recording();
        List<List<Object>> rows = drive(factory(recording, false), context(List.of()).expandedColumns(List.of(ITEMS_NONE)).build());
        assertEquals(List.of(List.of(ITEMS_NONE)), recording.expansions);
        ExpansionRequest.of(ITEMS_NONE);
        assertEquals(List.of(), recording.reads.getFirst().projectedColumns());
        assertEquals("two elements, a null list, one element", 4, rows.size());
    }

    /**
     * A split's read schema lists only the file's own columns, so element fields such as {@code items.qty} are missing from
     * it. The reader is still asked for them by their names in the file. Their values are not replaced with nulls.
     */
    public void testASplitReadAsksForTheChildrenItsSchemaDoesNotList() throws IOException {
        Recording recording = new Recording();
        SourceOperatorContext context = context(List.of(qty, id)).expandedColumns(List.of(ITEMS_QTY))
            .sliceQueue(new ExternalSliceQueue(List.of(split())))
            .build();
        List<List<Object>> rows = drive(factory(recording, false), context);
        assertEquals("in the scan's order", List.of("items.qty", "id"), recording.reads.getFirst().projectedColumns());
        assertEquals(List.of(List.of(10L, 1L), List.of(20L, 1L), row(null, 2L), List.of(30L, 3L)), rows);
    }

    /** A renamed element field reaches the reader once, under its name in the file. */
    public void testASplitReadAsksForARenamedChildByItsNameInTheFile() throws IOException {
        Recording recording = new Recording();
        FieldAttribute amount = field("amount", DataType.LONG);
        SourceOperatorContext context = context(List.of(id, amount)).declaredReadSpec(DeclaredReadSpec.of(Map.of("amount", "items.qty")))
            .expandedColumns(List.of(ITEMS_QTY))
            .sliceQueue(new ExternalSliceQueue(List.of(split())))
            .build();
        List<List<Object>> rows = drive(factory(recording, false), context);
        assertEquals(List.of("id", "items.qty"), recording.reads.getFirst().projectedColumns());
        assertEquals(List.of(List.of(1L, 10L), List.of(1L, 20L), row(2L, null), List.of(3L, 30L)), rows);
    }

    /**
     * Each file of a multi-file read has its own read schema from the schema map. Each file's reader is asked for the
     * element fields its schema does not list, and their values reach the page unchanged.
     */
    public void testAMultiFileReadAsksEachFileForTheChildrenItsSchemaDoesNotList() throws IOException {
        Recording recording = new Recording();
        long length = new InMemoryExpandingFormatReader.RowsObject(ROWS).length();
        StoragePath first = StoragePath.of("s3://bucket/part-0.mem");
        StoragePath second = StoragePath.of("s3://bucket/part-1.mem");
        FileList files = GlobExpander.fileListOf(
            List.of(new StorageEntry(first, length, Instant.EPOCH), new StorageEntry(second, length, Instant.EPOCH)),
            "s3://bucket/*.mem"
        );
        SchemaReconciliation.FileSchemaInfo info = new SchemaReconciliation.FileSchemaInfo(
            new ExternalSchema(splitReadSchema()),
            new ColumnMapping(new int[] { 0, 1 }, null),
            null
        );
        SourceOperatorContext context = context(List.of(id, qty)).expandedColumns(List.of(ITEMS_QTY))
            .fileList(files)
            .schemaMap(Map.of(first, info, second, info))
            .build();
        List<List<Object>> rows = drive(factory(recording, false), context);
        assertEquals(2, recording.reads.size());
        for (FormatReadContext read : recording.reads) {
            assertEquals(List.of("id", "items.qty"), read.projectedColumns());
        }
        List<List<Object>> oneFile = List.of(List.of(1L, 10L), List.of(1L, 20L), row(2L, null), List.of(3L, 30L));
        List<List<Object>> expected = new ArrayList<>(oneFile);
        expected.addAll(oneFile);
        assertEquals(expected, rows);
    }

    /**
     * Discovery sends no column mapping when the file's columns need none, and the page is then used as it is. Element
     * fields are not columns of the file, so they must still come back where the scan has them, with or without a mapping.
     * The cases put {@code items.qty} first, in the middle and last, including next to a column of the same type.
     */
    public void testASplitReadReturnsTheChildrenWhereTheScanHasThem() throws IOException {
        FieldAttribute name = field("name", DataType.KEYWORD);
        List<List<Attribute>> outputs = List.of(
            List.of(qty, id, name),
            List.of(id, qty, name),
            List.of(id, name, qty),
            List.of(qty, id),
            List.of(id, qty)
        );
        List<ColumnMapping> mappings = new ArrayList<>();
        mappings.add(null);
        mappings.add(new ColumnMapping(new int[] { 0, 1, 2 }, null));
        for (ColumnMapping mapping : mappings) {
            for (List<Attribute> output : outputs) {
                Recording recording = new Recording();
                SourceOperatorContext context = context(output).expandedColumns(List.of(ITEMS_QTY))
                    .sliceQueue(new ExternalSliceQueue(List.of(split(mapping, ExpansionContractTestCase.FILE_SCHEMA))))
                    .build();
                String what = "mapping " + (mapping == null ? "null" : "set") + ", output " + output.stream().map(Attribute::name).toList();
                assertEquals(what, expectedRows(output), drive(factory(recording, false), context));
            }
        }
    }

    /**
     * A scan that expands but reads no element field still asks in its own order. Without a column mapping the page is used
     * as the reader returns it, so a read in the file's order would put {@code id} where the scan has {@code name}.
     */
    public void testASplitReadWithNoChildrenAsksInTheScansOrder() throws IOException {
        List<Attribute> output = List.of(field("name", DataType.KEYWORD), id);
        List<ColumnMapping> mappings = new ArrayList<>();
        mappings.add(null);
        mappings.add(new ColumnMapping(new int[] { 0, 1 }, null));
        for (ColumnMapping mapping : mappings) {
            Recording recording = new Recording();
            SourceOperatorContext context = context(output).expandedColumns(List.of(ITEMS_NONE))
                .sliceQueue(new ExternalSliceQueue(List.of(split(mapping, ExpansionContractTestCase.FILE_SCHEMA))))
                .build();
            String what = "mapping " + (mapping == null ? "null" : "set");
            assertEquals(what, expectedRows(output), drive(factory(recording, false), context));
            assertEquals(what, List.of("name", "id"), recording.reads.getFirst().projectedColumns());
        }
    }

    /**
     * Discovery cuts a split's column mapping against the dataset's columns before the expansion, with {@code items} in its
     * place. The scan that expands has other columns: {@code items} is gone and its element fields are appended. A filter on
     * a parent column is still adapted to the file through that mapping. Here the file lacks {@code name}, which the dataset's
     * other files have, so the mapping is {@code [0, -1, 1]}.
     */
    public void testASplitMappingCutBeforeTheExpansionStillAdaptsTheFilter() throws IOException {
        FieldAttribute name = field("name", DataType.KEYWORD);
        ColumnMapping beforeExpansion = new ColumnMapping(new int[] { 0, -1, 1 }, null);
        Expression idIsOne = new Equals(Source.EMPTY, id, new Literal(Source.EMPTY, 1L, DataType.LONG));
        record Case(List<Attribute> output, DatasetField expanded, List<List<Object>> rows) {}
        for (Case c : List.of(
            new Case(List.of(id, name), ITEMS_NONE, List.of(row(1L, null), row(1L, null))),
            new Case(List.of(id, name, qty), ITEMS_QTY, List.of(row(1L, null, 10L), row(1L, null, 20L)))
        )) {
            Recording recording = new Recording();
            SourceOperatorContext context = context(c.output()).expandedColumns(List.of(c.expanded()))
                .pushedFilter(keepIdOne())
                .pushedExpressions(List.of(idIsOne))
                .sliceQueue(new ExternalSliceQueue(List.of(split(beforeExpansion, splitReadSchema()))))
                .build();
            String what = "output " + c.output().stream().map(Attribute::name).toList();
            assertEquals(what, c.rows(), drive(factory(recording, false), context));
        }
    }

    /**
     * A file may also have a top-level column whose name is literally that of an element field, such as {@code items.sku}
     * beside {@code items}, of another type. The scan's {@code items.sku} is still the element field, with its type and values.
     * The cases are a long column beside a keyword field, and a date column beside a date_nanos field.
     */
    public void testATopLevelColumnNamedLikeAnElementFieldKeepsTheFieldsType() throws IOException {
        record Case(DatasetField expanded, FieldAttribute child, DataType topLevelType, List<List<Object>> rows) {}
        for (Case c : List.of(
            new Case(
                listOfStructs("items", "sku", DataType.KEYWORD),
                field("items.sku", DataType.KEYWORD),
                DataType.LONG,
                List.of(row(1L, "x"), row(1L, "y"), row(2L, null), row(3L, "z"))
            ),
            new Case(
                itemsWithQty(DataType.DATE_NANOS),
                field("items.qty", DataType.DATE_NANOS),
                DataType.DATETIME,
                List.of(row(1L, 10L), row(1L, 20L), row(2L, null), row(3L, 30L))
            )
        )) {
            List<DatasetField> readSchema = new ArrayList<>(splitReadSchema());
            readSchema.add(DatasetField.value(c.child().name(), c.topLevelType(), true));
            SourceOperatorContext context = context(List.of(id, c.child())).expandedColumns(List.of(c.expanded()))
                .sliceQueue(new ExternalSliceQueue(List.of(split(new ColumnMapping(new int[] { 0, 1, 2 }, null), readSchema))))
                .build();
            assertEquals(c.child().dataType().typeName(), c.rows(), drive(factory(new Recording(), false), context));
        }
    }

    /** The rows a scan with {@code output} reads from {@link #ROWS}, expanding {@code items}. */
    private static List<List<Object>> expectedRows(List<Attribute> output) {
        List<List<Object>> rows = new ArrayList<>();
        for (Row row : ROWS) {
            List<Element> elements = row.items() == null || row.items().isEmpty() ? Arrays.asList((Element) null) : row.items();
            for (Element element : elements) {
                List<Object> values = new ArrayList<>();
                for (Attribute column : output) {
                    values.add(switch (column.name()) {
                        case "id" -> row.id();
                        case "name" -> row.name();
                        case "items.qty" -> element == null ? null : element.qty();
                        default -> throw new IllegalArgumentException(column.name());
                    });
                }
                rows.add(values);
            }
        }
        return rows;
    }

    /** A read that expands reads no column late. */
    public void testAnExpandingReadDefersNoColumn() {
        FileSourceFactory factory = fileSourceFactory(new ExtractorAwareReader(), false);
        SourceOperatorContext.Builder context = context(List.of(id, qty)).deferredExtraction(true);
        AsyncExternalSourceOperatorFactory plain = (AsyncExternalSourceOperatorFactory) factory.operatorFactory().create(context.build());
        assertTrue("the control: without an expansion the read defers", plain.deferredExtractionEnabled());
        AsyncExternalSourceOperatorFactory expanding = (AsyncExternalSourceOperatorFactory) factory.operatorFactory()
            .create(context.expandedColumns(List.of(ITEMS_QTY)).build());
        assertFalse(expanding.deferredExtractionEnabled());
    }

    /** Without a column to expand, a split read still asks only for the file's own columns. */
    public void testASplitReadWithoutAnExpansionAsksForTheFileColumnsOnly() {
        assertEquals(
            List.of("id"),
            AsyncExternalSourceOperatorFactory.perFileQueryProjection(List.of("items.qty", "id"), splitReadSchema(), List.of(), Map.of())
        );
    }

    private static FileSplit split() {
        return split(new ColumnMapping(new int[] { 0, 1 }, null), splitReadSchema());
    }

    private static FileSplit split(@Nullable ColumnMapping mapping, List<DatasetField> readSchema) {
        return FileSplit.withReadSchema(
            "file",
            PATH,
            0,
            new InMemoryExpandingFormatReader.RowsObject(ROWS).length(),
            "in-memory",
            Map.of(),
            Map.of(),
            mapping,
            readSchema
        );
    }

    /** What discovery lists for a file: its own columns, with {@code items} as one whole column. */
    private static List<DatasetField> splitReadSchema() {
        return List.of(ExpansionContractTestCase.FILE_SCHEMA.get(0), ExpansionContractTestCase.FILE_SCHEMA.get(2));
    }

    private static Object keepIdOne() {
        FilterPushdownSupport support = new InMemoryExpandingFormatReader(BLOCK_FACTORY).filterPushdownSupport();
        FieldAttribute id = field("id", DataType.LONG);
        return support.pushFilters(List.of(new Equals(Source.EMPTY, id, new Literal(Source.EMPTY, 1L, DataType.LONG)))).pushedFilter();
    }

    private static SourceOperatorContext.Builder context(List<Attribute> attributes) {
        return SourceOperatorContext.builder().sourceType("file").path(PATH).attributes(attributes).executor(Runnable::run);
    }

    private static FileSourceFactory factory(Recording recording, boolean cacheEnabled) {
        return fileSourceFactory(new RecordingReader(new InMemoryExpandingFormatReader(BLOCK_FACTORY), recording), cacheEnabled);
    }

    private static FileSourceFactory fileSourceFactory(FormatReader reader, boolean cacheEnabled) {
        FormatReaderRegistry formats = new FormatReaderRegistry(new DecompressionCodecRegistry());
        formats.registerLazy("in-memory", (s, bf) -> reader, Settings.EMPTY, null);
        formats.registerExtension(".mem", "in-memory");
        StorageProviderRegistry storages = new StorageProviderRegistry(Settings.EMPTY);
        storages.registerFactory("s3", StorageProviderFactory.noConfigKeys(RowsProvider::new));
        return new FileSourceFactory(
            storages,
            formats,
            new DecompressionCodecRegistry(),
            Settings.EMPTY,
            null,
            null,
            null,
            null,
            AdmissionTracker.NOOP,
            () -> cacheEnabled
        );
    }

    /** Runs one operator from the factory to the end and returns its rows. */
    private static List<List<Object>> drive(FileSourceFactory factory, SourceOperatorContext context) {
        List<List<Object>> rows = new ArrayList<>();
        DriverContext driverContext = new DriverContext(BigArrays.NON_RECYCLING_INSTANCE, BLOCK_FACTORY, null);
        try (SourceOperator operator = factory.operatorFactory().create(context).get(driverContext)) {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (operator.isFinished() == false && System.nanoTime() < deadline) {
                Page page = operator.getOutput();
                if (page == null) {
                    continue;
                }
                try {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        List<Object> row = new ArrayList<>();
                        for (int b = 0; b < page.getBlockCount(); b++) {
                            Object value = BlockUtils.toJavaObject(page.getBlock(b), p);
                            row.add(value instanceof BytesRef bytes ? bytes.utf8ToString() : value);
                        }
                        rows.add(row);
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
            assertTrue("the read did not finish", operator.isFinished());
        }
        return rows;
    }

    private static List<Object> row(Object... values) {
        return Arrays.asList(values);
    }

    private static FieldAttribute field(String name, DataType type) {
        return new FieldAttribute(Source.EMPTY, name, new EsField(name, type, Map.of(), true, EsField.TimeSeriesFieldType.NONE));
    }

    /** What the factory gave the reader. */
    private static final class Recording {
        final List<List<DatasetField>> expansions = new ArrayList<>();
        final List<FormatReadContext> reads = new ArrayList<>();
        List<Expression> pruning = List.of();
        Object pushedFilter;
    }

    /** Records each call that configures the reader or reads with it, then passes the call to the wrapped reader. */
    private static final class RecordingReader implements NoConfigFormatReader {
        private final FormatReader delegate;
        private final Recording recording;

        RecordingReader(FormatReader delegate, Recording recording) {
            this.delegate = delegate;
            this.recording = recording;
        }

        @Override
        public FormatReader withExpansion(List<DatasetField> columns) {
            recording.expansions.add(columns);
            FormatReader configured = delegate.withExpansion(columns);
            return configured == delegate ? this : new RecordingReader(configured, recording);
        }

        @Override
        public FormatReader withPushedFilter(Object pushedFilter) {
            recording.pushedFilter = pushedFilter;
            FormatReader configured = delegate.withPushedFilter(pushedFilter);
            return configured == delegate ? this : new RecordingReader(configured, recording);
        }

        @Override
        public FormatReader withPruningConditions(List<Expression> pruningConditions) {
            recording.pruning = pruningConditions;
            return this;
        }

        @Override
        public FilterPushdownSupport filterPushdownSupport() {
            return delegate.filterPushdownSupport();
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
            recording.reads.add(context);
            return delegate.read(object, context);
        }

        @Override
        public SourceMetadata metadata(StorageObject object) throws IOException {
            return delegate.metadata(object);
        }

        @Override
        public String formatName() {
            return delegate.formatName();
        }

        @Override
        public List<String> fileExtensions() {
            return delegate.fileExtensions();
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public void close() {}
    }

    /** A reader that can read columns late and accepts any column to expand. The test never reads with it. */
    private static final class ExtractorAwareReader implements NoConfigFormatReader, ColumnExtractorAware {
        @Override
        public FormatReader withExpansion(List<DatasetField> columns) {
            return this;
        }

        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException("not read");
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public String formatName() {
            return "in-memory";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".mem");
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public void close() {}
    }

    /** A reader that keeps the SPI's default {@link FormatReader#withExpansion}. */
    private static final class DefaultOnlyReader implements NoConfigFormatReader {
        @Override
        public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) {
            throw new UnsupportedOperationException("not read");
        }

        @Override
        public SourceMetadata metadata(StorageObject object) {
            return null;
        }

        @Override
        public String formatName() {
            return "in-memory";
        }

        @Override
        public List<String> fileExtensions() {
            return List.of(".mem");
        }

        @Override
        public RowPositionStrategy rowPositionStrategy() {
            return PassThroughRowPositionStrategy.INSTANCE;
        }

        @Override
        public void close() {}
    }

    /** Hands out the test's rows for any path. */
    private static final class RowsProvider implements StorageProvider {
        @Override
        public StorageObject newObject(StoragePath path) {
            return new InMemoryExpandingFormatReader.RowsObject(ROWS);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length) {
            return newObject(path);
        }

        @Override
        public StorageObject newObject(StoragePath path, long length, Instant lastModified) {
            return newObject(path);
        }

        @Override
        public StorageIterator listObjects(StoragePath prefix, boolean recursive) {
            throw new UnsupportedOperationException();
        }

        @Override
        public StorageChildren listChildren(StoragePath prefix, int limit) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean exists(StoragePath path) {
            return true;
        }

        @Override
        public List<String> supportedSchemes() {
            return List.of("s3");
        }

        @Override
        public void close() {}
    }
}
