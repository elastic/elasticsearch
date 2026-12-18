/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasources;

import org.apache.lucene.util.BytesRef;
import org.elasticsearch.compute.data.Block;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.compute.data.BytesRefBlock;
import org.elasticsearch.compute.data.LongBlock;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.xpack.esql.core.expression.Attribute;
import org.elasticsearch.xpack.esql.core.expression.Expression;
import org.elasticsearch.xpack.esql.core.expression.Literal;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase.Element;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase.ItemsShape;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase.Row;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionRequest;
import org.elasticsearch.xpack.esql.datasources.spi.FilterPushdownSupport;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.NoConfigFormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.PassThroughRowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.RowPositionStrategy;
import org.elasticsearch.xpack.esql.datasources.spi.SimpleSourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.ValueDatasetField;
import org.elasticsearch.xpack.esql.expression.predicate.operator.comparison.Equals;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;

/**
 * A reader that implements {@link FormatReader#withExpansion} over rows held in memory. Tests need a reader that
 * expands before any real format does. It reads only the files {@link RowsObject} writes, with the columns of
 * {@link ExpansionContractTestCase#FILE_SCHEMA}. It applies a pushed filter itself, but only one of the shape
 * {@code <long column> == <long>}.
 */
final class InMemoryExpandingFormatReader implements NoConfigFormatReader {

    /**
     * A file of this format. The first line names the {@link ItemsShape} of {@code items}. Then each row is one line, with
     * its values separated by tabs and {@code \N} for a null.
     * <p>
     * A list {@code items} is {@code []} when empty. Otherwise its elements are separated by {@code |}. Each element is
     * {@code \N} or {@code <qty>,<sku>,<tags>}, with the tags separated by {@code ;}. A keyword {@code items} is {@code x}.
     * An absent {@code items} is not written. In a file of shape {@link ItemsShape#LIST_OF_STRUCTS_AND_DOTTED_COLUMN}, a
     * top-level column {@code items.qty} follows {@code items}.
     */
    static final class RowsObject extends AbstractTestStorageObject {
        private final byte[] bytes;

        RowsObject(List<Row> rows) {
            this(rows, ItemsShape.LIST_OF_STRUCTS);
        }

        RowsObject(List<Row> rows, ItemsShape shape) {
            this.bytes = encode(rows, shape).getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public InputStream newStream() {
            return new ByteArrayInputStream(bytes);
        }

        @Override
        public InputStream newStream(long position, long length) {
            return new ByteArrayInputStream(bytes, (int) position, (int) Math.min(length, bytes.length - position));
        }

        @Override
        public long length() {
            return bytes.length;
        }

        @Override
        public Instant lastModified() {
            return Instant.EPOCH;
        }

        @Override
        public boolean exists() {
            return true;
        }

        @Override
        public StoragePath path() {
            return StoragePath.of("s3://bucket/data.mem");
        }
    }

    private static final String NULL = "\\N";

    static String encode(List<Row> rows, ItemsShape shape) {
        StringBuilder out = new StringBuilder(shape.name()).append('\n');
        for (Row row : rows) {
            out.append(row.id()).append('\t').append(text(row.name()));
            if (shape == ItemsShape.ABSENT) {
                out.append('\n');
                continue;
            }
            out.append('\t');
            if (shape == ItemsShape.KEYWORD) {
                out.append(row.items() == null ? NULL : "x");
            } else if (row.items() == null) {
                out.append(NULL);
            } else if (row.items().isEmpty()) {
                out.append("[]");
            } else {
                List<String> elements = new ArrayList<>();
                for (Element element : row.items()) {
                    elements.add(
                        element == null
                            ? NULL
                            : text(element.qty())
                                + ","
                                + text(element.sku())
                                + ","
                                + (element.tags() == null ? NULL : String.join(";", element.tags()))
                    );
                }
                out.append(String.join("|", elements));
            }
            if (shape == ItemsShape.LIST_OF_STRUCTS_AND_DOTTED_COLUMN) {
                out.append('\t').append(ExpansionContractTestCase.TOP_LEVEL_ITEMS_QTY);
            }
            out.append('\n');
        }
        return out.toString();
    }

    private static String text(@Nullable Object value) {
        return value == null ? NULL : value.toString();
    }

    /** A row as the file holds it, with the value of the top-level column {@code items.qty} when the file has one. */
    private record FileRow(Row row, @Nullable String dottedQty) {}

    /** A file's shape and rows. */
    private record FileContents(ItemsShape shape, List<FileRow> rows) {}

    /** The columns of a file of {@code shape}. */
    private static List<DatasetField> fileSchema(ItemsShape shape) {
        if (shape != ItemsShape.LIST_OF_STRUCTS_AND_DOTTED_COLUMN) {
            return ExpansionContractTestCase.FILE_SCHEMA;
        }
        List<DatasetField> schema = new ArrayList<>(ExpansionContractTestCase.FILE_SCHEMA);
        schema.add(DatasetField.value("items.qty", DataType.KEYWORD, true));
        return schema;
    }

    private static FileContents decode(StorageObject object) throws IOException {
        String text;
        try (InputStream in = object.newStream()) {
            text = new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
        String[] lines = text.split("\n");
        ItemsShape shape = ItemsShape.valueOf(lines[0]);
        boolean hasList = shape == ItemsShape.LIST_OF_STRUCTS || shape == ItemsShape.LIST_OF_STRUCTS_AND_DOTTED_COLUMN;
        boolean hasDottedQty = shape == ItemsShape.LIST_OF_STRUCTS_AND_DOTTED_COLUMN;
        List<FileRow> rows = new ArrayList<>();
        for (String line : Arrays.asList(lines).subList(1, lines.length)) {
            if (line.isEmpty()) {
                continue;
            }
            String[] values = line.split("\t", -1);
            // A file without the list, or with another shape there, has no elements. Every row reads as a null list.
            List<Element> items = null;
            if (hasList && values[2].equals("[]")) {
                items = List.of();
            } else if (hasList && values[2].equals(NULL) == false) {
                items = new ArrayList<>();
                for (String element : values[2].split("\\|", -1)) {
                    if (element.equals(NULL)) {
                        items.add(null);
                    } else {
                        String[] children = element.split(",", -1);
                        List<String> tags = children[2].equals(NULL) ? null : List.of(children[2].split(";", -1));
                        items.add(new Element(children[0].equals(NULL) ? null : Long.valueOf(children[0]), nullable(children[1]), tags));
                    }
                }
            }
            Row row = new Row(Long.parseLong(values[0]), nullable(values[1]), items);
            rows.add(new FileRow(row, hasDottedQty ? nullable(values[3]) : null));
        }
        return new FileContents(shape, rows);
    }

    @Nullable
    private static String nullable(String value) {
        return value.equals(NULL) ? null : value;
    }

    /** The pushed filter: keep the rows whose {@code column} equals {@code value}. */
    record KeepWhere(String column, long value) {}

    private final BlockFactory blockFactory;
    @Nullable
    private final ExpansionRequest expansion;
    @Nullable
    private final KeepWhere filter;

    InMemoryExpandingFormatReader(BlockFactory blockFactory) {
        this(blockFactory, null, null);
    }

    private InMemoryExpandingFormatReader(BlockFactory blockFactory, @Nullable ExpansionRequest expansion, @Nullable KeepWhere filter) {
        this.blockFactory = blockFactory;
        this.expansion = expansion;
        this.filter = filter;
    }

    @Override
    public FormatReader withExpansion(List<DatasetField> columns) {
        if (columns.isEmpty()) {
            return expansion == null ? this : new InMemoryExpandingFormatReader(blockFactory, null, filter);
        }
        if (columns.size() > 1) {
            throw new IllegalArgumentException("cannot expand more than one column, got " + columns.size());
        }
        return new InMemoryExpandingFormatReader(blockFactory, ExpansionRequest.of(columns.getFirst()), filter);
    }

    @Override
    public FormatReader withPushedFilter(Object pushedFilter) {
        if (pushedFilter instanceof KeepWhere keep) {
            return new InMemoryExpandingFormatReader(blockFactory, expansion, keep);
        }
        return pushedFilter == null && filter != null ? new InMemoryExpandingFormatReader(blockFactory, expansion, null) : this;
    }

    @Override
    public FormatReader withBlockFactory(@Nullable BlockFactory newBlockFactory) {
        return newBlockFactory == null ? this : new InMemoryExpandingFormatReader(newBlockFactory, expansion, filter);
    }

    @Override
    public FilterPushdownSupport filterPushdownSupport() {
        return new FilterPushdownSupport() {
            @Override
            public PushdownResult pushFilters(List<Expression> filters) {
                for (Expression filter : filters) {
                    if (canPush(filter) == Pushability.YES) {
                        Equals equals = (Equals) filter;
                        KeepWhere keep = new KeepWhere(((Attribute) equals.left()).name(), (Long) ((Literal) equals.right()).value());
                        List<Expression> remainder = filters.stream().filter(f -> f != filter).toList();
                        return new PushdownResult(keep, List.of(filter), remainder);
                    }
                }
                return PushdownResult.none(filters);
            }

            @Override
            public Pushability canPush(Expression expr) {
                return expr instanceof Equals equals
                    && equals.left() instanceof Attribute column
                    && fileColumn(ExpansionContractTestCase.FILE_SCHEMA, column.name()) != null
                    && fileColumn(ExpansionContractTestCase.FILE_SCHEMA, column.name()).dataType() == DataType.LONG
                    && equals.right() instanceof Literal literal
                    && literal.value() instanceof Long ? Pushability.YES : Pushability.NO;
            }
        };
    }

    @Override
    public CloseableIterator<Page> read(StorageObject object, FormatReadContext context) throws IOException {
        List<String> projection = context.projectedColumns();
        FileContents file = decode(object);
        List<DatasetField> schema = fileSchema(file.shape());
        List<DataType> types = new ArrayList<>(projection.size());
        for (String name : projection) {
            types.add(typeOf(schema, name));
        }
        List<List<Object>> rows = new ArrayList<>();
        for (FileRow fileRow : file.rows()) {
            Row row = fileRow.row();
            if (filter != null && ((Long) fileValue(fileRow, filter.column)) != filter.value) {
                continue;
            }
            if (expansion == null) {
                rows.add(project(projection, fileRow, null));
                continue;
            }
            // A null or empty list gives one row with null children, as a null element does.
            List<Element> elements = row.items() == null || row.items().isEmpty() ? Arrays.asList((Element) null) : row.items();
            for (Element element : elements) {
                rows.add(project(projection, fileRow, element));
            }
        }
        if (context.rowLimit() != FormatReader.NO_LIMIT && rows.size() > context.rowLimit()) {
            rows = rows.subList(0, context.rowLimit());
        }
        return pages(rows, types, context.batchSize());
    }

    private DataType typeOf(List<DatasetField> schema, String name) {
        if (expansion != null && name.equals(expansion.column())) {
            throw new IllegalStateException("[" + name + "] is expanded, so it cannot be read as a column");
        }
        if (expansion != null && expansion.children().containsKey(name)) {
            return expansion.children().get(name).dataType();
        }
        if (expansion != null && name.startsWith(expansion.column() + ".")) {
            // Below the column to expand but not described, such as items.sku when only qty is: no field to read it from
            throw new IllegalStateException(
                "a read that expands [" + expansion.column() + "] cannot read [" + name + "], which is not one of the fields it reads there"
            );
        }
        DatasetField column = fileColumn(schema, name);
        if (column instanceof ValueDatasetField == false) {
            throw new IllegalArgumentException("no column [" + name + "]");
        }
        return column.dataType();
    }

    private List<Object> project(List<String> projection, FileRow row, @Nullable Element element) {
        List<Object> values = new ArrayList<>(projection.size());
        for (String name : projection) {
            if (expansion != null && expansion.children().containsKey(name)) {
                values.add(childValue(element, name.substring(expansion.column().length() + 1)));
            } else {
                values.add(fileValue(row, name));
            }
        }
        return values;
    }

    /** The child's value in {@code element}. A child the file's elements do not have, such as {@code color}, is null. */
    @Nullable
    private static Object childValue(@Nullable Element element, String path) {
        if (element == null) {
            return null;
        }
        return switch (path) {
            case "qty" -> element.qty();
            case "sku" -> element.sku();
            default -> null;
        };
    }

    private static Object fileValue(FileRow row, String column) {
        return switch (column) {
            case "id" -> row.row().id();
            case "name" -> row.row().name();
            case "items.qty" -> row.dottedQty();
            default -> throw new IllegalArgumentException("no column [" + column + "]");
        };
    }

    @Nullable
    private static DatasetField fileColumn(List<DatasetField> schema, String name) {
        for (DatasetField column : schema) {
            if (column.name().equals(name)) {
                return column;
            }
        }
        return null;
    }

    private CloseableIterator<Page> pages(List<List<Object>> rows, List<DataType> types, int batchSize) {
        Iterator<List<List<Object>>> batches = batches(rows, Math.max(1, batchSize)).iterator();
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return batches.hasNext();
            }

            @Override
            public Page next() {
                if (hasNext() == false) {
                    throw new NoSuchElementException();
                }
                return page(batches.next(), types);
            }

            @Override
            public void close() {}
        };
    }

    private static List<List<List<Object>>> batches(List<List<Object>> rows, int batchSize) {
        List<List<List<Object>>> batches = new ArrayList<>();
        for (int from = 0; from < rows.size(); from += batchSize) {
            batches.add(rows.subList(from, Math.min(rows.size(), from + batchSize)));
        }
        return batches;
    }

    private Page page(List<List<Object>> rows, List<DataType> types) {
        Block[] blocks = new Block[types.size()];
        boolean built = false;
        try {
            for (int c = 0; c < types.size(); c++) {
                blocks[c] = block(rows, c, types.get(c));
            }
            built = true;
            return new Page(rows.size(), blocks);
        } finally {
            if (built == false) {
                Releasables.closeExpectNoException(blocks);
            }
        }
    }

    private Block block(List<List<Object>> rows, int column, DataType type) {
        switch (type) {
            case LONG -> {
                try (LongBlock.Builder builder = blockFactory.newLongBlockBuilder(rows.size())) {
                    for (List<Object> row : rows) {
                        if (row.get(column) == null) {
                            builder.appendNull();
                        } else {
                            builder.appendLong((Long) row.get(column));
                        }
                    }
                    return builder.build();
                }
            }
            case KEYWORD -> {
                try (BytesRefBlock.Builder builder = blockFactory.newBytesRefBlockBuilder(rows.size())) {
                    for (List<Object> row : rows) {
                        if (row.get(column) == null) {
                            builder.appendNull();
                        } else {
                            builder.appendBytesRef(new BytesRef((String) row.get(column)));
                        }
                    }
                    return builder.build();
                }
            }
            default -> throw new IllegalArgumentException("cannot read a column of type [" + type + "]");
        }
    }

    @Override
    public SourceMetadata metadata(StorageObject object) throws IOException {
        return new SimpleSourceMetadata(fileSchema(decode(object).shape()), formatName(), object.path().toString());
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
