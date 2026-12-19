/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.elasticsearch.compute.data.BlockUtils;
import org.elasticsearch.compute.data.Page;
import org.elasticsearch.compute.operator.CloseableIterator;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ErrorPolicy;
import org.elasticsearch.xpack.esql.datasources.spi.ExpansionContractTestCase;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReadContext;
import org.elasticsearch.xpack.esql.datasources.spi.FormatReader;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.containsString;

/** Runs the shared expansion cases against {@link ParquetFormatReader}, on files written here. */
public class ParquetExpansionContractTests extends ExpansionContractTestCase {

    @Override
    protected FormatReader newReader() {
        return new ParquetFormatReader(blockFactory());
    }

    @Override
    protected StorageObject writeFile(List<Row> rows, ItemsShape shape) throws IOException {
        MessageType schema = schema(shape);
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(ExpansionPlanTests.outputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withDictionaryEncoding(randomBoolean())
                // Small row groups, so a row group can end between any two file rows.
                .withRowGroupRowCountLimit(between(1, 3))
                .build()
        ) {
            SimpleGroupFactory factory = new SimpleGroupFactory(schema);
            for (Row row : rows) {
                writer.write(group(factory, row, shape));
            }
        }
        return ExpansionPlanTests.storageObject(bytes.toByteArray());
    }

    /**
     * Under {@code skip_row}, an element whose {@code qty} does not fit the type the column to expand gives it is dropped: a
     * negative {@code qty} read as an unsigned long. A file row whose every element is dropped gives no row. A row limit is
     * still met by the rows that remain, when the file has that many.
     */
    public void testRowLimitIsMetByTheRowsThatAreNotDropped() throws IOException {
        List<Row> rows = new ArrayList<>();
        List<Long> kept = new ArrayList<>();
        for (long id = 0; id < 40; id++) {
            if (id % 4 == 0) {
                rows.add(new Row(id, "a", elements(element(-1L, "bad"), element(id, "good"))));
                kept.add(id);
            } else {
                rows.add(new Row(id, "a", elements(element(-1L, "bad"))));
            }
        }
        StorageObject file = writeFile(rows);
        DatasetField unsignedQty = DatasetField.list(
            "items",
            true,
            DatasetField.struct("element", true, Map.of("qty", DatasetField.value("qty", DataType.UNSIGNED_LONG, true)))
        );
        int all = kept.size();
        for (int limit : new int[] { 1, between(2, all - 1), all, all + 5, FormatReader.NO_LIMIT }) {
            List<Long> expected = limit == FormatReader.NO_LIMIT ? kept : kept.subList(0, Math.min(limit, all));
            List<String> warnings = new ArrayList<>();
            assertEquals("limit " + limit, expected, readIdsSkippingRows(file, unsignedQty, limit, warnings));
            assertThat("limit " + limit, String.join(";", warnings), containsString("skipping their rows"));
        }
    }

    /**
     * The {@code id} of each row a {@code skip_row} read of {@code id} and {@code items.qty} returns. Its warnings go to
     * {@code warnings}.
     */
    private List<Long> readIdsSkippingRows(StorageObject file, DatasetField column, int rowLimit, List<String> warnings)
        throws IOException {
        List<String> projection = List.of("id", "items.qty");
        FormatReadContext context = FormatReadContext.builder()
            .projectedColumns(projection)
            .batchSize(between(1, 5))
            .rowLimit(rowLimit)
            .errorPolicy(ErrorPolicy.LENIENT)
            .informationalWarningSink(warnings::add)
            .build();
        List<Long> ids = new ArrayList<>();
        try (
            FormatReader reader = newReader();
            FormatReader expanding = reader.withExpansion(List.of(column));
            CloseableIterator<Page> pages = expanding.read(file, context)
        ) {
            while (pages.hasNext()) {
                Page page = pages.next();
                try {
                    for (int p = 0; p < page.getPositionCount(); p++) {
                        ids.add((Long) BlockUtils.toJavaObject(page.getBlock(0), p));
                    }
                } finally {
                    page.releaseBlocks();
                }
            }
        }
        return ids;
    }

    private static MessageType schema(ItemsShape shape) {
        Types.MessageTypeBuilder message = Types.buildMessage();
        message.required(PrimitiveTypeName.INT64).named("id");
        message.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("name");
        switch (shape) {
            case ABSENT -> {
            }
            case KEYWORD -> message.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("items");
            case LIST_OF_STRUCTS -> message.addField(items());
            case LIST_OF_STRUCTS_AND_DOTTED_COLUMN -> {
                message.addField(items());
                message.optional(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("items.qty");
            }
        }
        return message.named("m");
    }

    /** {@code items}: a standard three-level list of structs of {@code qty}, {@code sku} and a list of keywords {@code tags}. */
    private static GroupType items() {
        Type tags = Types.optionalList().optionalElement(PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("tags");
        GroupType element = Types.optionalGroup()
            .optional(PrimitiveTypeName.INT64)
            .named("qty")
            .optional(PrimitiveTypeName.BINARY)
            .as(LogicalTypeAnnotation.stringType())
            .named("sku")
            .addField(tags)
            .named("element");
        return Types.optionalList().element(element).named("items");
    }

    private static Group group(SimpleGroupFactory factory, Row row, ItemsShape shape) {
        Group group = factory.newGroup();
        group.add("id", row.id());
        if (row.name() != null) {
            group.add("name", row.name());
        }
        switch (shape) {
            case ABSENT -> {
            }
            case KEYWORD -> {
                if (row.items() != null) {
                    group.add("items", "x");
                }
            }
            case LIST_OF_STRUCTS -> addItems(group, row);
            case LIST_OF_STRUCTS_AND_DOTTED_COLUMN -> {
                addItems(group, row);
                group.add("items.qty", TOP_LEVEL_ITEMS_QTY);
            }
        }
        return group;
    }

    private static void addItems(Group group, Row row) {
        if (row.items() == null) {
            return;
        }
        Group items = group.addGroup("items");
        for (Element element : row.items()) {
            Group entry = items.addGroup("list");
            if (element == null) {
                continue;
            }
            Group struct = entry.addGroup("element");
            if (element.qty() != null) {
                struct.add("qty", element.qty());
            }
            if (element.sku() != null) {
                struct.add("sku", element.sku());
            }
            if (element.tags() != null) {
                Group tags = struct.addGroup("tags");
                for (String tag : element.tags()) {
                    Group tagEntry = tags.addGroup("list");
                    if (tag != null) {
                        tagEntry.add("element", tag);
                    }
                }
            }
        }
    }

    /** A column of another type reads null, and the reader says so. A file without the column needs no warning. */
    @Override
    protected List<String> warningsFor(ItemsShape shape) {
        if (shape == ItemsShape.KEYWORD) {
            return List.of(
                "Some columns in [] have a type the query cannot read; returning null",
                "column [items]: [keyword] in the file, [a list of structs] in the query"
            );
        }
        return List.of();
    }
}
