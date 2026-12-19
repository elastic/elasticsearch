/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.datasources;

import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.example.data.simple.convert.GroupRecordConverter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.LocalInputFile;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.io.RecordReader;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.core.SuppressForbidden;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Build-time generator for Parquet fixtures with nested lists that a CSV cannot describe: null elements, structs and maps
 * inside elements, every element type, and a file of many small row groups and pages with one very long list.
 * <p>
 * Usage: {@code <fixture> <output.parquet> [--codec C] [--row-group-rows N] [--page-size BYTES]}, where {@code fixture} is
 * one of {@code nested_shapes}, {@code nested_big} or {@code nested_types}. The schema of each is parsed from its text and
 * its rows follow a formula, so a test can compute what it expects. After writing, the file is read back and compared row
 * by row with what was written.
 */
public final class NestedParquetFixtureGenerator {

    private NestedParquetFixtureGenerator() {}

    private static final Logger logger = LoggerFactory.getLogger(NestedParquetFixtureGenerator.class);

    /** Rows of {@code nested_big}. */
    public static final int BIG_ROWS = 5000;
    /** The row of {@code nested_big} with a long list. */
    public static final int BIG_LONG_ROW = 2500;
    /** Elements in the list of {@link #BIG_LONG_ROW}. */
    public static final int BIG_LONG_ROW_ELEMENTS = 20_000;

    private record Fixture(String schema, int defaultRowGroupRows, int defaultPageSize, RowWriter rows) {}

    @FunctionalInterface
    private interface RowWriter {
        void write(SimpleGroupFactory factory, List<Group> out);
    }

    @SuppressForbidden(reason = "main method for Gradle JavaExec task needs System.err and Path.of")
    public static void main(String[] args) throws IOException {
        if (args.length < 2 || args.length % 2 != 0) {
            System.err.println("Usage: NestedParquetFixtureGenerator <fixture> <output.parquet> [--codec C] [--row-group-rows N]");
            System.err.println("       [--page-size BYTES]; fixtures: nested_shapes, nested_big, nested_types");
            System.exit(1);
        }
        Fixture fixture = fixture(args[0]);
        Path output = Path.of(args[1]);
        CompressionCodecName codec = CompressionCodecName.UNCOMPRESSED;
        int rowGroupRows = fixture.defaultRowGroupRows();
        int pageSize = fixture.defaultPageSize();
        for (int i = 2; i < args.length; i += 2) {
            switch (args[i]) {
                case "--codec" -> codec = CompressionCodecName.valueOf(args[i + 1]);
                case "--row-group-rows" -> rowGroupRows = Integer.parseInt(args[i + 1]);
                case "--page-size" -> pageSize = Integer.parseInt(args[i + 1]);
                default -> throw new IllegalArgumentException("unknown argument [" + args[i] + "]");
            }
        }
        MessageType schema = MessageTypeParser.parseMessageType(fixture.schema());
        List<Group> rows = new ArrayList<>();
        fixture.rows().write(new SimpleGroupFactory(schema), rows);
        Files.createDirectories(output.getParent());
        Files.deleteIfExists(output);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(output))
                .withType(schema)
                .withCompressionCodec(codec)
                .withRowGroupRowCountLimit(rowGroupRows)
                .withRowGroupSize(Long.MAX_VALUE)
                .withPageSize(pageSize)
                .withMinRowCountForPageSizeCheck(1)
                .withMaxRowCountForPageSizeCheck(1)
                .build()
        ) {
            for (Group row : rows) {
                writer.write(row);
            }
        }
        int rowGroups = verify(output, schema, rows);
        logger.info("Generated Parquet fixture ({}): {}, {} rows in {} row groups", codec, output, rows.size(), rowGroups);
    }

    /** Reads the file back and compares every row with what was written; gives the number of row groups. */
    private static int verify(Path file, MessageType schema, List<Group> written) throws IOException {
        int rowGroups = 0;
        int row = 0;
        try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file))) {
            if (reader.getRecordCount() != written.size()) {
                throw new IllegalStateException("file has [" + reader.getRecordCount() + "] rows, wrote [" + written.size() + "]");
            }
            PageReadStore store;
            while ((store = reader.readNextRowGroup()) != null) {
                rowGroups++;
                RecordReader<Group> records = new ColumnIOFactory().getColumnIO(schema)
                    .getRecordReader(store, new GroupRecordConverter(schema));
                for (long i = 0; i < store.getRowCount(); i++) {
                    String read = records.read().toString();
                    String expected = written.get(row).toString();
                    if (read.equals(expected) == false) {
                        throw new IllegalStateException("row [" + row + "] reads [" + read + "], wrote [" + expected + "]");
                    }
                    row++;
                }
            }
        }
        if (row != written.size()) {
            throw new IllegalStateException("read [" + row + "] rows, wrote [" + written.size() + "]");
        }
        return rowGroups;
    }

    private static Fixture fixture(String name) {
        return switch (name) {
            case "nested_shapes" -> new Fixture(SHAPES_SCHEMA, 2, 1024 * 1024, NestedParquetFixtureGenerator::shapes);
            case "nested_big" -> new Fixture(BIG_SCHEMA, 300, 1024, NestedParquetFixtureGenerator::big);
            case "nested_types" -> new Fixture(TYPES_SCHEMA, 1000, 1024 * 1024, NestedParquetFixtureGenerator::types);
            default -> throw new IllegalArgumentException("unknown fixture [" + name + "]");
        };
    }

    private static final String SHAPES_SCHEMA = """
        message nested_shapes {
          required int64 id;
          optional binary name (UTF8);
          optional group items (LIST) {
            repeated group list {
              optional group element {
                optional binary sku (UTF8);
                optional int64 qty;
                optional group meta {
                  optional int32 code;
                  optional binary note (UTF8);
                }
                optional group tags (LIST) {
                  repeated group list {
                    optional binary element (UTF8);
                  }
                }
                optional group attrs (MAP) {
                  repeated group key_value {
                    required binary key (UTF8);
                    optional int64 value;
                  }
                }
              }
            }
          }
        }
        """;

    /**
     * Six rows, two to a row group. Row 1: {@code {x, 1, meta {10, m1}, tags [t1], attrs {k: 1}}} and {@code {y, 2}} with no
     * meta. Row 2: a null list. Row 3: an empty list. Row 4: a null element, then {@code {z, 3, meta {null, m4}}}. Row 5:
     * {@code {null, null, meta {30, null}}}. Row 6: {@code {w, 6, meta {60, m6}}}. Row {@code r} is named {@code n<r>}.
     */
    private static void shapes(SimpleGroupFactory factory, List<Group> out) {
        Group one = factory.newGroup().append("id", 1L).append("name", "n1");
        Group oneItems = one.addGroup("items");
        Group x = oneItems.addGroup("list").addGroup("element").append("sku", "x").append("qty", 1L);
        x.addGroup("meta").append("code", 10).append("note", "m1");
        x.addGroup("tags").addGroup("list").append("element", "t1");
        x.addGroup("attrs").addGroup("key_value").append("key", "k").append("value", 1L);
        oneItems.addGroup("list").addGroup("element").append("sku", "y").append("qty", 2L);
        out.add(one);

        out.add(factory.newGroup().append("id", 2L).append("name", "n2"));

        Group three = factory.newGroup().append("id", 3L).append("name", "n3");
        three.addGroup("items");
        out.add(three);

        Group four = factory.newGroup().append("id", 4L).append("name", "n4");
        Group fourItems = four.addGroup("items");
        fourItems.addGroup("list");
        Group z = fourItems.addGroup("list").addGroup("element").append("sku", "z").append("qty", 3L);
        z.addGroup("meta").append("note", "m4");
        out.add(four);

        Group five = factory.newGroup().append("id", 5L).append("name", "n5");
        five.addGroup("items").addGroup("list").addGroup("element").addGroup("meta").append("code", 30);
        out.add(five);

        Group six = factory.newGroup().append("id", 6L).append("name", "n6");
        Group w = six.addGroup("items").addGroup("list").addGroup("element").append("sku", "w").append("qty", 6L);
        w.addGroup("meta").append("code", 60).append("note", "m6");
        out.add(six);
    }

    private static final String BIG_SCHEMA = """
        message nested_big {
          required int64 id;
          optional binary name (UTF8);
          optional group items (LIST) {
            repeated group list {
              optional group element {
                optional binary sku (UTF8);
                optional int64 qty;
              }
            }
          }
        }
        """;

    /**
     * {@link #BIG_ROWS} rows, {@code id = r} and {@code name = "n" + r}. The list of row {@code r} is null when
     * {@code r % 10 == 5}, empty when {@code r % 10 == 0}, and has {@code r % 5} elements otherwise; row
     * {@link #BIG_LONG_ROW} has {@link #BIG_LONG_ROW_ELEMENTS} elements. Element {@code k} has {@code sku = "s" + (k % 3)}
     * and {@code qty = r * 1000000 + k}.
     */
    private static void big(SimpleGroupFactory factory, List<Group> out) {
        for (int r = 0; r < BIG_ROWS; r++) {
            Group g = factory.newGroup().append("id", (long) r).append("name", "n" + r);
            int elements;
            if (r == BIG_LONG_ROW) {
                elements = BIG_LONG_ROW_ELEMENTS;
            } else if (r % 10 == 5) {
                elements = -1;
            } else if (r % 10 == 0) {
                elements = 0;
            } else {
                elements = r % 5;
            }
            if (elements >= 0) {
                Group items = g.addGroup("items");
                for (int k = 0; k < elements; k++) {
                    items.addGroup("list").addGroup("element").append("sku", "s" + (k % 3)).append("qty", r * 1_000_000L + k);
                }
            }
            out.add(g);
        }
    }

    private static final String TYPE_FIELDS = """
        optional boolean b;
        optional int32 i32;
        optional int64 i64;
        optional int32 u32 (INTEGER(32,false));
        optional int64 u64 (INTEGER(64,false));
        optional float f;
        optional double d;
        optional int64 dec (DECIMAL(18,2));
        optional binary s (UTF8);
        optional int32 dt (DATE);
        optional int64 ts_ms (TIMESTAMP(MILLIS,true));
        optional int64 ts_us (TIMESTAMP(MICROS,true));
        optional int64 ts_ns (TIMESTAMP(NANOS,true));
        optional fixed_len_byte_array(16) uuid (UUID);
        optional binary raw;
        """;

    /** Each field of {@link #TYPE_FIELDS} at the top level, named {@code t_<field>}, and as a field of the elements of items. */
    private static final String TYPES_SCHEMA = "message nested_types { required int64 id; "
        + TYPE_FIELDS.replaceAll(" (\\w+)( \\(|;)", " t_$1$2")
        + " optional group items (LIST) { repeated group list { optional group element { "
        + TYPE_FIELDS
        + " } } } }";

    /**
     * Three rows. Row 1 has three elements: the largest value of each type, the smallest, and one with every field null. Row
     * 2 has a null list. Row 3 has one element with the high bit of each unsigned type set. The top-level column
     * {@code t_<field>} of a row holds the value of {@code <field>} in its first element, so a test can compare the two reads.
     */
    private static void types(SimpleGroupFactory factory, List<Group> out) {
        Object[] max = {
            true,
            Integer.MAX_VALUE,
            Long.MAX_VALUE,
            -1,
            -1L,
            1.5f,
            Double.MAX_VALUE,
            12345L,
            "héllo",
            19000,
            1700000000123L,
            1700000000123456L,
            1700000000123456789L,
            uuid(0x0123456789abcdefL, 0xfedcba9876543210L),
            "raw0" };
        Object[] min = {
            false,
            Integer.MIN_VALUE,
            Long.MIN_VALUE,
            0,
            0L,
            -0.25f,
            Double.MIN_VALUE,
            -1L,
            "",
            -1,
            -1L,
            0L,
            1L,
            uuid(-1L, -1L),
            "" };
        Object[] highBit = { true, 0, 0L, Integer.MIN_VALUE, Long.MIN_VALUE, 0f, 0d, 0L, "z", 0, 0L, 0L, 0L, uuid(0L, 0L), "r" };
        Group one = factory.newGroup().append("id", 1L);
        appendFields(one, "t_", max);
        Group oneItems = one.addGroup("items");
        appendFields(oneItems.addGroup("list").addGroup("element"), "", max);
        appendFields(oneItems.addGroup("list").addGroup("element"), "", min);
        oneItems.addGroup("list").addGroup("element");
        out.add(one);

        out.add(factory.newGroup().append("id", 2L));

        Group three = factory.newGroup().append("id", 3L);
        appendFields(three, "t_", highBit);
        appendFields(three.addGroup("items").addGroup("list").addGroup("element"), "", highBit);
        out.add(three);
    }

    private static final String[] TYPE_NAMES = {
        "b",
        "i32",
        "i64",
        "u32",
        "u64",
        "f",
        "d",
        "dec",
        "s",
        "dt",
        "ts_ms",
        "ts_us",
        "ts_ns",
        "uuid",
        "raw" };

    private static void appendFields(Group group, String prefix, Object[] values) {
        for (int i = 0; i < TYPE_NAMES.length; i++) {
            String field = prefix + TYPE_NAMES[i];
            switch (values[i]) {
                case Boolean v -> group.append(field, v);
                case Integer v -> group.append(field, v);
                case Long v -> group.append(field, v);
                case Float v -> group.append(field, v);
                case Double v -> group.append(field, v);
                case String v -> group.append(field, Binary.fromString(v));
                case Binary v -> group.append(field, v);
                default -> throw new IllegalArgumentException("unexpected value [" + values[i] + "]");
            }
        }
    }

    private static Binary uuid(long high, long low) {
        return Binary.fromConstantByteArray(ByteBuffer.allocate(16).putLong(high).putLong(low).array());
    }
}
