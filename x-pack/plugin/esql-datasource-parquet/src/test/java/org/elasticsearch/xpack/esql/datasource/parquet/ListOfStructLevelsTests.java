/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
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
import org.elasticsearch.test.ESTestCase;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Checks that the repetition and definition levels of the leaves of a {@code list<struct>} give, in one pass and without extra IO,
 * the offsets, the absent-list mask, element presence and per-field nulls of the list, and that two leaves of the same list agree on
 * them. Reads raw levels through the same {@code ColumnReadStoreImpl} setup the reader uses.
 */
public class ListOfStructLevelsTests extends ESTestCase {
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

    record Elem(String type, Long ttl) {}

    /**
     * What one leaf's levels say about the rows. {@code def} meaning for maxDef=4: 0 absent list, 1 empty, 2 null element, 3 null field,
     * 4 value.
     */
    record Leaf(String path, int maxDef, List<int[]> entries, List<Object> values) {}

    public void testLeavesOfAListAgreeOnItsStructure() throws Exception {
        MessageType schema = MessageTypeParser.parseMessageType(SCHEMA);
        List<List<Elem>> rows = new ArrayList<>();
        rows.add(List.of(new Elem("CNAME", 30L), new Elem("A", 300L)));
        rows.add(List.of(new Elem("A", 60L)));
        rows.add(List.of()); // empty list
        rows.add(List.of(new Elem("A", 10L), new Elem("CNAME", 300L)));
        rows.add(null); // absent list
        rows.add(Arrays.asList(new Elem("A", 60L), null)); // null element
        rows.add(List.of(new Elem("CNAME", null))); // null field

        Path file = createTempDir().resolve("dns.parquet");
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(new LocalOutputFile(file))
                .withConf(new PlainParquetConfiguration())
                .withCodecFactory(new PlainCompressionCodecFactory())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int r = 0; r < rows.size(); r++) {
                Group g = factory.newGroup();
                g.add("question", "r" + (r + 1));
                List<Elem> row = rows.get(r);
                if (row != null) {
                    Group list = g.addGroup("answers");
                    for (Elem e : row) {
                        Group slot = list.addGroup("list");
                        if (e != null) {
                            Group element = slot.addGroup("element");
                            if (e.type() != null) {
                                element.append("type", e.type());
                            }
                            if (e.ttl() != null) {
                                element.append("ttl", e.ttl());
                            }
                        }
                    }
                }
                writer.write(g);
            }
        }

        List<Leaf> leaves = new ArrayList<>();
        ParquetReadOptions options = PlainParquetReadOptions.builder(new PlainCompressionCodecFactory()).build();
        try (ParquetFileReader reader = ParquetFileReader.open(new LocalInputFile(file), options)) {
            String createdBy = reader.getFooter().getFileMetaData().getCreatedBy();
            PageReadStore rowGroup = reader.readNextRowGroup();
            ColumnReadStoreImpl store = new ColumnReadStoreImpl(
                rowGroup,
                new ParquetColumnDecoding.NoOpGroupConverter(schema),
                schema,
                createdBy != null ? createdBy : ""
            );
            for (ColumnDescriptor descriptor : schema.getColumns()) {
                if (descriptor.getMaxRepetitionLevel() == 0) {
                    continue;
                }
                ColumnReader cr = store.getColumnReader(descriptor);
                List<int[]> entries = new ArrayList<>();
                List<Object> values = new ArrayList<>();
                long total = cr.getTotalValueCount();
                for (long i = 0; i < total; i++) {
                    int rep = cr.getCurrentRepetitionLevel();
                    int def = cr.getCurrentDefinitionLevel();
                    entries.add(new int[] { rep, def });
                    if (def == descriptor.getMaxDefinitionLevel()) {
                        values.add(
                            descriptor.getPrimitiveType().getPrimitiveTypeName().name().equals("INT64")
                                ? (Object) cr.getLong()
                                : cr.getBinary().toStringUsingUTF8()
                        );
                    } else {
                        values.add(null);
                    }
                    cr.consume();
                }
                leaves.add(new Leaf(String.join(".", descriptor.getPath()), descriptor.getMaxDefinitionLevel(), entries, values));
            }
        }

        Leaf a = leaves.get(0);
        Leaf b = leaves.get(1);
        assertEquals("answers.list.element.type", a.path());
        assertEquals("answers.list.element.ttl", b.path());
        int[] firstA = new int[rows.size() + 1];
        int[] firstB = new int[rows.size() + 1];
        String statusA = structure(a, firstA, rows.size());
        String statusB = structure(b, firstB, rows.size());

        assertArrayEquals(new int[] { 0, 2, 3, 3, 5, 5, 7, 8 }, firstA);
        assertArrayEquals(firstA, firstB);
        assertEquals("VVEVAVV", statusA);
        assertEquals(statusA, statusB);
        assertEquals("PPPPPP-P", presence(a));
        assertEquals(presence(a), presence(b));
        assertEquals(Arrays.asList("CNAME", "A", "A", "A", "CNAME", "A", null, "CNAME"), elementValues(a));
        assertEquals(Arrays.asList(30L, 300L, 60L, 10L, 300L, 60L, null, null), elementValues(b));
    }

    private static String presence(Leaf leaf) {
        StringBuilder presence = new StringBuilder();
        for (int[] e : leaf.entries()) {
            if (e[1] >= 2) {
                presence.append(e[1] >= 3 ? 'P' : '-');
            }
        }
        return presence.toString();
    }

    /** Fills {@code first} from the entries of a leaf and returns one letter per row: V values, E empty, A absent. */
    private static String structure(Leaf leaf, int[] first, int rowCount) {
        StringBuilder states = new StringBuilder();
        int row = -1;
        int elements = 0;
        for (int[] e : leaf.entries()) {
            int rep = e[0];
            int def = e[1];
            if (rep == 0) {
                row++;
                first[row] = elements;
                states.append(def == 0 ? 'A' : def == 1 ? 'E' : 'V');
            }
            if (def >= 2) {
                elements++;
            }
        }
        first[rowCount] = elements;
        return states.toString();
    }

    private static List<Object> elementValues(Leaf leaf) {
        List<Object> out = new ArrayList<>();
        for (int i = 0; i < leaf.entries().size(); i++) {
            if (leaf.entries().get(i)[1] >= 2) {
                out.add(leaf.values().get(i));
            }
        }
        return out;
    }
}
