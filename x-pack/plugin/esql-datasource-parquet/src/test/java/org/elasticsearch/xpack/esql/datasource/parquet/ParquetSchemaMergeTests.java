/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.datasource.parquet;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.LocalOutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.common.breaker.NoopCircuitBreaker;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.compute.data.BlockFactory;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.xpack.esql.datasources.SchemaReconciliation;
import org.elasticsearch.xpack.esql.datasources.spi.AbstractTestStorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.DatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ListDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.MapDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.SourceMetadata;
import org.elasticsearch.xpack.esql.datasources.spi.StorageObject;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.datasources.spi.StructDatasetField;
import org.elasticsearch.xpack.esql.datasources.spi.ValueDatasetField;
import org.junit.AfterClass;
import org.junit.BeforeClass;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.function.Supplier;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.containsString;

/**
 * How the schemas of a dataset's Parquet files become one, as a table to read. The files are written and read back, so a case
 * starts from what the reader says a file holds. In a file a field is optional unless it ends in {@code !}; in the result,
 * {@code !} marks a field that is never null.
 */
public class ParquetSchemaMergeTests extends ESTestCase {

    /** One directory for all the files: every case writes several, and a test can only make so many directories. */
    private static Path directory;

    private final BlockFactory blockFactory = BlockFactory.builder(BigArrays.NON_RECYCLING_INSTANCE)
        .breaker(NoopCircuitBreaker.INSTANCE)
        .build();

    /**
     * What the files' schemas merge to. {@code WARNS} marks a merge that tells the user about a column. Every case is also
     * merged with the files in reverse, which may only change the order of the columns.
     */
    private static final String MERGES = """
        # scalars
        a: int | a: int => a: integer
        a: int | a: long => a: long
        a: int | a: double => a: double
        a: long | a: double => a: double WARNS
        a: float | a: double => a: double
        a: int | a: string => a: keyword WARNS
        a: bool | a: int => a: keyword WARNS
        a: bool | a: string => a: keyword WARNS
        a: date | a: ts_ms => a: datetime
        a: ts_ms | a: ts_us => a: date_nanos
        a: ts_ms | a: string => a: keyword WARNS
        a: ts_ms | a: long => a: keyword WARNS
        a: ulong | a: long => a: keyword WARNS
        a: ulong | a: double => a: keyword WARNS
        a: bson | a: bson => a: unsupported
        a: bson | a: string => a: unsupported WARNS

        # missing columns and nullability
        a: int! | a: int! => a: integer!
        a: int! | a: int => a: integer
        a: int! | b: int! => a: integer, b: integer
        a: int, b: int | b: int, a: int => a: integer, b: integer
        a: int, b: int | b: int, c: int => a: integer, b: integer, c: integer

        # top-level structs, flattened
        s: struct<x: int> | s: struct<x: long> => s.x: long
        s: struct<x: int> | s: struct<y: int> => s.x: integer, s.y: integer
        s: struct<x: struct<y: int>> | s: struct<x: struct<y: string, z: int>> => s.x.y: keyword, s.x.z: integer WARNS
        s: struct<x: int!>! | s: struct<x: int!> => s.x: integer
        s: int | s: struct<x: int> => s: integer, s.x: integer
        s: struct<x: int> | s: struct<x: struct<y: int>> => s.x: integer, s.x.y: integer

        # dotted names against structs
        s.x: int | s: struct<x: int> => s.x: integer
        s.x: int | s: struct<x: string> => s.x: keyword WARNS
        s.x: int | s: struct<x: list<struct<y: int>>> => s.x: unsupported WARNS
        s: struct<x.y: int> | s: struct<x: struct<y: long>> => s.x.y: long
        s.x.y: int | s.x: struct<y: long> => s.x.y: long
        s: int, s.x: int | s: struct<x: int> => s: integer, s.x: integer
        s: int, s.x: int | s: struct<x: int>, t: int => s: integer, s.x: integer, t: integer

        # lists of values
        a: list<int> | a: list<long> => a: long
        a: list<int> | a: int => a: integer
        a: list<int> | a: string => a: keyword WARNS
        a: list<int> | a: list<struct<x: int>> => a: unsupported WARNS
        a: list<int> | a: list<list<int>> => a: unsupported WARNS

        # lists of structs
        a: list<struct<x: int>> | a: list<struct<x: int>> => a: list<struct<x: integer>>
        a: list<struct<x: int>> | a: list<struct<x: long>> => a: list<struct<x: long>>
        a: list<struct<x: int>> | a: list<struct<x: string>> => a: list<struct<x: keyword>>
        a: list<struct<x: int>> | a: list<struct<y: int>> => a: list<struct<x: integer, y: integer>>
        a: list<struct<x: int!>!>! | a: list<struct<x: int!>!>! => a: list<struct<x: integer>>!
        a: list<struct<x: int!>!>! | a: list<struct<x: int!, y: int!>!>! => a: list<struct<x: integer, y: integer>>!
        a: list<struct<x: int!>!>! | b: int => a: list<struct<x: integer>>, b: integer
        a: list<struct<x: bson>> | a: list<struct<x: int>> => a: list<struct<x: unsupported>>
        a: list<struct<x: int>> | a: list<struct<x: list<int>>> => a: list<struct<x: unsupported>>
        a: list<struct<x: int>> | a: list<struct<x: struct<y: int>>> => a: list<struct<x: unsupported>>
        a: list<struct<x: struct<y: int>>> | a: list<struct<x: struct<y: long, z: int>>> =>\
        a: list<struct<x: struct<y: long, z: integer>>>
        a: list<struct<x: list<struct<y: int>>>> | a: list<struct<x: list<struct<y: double, z: int>>>> =>\
        a: list<struct<x: list<struct<y: double, z: integer>>>>
        a: list<struct<x: list<struct<y: int>>>> | a: list<struct<x: map<string, int>>> => a: list<struct<x: unsupported>>
        a: list<struct<x.y: int>> | a: list<struct<x: struct<y: int>>> => a: list<struct<x: struct<y: integer>, x.y: integer>>
        a: list<struct<x.y: int, x: struct<y: int>>> | a: list<struct<x.y: long, x: struct<y: string>>> =>\
        a: list<struct<x: struct<y: keyword>, x.y: long>>

        # a list of structs against something else
        a: list<struct<x: int>> | a: int => a: unsupported WARNS
        a: list<struct<x: int>> | a: string => a: unsupported WARNS
        a: list<struct<x: int>> | a: bson => a: unsupported WARNS
        a: list<struct<x: int>> | a: struct<x: int> => a: list<struct<x: integer>>, a.x: integer
        a: list<struct<x: int>> | a: map<string, int> => a: unsupported WARNS
        a: list<struct<x: int>> | a: variant => a: unsupported WARNS
        s: struct<a: list<struct<x: int>>> | s: struct<a: list<struct<x: long, y: int>>> => s.a: list<struct<x: long, y: integer>>
        s.a: list<struct<x: int>> | s: struct<a: list<struct<y: int>>> => s.a: list<struct<x: integer, y: integer>>

        # lists of lists
        a: list<list<int>> | a: list<list<long>> => a: list<list<long>>
        a: list<list<int>> | a: list<struct<x: int>> => a: list<unsupported>
        a: list<list<struct<x: int>>> | a: list<list<struct<y: int>>> => a: list<list<struct<x: integer, y: integer>>>

        # maps
        m: map<string, int> | m: map<string, long> => m: map<keyword, long>
        m: map<string, int> | m: map<int, int> => m: map<keyword, integer>
        m: map<string, int> | m: map<string, string> => m: map<keyword, keyword>
        m: map<string, struct<x: int>> | m: map<string, struct<x: long, y: int>> => m: map<keyword, struct<x: long, y: integer>>
        m: map<string, int> | m: map<string, struct<x: int>> => m: map<keyword, unsupported>
        m: map<string, list<struct<x: int>>> | m: map<string, list<struct<y: int>>> =>\
        m: map<keyword, list<struct<x: integer, y: integer>>>
        m: map<string, int> | m: int => m: unsupported WARNS
        m: map<string, int> | m: variant => m: unsupported WARNS

        # variants
        v: variant | v: variant => v: unsupported
        v: variant | v: struct<metadata: string> => v: unsupported, v.metadata: keyword

        # names used inside the description
        a: list<struct<_element: int>> | a: list<struct<_element: long>> => a: list<struct<_element: long>>
        s: struct<_key: int> | s: map<string, int> => s._key: integer, s: map<keyword, integer>

        # three files
        a: int | a: long | a: double => a: double WARNS
        a: int | a: double | a: string => a: keyword WARNS
        a: int | a: list<struct<x: int>> | a: int => a: unsupported WARNS
        a: list<struct<x: int>> | a: int | a: list<struct<x: int>> => a: unsupported WARNS
        a: list<struct<x: int>> | a: list<struct<y: int>> | a: list<struct<z: int>> =>\
        a: list<struct<x: integer, y: integer, z: integer>>
        a: list<struct<x: int>> | a: list<struct<x: bson>> | a: list<struct<x: int>> => a: list<struct<x: unsupported>>
        a: list<struct<x: int>> | b: int | a: list<struct<x: int>> => a: list<struct<x: integer>>, b: integer
        a: bson | a: bson | a: int => a: unsupported WARNS
        """;

    /** What {@code strict} says about the same files: {@code same}, or how the first file that differs does. */
    private static final String STRICT = """
        a: int | a: int => same
        a: int | a: long => [2]: column [a] is [long], in [1] it is [integer]
        a: int | a: double => [2]: column [a] is [double], in [1] it is [integer]
        a: long | a: double => [2]: column [a] is [double], in [1] it is [long]
        a: float | a: double => same
        a: int | a: string => [2]: column [a] is [keyword], in [1] it is [integer]
        a: bool | a: int => [2]: column [a] is [integer], in [1] it is [boolean]
        a: bool | a: string => [2]: column [a] is [keyword], in [1] it is [boolean]
        a: date | a: ts_ms => same
        a: ts_ms | a: ts_us => [2]: column [a] is [date_nanos], in [1] it is [datetime]
        a: ts_ms | a: string => [2]: column [a] is [keyword], in [1] it is [datetime]
        a: ts_ms | a: long => [2]: column [a] is [long], in [1] it is [datetime]
        a: ulong | a: long => [2]: column [a] is [long], in [1] it is [unsigned_long]
        a: ulong | a: double => [2]: column [a] is [double], in [1] it is [unsigned_long]
        a: bson | a: bson => same
        a: bson | a: string => [2]: column [a] is [keyword], in [1] it is [unsupported]
        a: int! | a: int! => same
        a: int! | a: int => same
        a: int! | b: int! => [2]: column 0 is [b], in [1] it is [a]
        a: int, b: int | b: int, a: int => [2]: column 0 is [b], in [1] it is [a]
        a: int, b: int | b: int, c: int => [2]: column 0 is [b], in [1] it is [a]
        s: struct<x: int> | s: struct<x: long> => [2]: column [s.x] is [long], in [1] it is [integer]
        s: struct<x: int> | s: struct<y: int> => [2]: column 0 is [s.y], in [1] it is [s.x]
        s: struct<x: struct<y: int>> | s: struct<x: struct<y: string, z: int>> => [2] has [2] columns, [1] has [1]
        s: struct<x: int!>! | s: struct<x: int!> => same
        s: int | s: struct<x: int> => [2]: column 0 is [s.x], in [1] it is [s]
        s: struct<x: int> | s: struct<x: struct<y: int>> => [2]: column 0 is [s.x.y], in [1] it is [s.x]
        s.x: int | s: struct<x: int> => same
        s.x: int | s: struct<x: string> => [2]: column [s.x] is [keyword], in [1] it is [integer]
        s.x: int | s: struct<x: list<struct<y: int>>> => [2]: column [s.x] is [list], in [1] it is [integer]
        s: struct<x.y: int> | s: struct<x: struct<y: long>> => [2]: column [s.x.y] is [long], in [1] it is [integer]
        s.x.y: int | s.x: struct<y: long> => [2]: column [s.x.y] is [long], in [1] it is [integer]
        s: int, s.x: int | s: struct<x: int> => [2] has [1] columns, [1] has [2]
        s: int, s.x: int | s: struct<x: int>, t: int => [2]: column 0 is [s.x], in [1] it is [s]
        a: list<int> | a: list<long> => [2]: column [a] is [long], in [1] it is [integer]
        a: list<int> | a: int => same
        a: list<int> | a: string => [2]: column [a] is [keyword], in [1] it is [integer]
        a: list<int> | a: list<struct<x: int>> => [2]: column [a] is [list], in [1] it is [integer]
        a: list<int> | a: list<list<int>> => [2]: column [a] is [list], in [1] it is [integer]
        a: list<struct<x: int>> | a: list<struct<x: int>> => same
        a: list<struct<x: int>> | a: list<struct<x: long>> => [2]: column [a.x] is [long], in [1] it is [integer]
        a: list<struct<x: int>> | a: list<struct<x: string>> => [2]: column [a.x] is [keyword], in [1] it is [integer]
        a: list<struct<x: int>> | a: list<struct<y: int>> => [2] has no column [a.x], which [1] has
        a: list<struct<x: int!>!>! | a: list<struct<x: int!>!>! => same
        a: list<struct<x: int!>!>! | a: list<struct<x: int!, y: int!>!>! => [1] has no column [a.y], which [2] has
        a: list<struct<x: int!>!>! | b: int => [2]: column 0 is [b], in [1] it is [a]
        a: list<struct<x: bson>> | a: list<struct<x: int>> => [2]: column [a.x] is [integer], in [1] it is [unsupported]
        a: list<struct<x: int>> | a: list<struct<x: list<int>>> => [2]: column [a.x] is [list], in [1] it is [integer]
        a: list<struct<x: int>> | a: list<struct<x: struct<y: int>>> => [2]: column [a.x] is [struct], in [1] it is [integer]
        a: list<struct<x: struct<y: int>>> | a: list<struct<x: struct<y: long, z: int>>> =>\
        [2]: column [a.x.y] is [long], in [1] it is [integer]
        a: list<struct<x: list<struct<y: int>>>> | a: list<struct<x: list<struct<y: double, z: int>>>> =>\
        [2]: column [a.x.y] is [double], in [1] it is [integer]
        a: list<struct<x: list<struct<y: int>>>> | a: list<struct<x: map<string, int>>> =>\
        [2]: column [a.x] is [map], in [1] it is [list]
        a: list<struct<x.y: int>> | a: list<struct<x: struct<y: int>>> => [1] has no column [a.x], which [2] has
        a: list<struct<x.y: int, x: struct<y: int>>> | a: list<struct<x.y: long, x: struct<y: string>>> =>\
        [2]: column [a.x.y] is [keyword], in [1] it is [integer]
        a: list<struct<x: int>> | a: int => [2]: column [a] is [integer], in [1] it is [list]
        a: list<struct<x: int>> | a: string => [2]: column [a] is [keyword], in [1] it is [list]
        a: list<struct<x: int>> | a: bson => [2]: column [a] is [unsupported], in [1] it is [list]
        a: list<struct<x: int>> | a: struct<x: int> => [2]: column 0 is [a.x], in [1] it is [a]
        a: list<struct<x: int>> | a: map<string, int> => [2]: column [a] is [map], in [1] it is [list]
        a: list<struct<x: int>> | a: variant => [2]: column [a] is [unsupported], in [1] it is [list]
        s: struct<a: list<struct<x: int>>> | s: struct<a: list<struct<x: long, y: int>>> =>\
        [2]: column [s.a.x] is [long], in [1] it is [integer]
        s.a: list<struct<x: int>> | s: struct<a: list<struct<y: int>>> => [2] has no column [s.a.x], which [1] has
        a: list<list<int>> | a: list<list<long>> => [2]: column [a] element element is [long], in [1] it is [integer]
        a: list<list<int>> | a: list<struct<x: int>> => [2]: column [a] element is [struct], in [1] it is [list]
        a: list<list<struct<x: int>>> | a: list<list<struct<y: int>>> => [2] has no column [a] element [x], which [1] has
        m: map<string, int> | m: map<string, long> => [2]: column [m] value is [long], in [1] it is [integer]
        m: map<string, int> | m: map<int, int> => [2]: column [m] key is [integer], in [1] it is [keyword]
        m: map<string, int> | m: map<string, string> => [2]: column [m] value is [keyword], in [1] it is [integer]
        m: map<string, struct<x: int>> | m: map<string, struct<x: long, y: int>> =>\
        [2]: column [m] value [x] is [long], in [1] it is [integer]
        m: map<string, int> | m: map<string, struct<x: int>> => [2]: column [m] value is [struct], in [1] it is [integer]
        m: map<string, list<struct<x: int>>> | m: map<string, list<struct<y: int>>> => [2] has no column [m] value [x], which [1] has
        m: map<string, int> | m: int => [2]: column [m] is [integer], in [1] it is [map]
        m: map<string, int> | m: variant => [2]: column [m] is [unsupported], in [1] it is [map]
        v: variant | v: variant => same
        v: variant | v: struct<metadata: string> => [2]: column 0 is [v.metadata], in [1] it is [v]
        a: list<struct<_element: int>> | a: list<struct<_element: long>> => [2]: column [a._element] is [long], in [1] it is [integer]
        s: struct<_key: int> | s: map<string, int> => [2]: column 0 is [s], in [1] it is [s._key]
        a: int | a: long | a: double => [2]: column [a] is [long], in [1] it is [integer]
        a: int | a: double | a: string => [2]: column [a] is [double], in [1] it is [integer]
        a: int | a: list<struct<x: int>> | a: int => [2]: column [a] is [list], in [1] it is [integer]
        a: list<struct<x: int>> | a: int | a: list<struct<x: int>> => [2]: column [a] is [integer], in [1] it is [list]
        a: list<struct<x: int>> | a: list<struct<y: int>> | a: list<struct<z: int>> => [2] has no column [a.x], which [1] has
        a: list<struct<x: int>> | a: list<struct<x: bson>> | a: list<struct<x: int>> =>\
        [2]: column [a.x] is [unsupported], in [1] it is [integer]
        a: list<struct<x: int>> | b: int | a: list<struct<x: int>> => [2]: column 0 is [b], in [1] it is [a]
        a: bson | a: bson | a: int => [3]: column [a] is [integer], in [1] it is [unsupported]
        """;

    @BeforeClass
    public static void createDirectory() {
        directory = createTempDir();
    }

    @AfterClass
    public static void forgetDirectory() {
        directory = null;
    }

    public void testMerges() throws Exception {
        forEachCase(MERGES, (files, expected) -> {
            List<String> warnings = new ArrayList<>();
            String merged = print(SchemaReconciliation.reconcileUnionByName(read(files), warnings::add).unifiedSchema().attributes());
            assertEquals(files.toString(), expected, merged + (warnings.isEmpty() ? "" : " WARNS"));

            List<String> reversedWarnings = new ArrayList<>();
            Map<StoragePath, SourceMetadata> reversed = read(files.reversed());
            List<DatasetField> back = SchemaReconciliation.reconcileUnionByName(reversed, reversedWarnings::add)
                .unifiedSchema()
                .attributes();
            assertEquals("reversed " + files, sortedColumns(merged), sortedColumns(print(back)));
            assertEquals("reversed " + files, warnings.isEmpty(), reversedWarnings.isEmpty());
        });
    }

    public void testStrict() throws Exception {
        forEachCase(STRICT, (files, expected) -> {
            Map<StoragePath, SourceMetadata> read = read(files);
            StoragePath first = read.keySet().iterator().next();
            if (expected.equals("same")) {
                assertEquals(
                    files.toString(),
                    read.get(first).schema(),
                    SchemaReconciliation.reconcileStrict(first, read).unifiedSchema().attributes()
                );
            } else {
                Exception e = expectThrows(IllegalArgumentException.class, () -> SchemaReconciliation.reconcileStrict(first, read));
                assertEquals(files.toString(), expected + "; set [schema_resolution] to [union_by_name] to merge schemas", e.getMessage());
            }
        });
    }

    /** A struct's field is a column named with a dot, so in one file it can meet a column that is called that. */
    public void testAFileWithTwoColumnsOfOneNameIsRefused() throws Exception {
        for (String twice : List.of(
            "s.x: int, s: struct<x: int>",
            "s.x: int, s: struct<x: list<struct<y: int>>>",
            "s: struct<x.y: int, x: struct<y: int>>"
        )) {
            Map<StoragePath, SourceMetadata> read = read(List.of("a: int", twice));
            Exception e = expectThrows(
                IllegalArgumentException.class,
                () -> SchemaReconciliation.reconcileUnionByName(read, w -> fail("no warning expected, got " + w))
            );
            assertThat(twice, e.getMessage(), containsString("contains duplicate column name [s.x"));
        }
    }

    private static void forEachCase(String cases, CaseCheck check) throws Exception {
        for (String line : cases.split("\n")) {
            if (line.isBlank() == false && line.startsWith("#") == false) {
                String[] parts = line.split(" *=> *");
                check.accept(List.of(parts[0].split(" \\| ")), parts[1]);
            }
        }
    }

    private interface CaseCheck {
        void accept(List<String> files, String expected) throws Exception;
    }

    private static List<String> sortedColumns(String schema) {
        List<String> columns = new ArrayList<>();
        int depth = 0;
        int start = 0;
        for (int i = 0; i < schema.length(); i++) {
            char c = schema.charAt(i);
            depth += c == '<' ? 1 : c == '>' ? -1 : 0;
            if (c == ',' && depth == 0) {
                columns.add(schema.substring(start, i));
                start = i + 2;
            }
        }
        columns.add(schema.substring(start));
        Collections.sort(columns);
        return columns;
    }

    private Map<StoragePath, SourceMetadata> read(List<String> files) throws IOException {
        Map<StoragePath, SourceMetadata> read = new LinkedHashMap<>();
        for (String file : files) {
            Path path = directory.resolve("f.parquet");
            MessageType schema = MessageTypeParser.parseMessageType("message m {" + new Notation(file).fields() + "}");
            ExampleParquetWriter.builder(new LocalOutputFile(path))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .build()
                .close();
            byte[] data = Files.readAllBytes(path);
            Files.delete(path);
            StoragePath name = StoragePath.of("memory://d/" + (read.size() + 1));
            read.put(name, new ParquetFormatReader(blockFactory).metadata(object(name, file, data)));
        }
        return read;
    }

    /** {@code a: long, b: list<struct<x: string!>>}: every field is optional unless it ends in {@code !}. */
    private static final class Notation {
        private final String text;
        private int at;

        Notation(String text) {
            this.text = text;
        }

        String fields() {
            StringBuilder out = new StringBuilder();
            while (at < text.length() && text.charAt(at) != '>') {
                int colon = text.indexOf(':', at);
                String name = text.substring(at, colon);
                at = colon + 2;
                out.append(field(name));
                if (at < text.length() && text.charAt(at) == ',') {
                    at += 2;
                }
            }
            return out.toString();
        }

        private String field(String name) {
            int start = at;
            while (at < text.length() && Character.isLetterOrDigit(text.charAt(at)) || at < text.length() && text.charAt(at) == '_') {
                at++;
            }
            String type = text.substring(start, at);
            String body = switch (type) {
                case "int" -> "int32 " + name + ";";
                case "long" -> "int64 " + name + ";";
                case "ulong" -> "int64 " + name + " (INTEGER(64,false));";
                case "float", "double" -> type + " " + name + ";";
                case "bool" -> "boolean " + name + ";";
                case "string" -> "binary " + name + " (STRING);";
                case "bson" -> "binary " + name + " (BSON);";
                case "date" -> "int32 " + name + " (DATE);";
                case "ts_ms" -> "int64 " + name + " (TIMESTAMP(MILLIS,true));";
                case "ts_us" -> "int64 " + name + " (TIMESTAMP(MICROS,true));";
                case "variant" -> "group " + name + " (VARIANT(1)) { required binary metadata; optional binary value; }";
                case "struct" -> "group " + name + " {" + inside(this::fields) + "}";
                case "list" -> "group " + name + " (LIST) { repeated group list {" + inside(() -> field("element")) + "} }";
                case "map" -> "group " + name + " (MAP) { repeated group key_value {" + inside(() -> {
                    String key = field("key").replaceFirst("^optional", "required");
                    at += 2;
                    return key + field("value");
                }) + "} }";
                default -> throw new AssertionError("no type [" + type + "] in [" + text + "]");
            };
            boolean required = at < text.length() && text.charAt(at) == '!';
            at += required ? 1 : 0;
            return (required ? "required " : "optional ") + body;
        }

        private String inside(Supplier<String> content) {
            at++;
            String result = content.get();
            at++;
            return result;
        }
    }

    private static String print(List<DatasetField> fields) {
        return fields.stream().map(f -> f.name() + ": " + type(f)).collect(Collectors.joining(", "));
    }

    private static String type(DatasetField field) {
        String type = switch (field) {
            case ValueDatasetField value -> value.dataType().typeName().toLowerCase(Locale.ROOT);
            case StructDatasetField struct -> "struct<" + print(new ArrayList<>(new TreeMap<>(struct.fields()).values())) + ">";
            case ListDatasetField list -> "list<" + type(list.element()) + ">";
            case MapDatasetField map -> "map<" + type(map.key()) + ", " + type(map.value()) + ">";
        };
        return field.nullable() ? type : type + "!";
    }

    private static StorageObject object(StoragePath name, String version, byte[] data) {
        return new AbstractTestStorageObject() {
            @Override
            public InputStream newStream() {
                return new ByteArrayInputStream(data);
            }

            @Override
            public InputStream newStream(long position, long length) {
                return new ByteArrayInputStream(data, (int) position, (int) Math.min(length, data.length - position));
            }

            @Override
            public long length() {
                return data.length;
            }

            @Override
            public Instant lastModified() {
                return Instant.EPOCH;
            }

            @Override
            public String version() {
                return version;
            }

            @Override
            public boolean exists() {
                return true;
            }

            @Override
            public StoragePath path() {
                return name;
            }
        };
    }
}
