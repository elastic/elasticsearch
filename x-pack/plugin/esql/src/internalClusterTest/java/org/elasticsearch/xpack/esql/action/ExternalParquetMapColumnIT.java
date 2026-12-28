/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.xpack.core.esql.action.ColumnInfo;
import org.elasticsearch.xpack.esql.VerificationException;
import org.elasticsearch.xpack.esql.datasource.parquet.ParquetDataSourcePlugin;
import org.elasticsearch.xpack.esql.datasources.spi.StoragePath;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.EsqlTestUtils.getValuesList;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;

/**
 * End-to-end regression for the Parquet MAP footer-stats crash. A Parquet {@code MAP<K,V>} has two
 * physical leaves ({@code m.key_value.key}, {@code m.key_value.value}) that the flattener collapses to
 * the same logical name; folding their heterogeneously typed footer stats into one entry threw a
 * {@link ClassCastException} in metadata extraction, surfacing as an HTTP 500 before type resolution —
 * so even {@code STATS COUNT(*)} over a file containing a MAP column failed. This test writes a file
 * with a MAP column alongside a scalar and a LIST control and asserts the queries succeed.
 */
public class ExternalParquetMapColumnIT extends AbstractExternalDataSourceIT {

    @Override
    protected Collection<Class<? extends Plugin>> formatPlugins() {
        return List.of(ParquetDataSourcePlugin.class);
    }

    @Override
    protected QueryPragmas getPragmas() {
        return QueryPragmas.EMPTY;
    }

    public void testCountStarOverMapColumnDoesNotCrash() throws Exception {
        int totalRows = 200;
        Path parquetFile = writeMapParquetFile(totalRows);
        try {
            String dataset = registerDataset("map_column", StoragePath.fileUri(parquetFile), Map.of());

            // COUNT(*): before the fix this failed with a 500 during metadata extraction of the MAP leaves.
            try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | STATS c = COUNT(*)"))) {
                List<? extends ColumnInfo> columns = response.columns();
                assertThat(columns.size(), equalTo(1));
                assertThat(columns.get(0).name(), equalTo("c"));
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) totalRows));
            }

            // The sibling scalar column still reads.
            try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | KEEP id | STATS mx = MAX(id)"))) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) (totalRows - 1)));
            }

            // The LIST control column still reads.
            try (var response = run(syncEsqlQueryRequest("FROM " + dataset + " | STATS c = COUNT(tags)"))) {
                List<List<Object>> rows = getValuesList(response);
                assertThat(((Number) rows.get(0).get(0)).longValue(), equalTo((long) totalRows));
            }
        } finally {
            Files.deleteIfExists(parquetFile);
        }
    }

    /**
     * A list of structs and a map are columns of type {@code unsupported} that read as null, whatever passes them through. Reading
     * a list of structs as a value is refused, as for an index's nested parent, where the nested type is on; elsewhere it is read
     * as null too.
     */
    public void testListAndMapColumnsReadAsNull() throws Exception {
        registerDataset("lists", StoragePath.fileUri(writeListOfStructsParquetFile()), Map.of());

        assertColumnsAndRows(
            "FROM lists | SORT id",
            List.of("id:LONG", "answers:UNSUPPORTED", "m:UNSUPPORTED"),
            List.of(Arrays.asList(0L, null, null), Arrays.asList(1L, null, null))
        );
        assertColumnsAndRows(
            "FROM lists | WHERE id > 0 | SORT id | LIMIT 5 | KEEP answers",
            List.of("answers:UNSUPPORTED"),
            List.of(Collections.singletonList(null))
        );
        assertColumnsAndRows(
            "FROM lists | RENAME answers AS a | SORT id | KEEP a, id",
            List.of("a:UNSUPPORTED", "id:LONG"),
            List.of(Arrays.asList(null, 0L), Arrays.asList(null, 1L))
        );
        assertColumnsAndRows(
            "FROM lists | MV_EXPAND m | SORT id | KEEP id, m",
            List.of("id:LONG", "m:UNSUPPORTED"),
            List.of(Arrays.asList(0L, null), Arrays.asList(1L, null))
        );
        String mvExpand = "FROM lists | MV_EXPAND answers | SORT id | KEEP id, answers";
        if (EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled()) {
            assertRefused(mvExpand, "[answers] is a nested collection [answers]; read it with NESTED_EXPAND or NESTED_ANY");
        } else {
            assertColumnsAndRows(
                mvExpand,
                List.of("id:LONG", "answers:UNSUPPORTED"),
                List.of(Arrays.asList(0L, null), Arrays.asList(1L, null))
            );
        }
    }

    /**
     * In a union, of subqueries or of views, a list of structs beside a map of its name is an unsupported column of nulls that a
     * query can read, as two files of one dataset that disagree so make it. Beside a dataset without the column, it is a list of
     * structs filled with nulls where the nested type is on.
     */
    public void testListOfStructsInAUnion() throws Exception {
        registerDataset("lists", StoragePath.fileUri(writeListOfStructsParquetFile()), Map.of());
        registerDataset("maps", StoragePath.fileUri(writeMapParquetFile(3)), Map.of());
        String withMap = "FROM lists, (FROM maps | RENAME m AS answers | KEEP id, answers) | KEEP id, answers";
        List<List<Object>> nulls = List.of(
            Arrays.asList(0L, null),
            Arrays.asList(0L, null),
            Arrays.asList(1L, null),
            Arrays.asList(1L, null),
            Arrays.asList(2L, null)
        );

        assertColumnsAndRows(withMap + " | SORT id", List.of("id:LONG", "answers:UNSUPPORTED"), nulls);
        assertColumnsAndRows(withMap + " | WHERE answers IS NULL | STATS c = COUNT(*)", List.of("c:LONG"), List.of(List.of(5L)));
        assertColumnsAndRows(withMap + " | SORT answers, id", List.of("id:LONG", "answers:UNSUPPORTED"), nulls);
        assertColumnsAndRows(
            "FROM lists, (FROM maps | RENAME m AS answers | KEEP id, answers) | SORT id",
            List.of("id:LONG", "answers:UNSUPPORTED", "m:UNSUPPORTED"),
            nulls.stream().map(row -> Arrays.asList(row.get(0), null, null)).toList()
        );

        String withoutIt = "FROM lists, (FROM maps | KEEP id) | KEEP id, answers";
        assertColumnsAndRows(withoutIt + " | SORT id", List.of("id:LONG", "answers:UNSUPPORTED"), nulls);
        if (EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled()) {
            assertRefused(withoutIt + " | WHERE answers IS NULL", "[answers] is a nested collection [answers]");
        }

        putView("lists_view", "FROM lists | KEEP id, answers");
        putView("maps_view", "FROM maps | RENAME m AS answers | KEEP id, answers");
        try {
            String views = "FROM lists_view, maps_view | KEEP id, answers";
            assertColumnsAndRows(views + " | SORT id", List.of("id:LONG", "answers:UNSUPPORTED"), nulls);
            assertColumnsAndRows(views + " | WHERE answers IS NULL | STATS c = COUNT(*)", List.of("c:LONG"), List.of(List.of(5L)));
        } finally {
            deleteViews("lists_view", "maps_view");
        }
    }

    private void putView(String name, String query) {
        assertAcked(
            client().execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new View(name, query))
            )
        );
    }

    private void deleteViews(String... names) {
        assertAcked(
            client().execute(DeleteViewAction.INSTANCE, new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, names))
        );
    }

    /** The command finds the list in a real file's schema, and is refused as nothing can read the elements yet. */
    public void testNestedExpandIsRefused() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        registerDataset("lists", StoragePath.fileUri(writeListOfStructsParquetFile()), Map.of());

        for (String tail : List.of("", " | KEEP answers.type", " | STATS c = COUNT(*) BY answers.type", " | SORT answers.ttl | LIMIT 1")) {
            assertRefused(
                "FROM lists | NESTED_EXPAND answers" + tail,
                "NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND answers]"
            );
        }
        // Nothing is read for these, so they have an answer
        for (String tail : List.of(" | LIMIT 0", " | WHERE false")) {
            assertColumnsAndRows(
                "FROM lists | NESTED_EXPAND answers | KEEP id, answers.type, answers.ttl" + tail,
                List.of("id:LONG", "answers.type:KEYWORD", "answers.ttl:INTEGER"),
                List.of()
            );
        }
        assertRefused("FROM lists | NESTED_EXPAND m", "NESTED_EXPAND cannot read [m]: it is not a list of structs");
    }

    /** A request filter keeps the view as a merge of one branch, and the list is found through it. */
    public void testNestedExpandOfAFilteredViewIsRefused() throws Exception {
        assumeTrue("NESTED_EXPAND needs the nested feature flag", EsqlCapabilities.Cap.NESTED_EXPAND.isEnabled());
        registerDataset("lists", StoragePath.fileUri(writeListOfStructsParquetFile()), Map.of());
        putView("lists_view", "FROM lists | WHERE id >= 0");
        try {
            EsqlQueryRequest request = syncEsqlQueryRequest("FROM lists_view | NESTED_EXPAND answers");
            assertRefused(request, "NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND answers]");
            assertRefused(
                request.filter(QueryBuilders.rangeQuery("id").gte(0)),
                "NESTED_EXPAND is not supported on a dataset yet: [NESTED_EXPAND answers]"
            );
        } finally {
            deleteViews("lists_view");
        }
    }

    private void assertRefused(String query, String message) {
        assertRefused(syncEsqlQueryRequest(query), message);
    }

    private void assertRefused(EsqlQueryRequest request, String message) {
        VerificationException e = expectThrows(VerificationException.class, () -> run(request).close());
        assertThat(e.getMessage(), containsString(message));
        assertThat(e.status(), equalTo(RestStatus.BAD_REQUEST));
    }

    private void assertColumnsAndRows(String query, List<String> columns, List<List<Object>> rows) {
        try (var response = run(syncEsqlQueryRequest(query))) {
            assertThat(response.columns().stream().map(c -> c.name() + ":" + c.type()).toList(), equalTo(columns));
            assertThat(getValuesList(response), equalTo(rows));
        }
    }

    private Path writeListOfStructsParquetFile() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test {
              required int64 id;
              optional group answers (LIST) {
                repeated group list {
                  optional group element {
                    optional binary type (UTF8);
                    optional int32 ttl;
                  }
                }
              }
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional int64 value;
                }
              }
            }
            """);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(createOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < 2; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                Group answers = g.addGroup("answers");
                answers.addGroup("list").addGroup("element").append("type", "A").append("ttl", i);
                answers.addGroup("list").addGroup("element").append("type", "CNAME").append("ttl", i);
                g.addGroup("m").addGroup("key_value").append("key", "k" + i).append("value", (long) i);
                writer.write(g);
            }
        }
        Path file = createTempDir().resolve("list_of_structs.parquet");
        Files.write(file, baos.toByteArray());
        return file;
    }

    private Path writeMapParquetFile(int rowCount) throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType("""
            message test {
              required int64 id;
              optional group m (MAP) {
                repeated group key_value {
                  required binary key (UTF8);
                  optional int64 value;
                }
              }
              optional group tags (LIST) {
                repeated group list {
                  optional binary element (UTF8);
                }
              }
            }
            """);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        OutputFile outputFile = createOutputFile(baos);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);

        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(outputFile)
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < rowCount; i++) {
                Group g = factory.newGroup();
                g.add("id", (long) i);
                Group m = g.addGroup("m");
                m.addGroup("key_value").append("key", "k" + i).append("value", (long) (i * 10));
                m.addGroup("key_value").append("key", "j" + i).append("value", (long) (i * 10 + 1));
                Group tags = g.addGroup("tags");
                tags.addGroup("list").append("element", "t" + i);
                writer.write(g);
            }
        }

        Path tempFile = createTempDir().resolve("map_column_test.parquet");
        Files.write(tempFile, baos.toByteArray());
        return tempFile;
    }
}
