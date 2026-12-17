/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.parquet;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.parquet.conf.PlainParquetConfiguration;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.PositionOutputStream;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.test.AzureReactorThreadFilter;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.xpack.esql.datasources.AbstractFromDatasetSubqueryRestTestCase;
import org.elasticsearch.xpack.esql.datasources.BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.DataSourcesS3HttpFixture;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.WAREHOUSE;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * {@code WHERE NESTED_ANY(...)} over a Parquet dataset whose column is a list of structs. Nothing above the reader can
 * evaluate the predicate - the elements are no column of the row - so the reader drops the rows no element satisfies and the
 * query is refused whenever the reader cannot answer the whole predicate.
 * <p>
 * The dataset is two files so that a field one of them does not have is read as null there, which satisfies no conjunct. The
 * rows are built here rather than from a CSV fixture, which cannot express a list of structs.
 */
@ThreadLeakFilters(filters = { TestClustersThreadFilter.class, AzureReactorThreadFilter.class })
public class ParquetNestedAnyIT extends AbstractFromDatasetSubqueryRestTestCase {

    private static final String DATA_SOURCE = "nested_any_s3_ds";
    private static final String DATASET = "dns";
    private static final String PREFIX = WAREHOUSE + "/standalone/nested_any";
    private static final String BOTH_FIELDS_BLOB = PREFIX + "-a.parquet";
    private static final String NO_TYPE_BLOB = PREFIX + "-b.parquet";
    private static final String GLOB = PREFIX + "-*.parquet";

    /** The element of the first file: the fields a predicate reads, plus one the pushdown does not answer. */
    private static final String BOTH_FIELDS = """
        message dns {
          optional binary question (STRING);
          optional group answers (LIST) {
            repeated group list {
              optional group element {
                optional binary name (STRING);
                optional binary type (STRING);
                optional int64 ttl;
              }
            }
          }
        }
        """;

    /** The second file has no {@code type} below its elements, so a conjunct over it is null for every one of them. */
    private static final String NO_TYPE = """
        message dns {
          optional binary question (STRING);
          optional group answers (LIST) {
            repeated group list {
              optional group element {
                optional binary name (STRING);
                optional int64 ttl;
              }
            }
          }
        }
        """;

    public static DataSourcesS3HttpFixture s3Fixture = new DataSourcesS3HttpFixture();
    public static ElasticsearchCluster cluster = Clusters.testClusterWithEncryption(() -> s3Fixture.getAddress());

    @ClassRule
    public static TestRule ruleChain = RuleChain.outerRule(s3Fixture).around(cluster);

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @AfterClass
    public static void cleanupRegistry() throws IOException {
        deleteIgnoringMissing("/_query/dataset/" + DATASET);
        deleteIgnoringMissing("/_query/data_source/" + DATA_SOURCE);
    }

    @Before
    public void registerDataset() throws IOException {
        assumeTrue(
            "NESTED_ANY over a dataset is snapshot-only",
            RestEsqlTestCase.hasCapabilities(adminClient(), List.of("fn_nested_any_over_dataset"))
        );
        BackendFixture s3Backend = new S3BackendFixture(s3Fixture);
        s3Backend.uploadBlob(BOTH_FIELDS_BLOB, bothFieldsFile());
        s3Backend.uploadBlob(NO_TYPE_BLOB, noTypeFile());
        putDataSource(DATA_SOURCE, s3Backend.dataSourceType(), s3Backend.dataSourceSettings());
        putDataset(DATASET, DATA_SOURCE, s3Backend.resourceUri(GLOB), Map.of("schema_resolution", "union_by_name"));
    }

    /**
     * {@code q1} has a matching element, {@code q6} and {@code q7} have one among several, and the rest have none: an
     * element that does not match, an element whose name is null, an empty list and a list that is null.
     */
    public void testOnlyTheRowsWithAMatchingElementSurvive() throws IOException {
        assertThat(questions("""
            FROM dns | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, "alpha")) | KEEP question | SORT question
            """), equalTo(List.of("q1", "q6", "q7")));
    }

    /** Every conjunct has to hold on one element: {@code q6} has both, on different elements, and is dropped. */
    public void testConjunctsMustHoldOnTheSameElement() throws IOException {
        assertThat(questions("""
            FROM dns
            | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, "alpha") AND STARTS_WITH(answers.type, "C"))
            | KEEP question
            | SORT question
            """), equalTo(List.of("q1")));
    }

    /** The limit counts the rows the predicate keeps, and the reader stops once it has them. */
    public void testLimitCountsTheSurvivors() throws IOException {
        Map<String, Object> response = runQuery("""
            FROM dns | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, "alpha")) | KEEP question | LIMIT 2
            """);
        assertThat(values(response), hasSize(2));
    }

    /** A predicate no element satisfies leaves no row, rather than every row. */
    public void testAPredicateNothingSatisfiesLeavesNoRow() throws IOException {
        assertThat(questions("""
            FROM dns | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, "zeta")) | KEEP question | SORT question
            """), equalTo(List.of()));
    }

    /**
     * The reader answers a comparison only as a superset, and no {@code FilterExec} is left to narrow it, so the query is
     * refused instead of returning rows the predicate does not hold for.
     */
    public void testAPredicateTheReaderCannotAnswerIsRefused() throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> runQuery("""
            FROM dns | WHERE NESTED_ANY(answers, answers.ttl < 60) | KEEP question
            """));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("cannot be pushed to the [parquet] source: it runs nowhere else"));
    }

    /** A function over an element field is no part of the translation either, so the predicate is refused whole. */
    public void testAFunctionOverAnElementFieldIsRefused() throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> runQuery("""
            FROM dns | WHERE NESTED_ANY(answers, LENGTH(answers.name) > 3) | KEEP question
            """));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("cannot be pushed to the [parquet] source: it runs nowhere else"));
    }

    /** Joined to a condition on the row by an OR, the predicate is no conjunct of its own and the source takes none of it. */
    public void testAnOrWithARowConditionIsRefused() throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> runQuery("""
            FROM dns | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, "alpha")) OR question == "q2" | KEEP question
            """));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("cannot be pushed to the [parquet] source: it runs nowhere else"));
    }

    /** The same refusal for a negated predicate: the reader cannot tell a row with no match from one with an unknown. */
    public void testANegatedPredicateIsRefused() throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> runQuery("""
            FROM dns | WHERE NOT NESTED_ANY(answers, STARTS_WITH(answers.name, "alpha")) | KEEP question
            """));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("cannot be pushed to the [parquet] source: it runs nowhere else"));
    }

    /** A command between the dataset and the {@code WHERE} leaves the predicate where no reader runs it. */
    public void testAPredicateBehindALimitIsRefused() throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> runQuery("""
            FROM dns | LIMIT 5 | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, "alpha")) | KEEP question
            """));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("NESTED_ANY must run on the data nodes"));
    }

    /**
     * A conjunct that reads a column the query computes cannot move below the {@code EVAL} that makes it, so the predicate
     * stays above the source and reaches no reader. It is refused rather than evaluated over rows with no elements.
     */
    public void testAPredicateThatCannotMoveToTheSourceIsRefused() throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> runQuery("""
            FROM dns
            | EVAL cap = LENGTH(question)
            | WHERE NESTED_ANY(answers, STARTS_WITH(answers.name, "alpha")) OR cap > 100
            | KEEP question
            """));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(
            e.getMessage(),
            containsString("NESTED_ANY over [answers] cannot be pushed to the [parquet] source: remove the commands between")
        );
    }

    /** Outside a {@code WHERE} nothing can evaluate the predicate either, and analysis says so. */
    public void testAPredicateOutsideAWhereIsRefused() throws IOException {
        ResponseException e = expectThrows(ResponseException.class, () -> runQuery("""
            FROM dns | EVAL hit = NESTED_ANY(answers, STARTS_WITH(answers.name, "alpha")) | KEEP question, hit
            """));

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("NESTED_ANY over a dataset is only supported in WHERE"));
    }

    // ---- helpers ----

    private static List<String> questions(String query) throws IOException {
        List<String> questions = new ArrayList<>();
        for (List<Object> row : values(runQuery(query))) {
            questions.add(row.getFirst().toString());
        }
        return questions;
    }

    @SuppressWarnings("unchecked")
    private static List<List<Object>> values(Map<String, Object> response) {
        return (List<List<Object>>) response.get("values");
    }

    /**
     * {@code q1} matches, {@code q2} does not, {@code q3} has an empty list, {@code q4} has none and {@code q5} has an
     * element with no name.
     */
    private static byte[] bothFieldsFile() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(BOTH_FIELDS);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        List<Group> rows = new ArrayList<>();
        rows.add(row(factory, "q1", answer("alpha.example", "CNAME", 10L)));
        rows.add(row(factory, "q2", answer("beta.example", "A", 20L)));
        rows.add(emptyList(factory, "q3"));
        rows.add(row(factory, "q4"));
        rows.add(row(factory, "q5", answer(null, "CNAME", 30L)));
        return write(schema, rows);
    }

    /**
     * {@code q6} has the two matches on different elements and {@code q7} has both on one. Neither file row has a
     * {@code type}, so the conjunction over it holds for neither.
     */
    private static byte[] noTypeFile() throws IOException {
        MessageType schema = MessageTypeParser.parseMessageType(NO_TYPE);
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        List<Group> rows = new ArrayList<>();
        rows.add(row(factory, "q6", answer("alpha.one", null, 40L), answer("beta.two", null, 50L)));
        rows.add(row(factory, "q7", answer("beta.three", null, 60L), answer("alpha.four", null, 70L)));
        return write(schema, rows);
    }

    /** The fields of one element, each left out when it is {@code null}. */
    private static Map<String, Object> answer(String name, String type, Long ttl) {
        Map<String, Object> fields = new LinkedHashMap<>();
        if (name != null) {
            fields.put("name", name);
        }
        if (type != null) {
            fields.put("type", type);
        }
        if (ttl != null) {
            fields.put("ttl", ttl);
        }
        return fields;
    }

    /** A row whose list holds the given elements, or no list at all when there are none. */
    @SafeVarargs
    private static Group row(SimpleGroupFactory factory, String question, Map<String, Object>... elements) {
        Group row = factory.newGroup().append("question", question);
        if (elements.length > 0) {
            Group answers = row.addGroup("answers");
            for (Map<String, Object> element : elements) {
                Group fields = answers.addGroup("list").addGroup("element");
                element.forEach((name, value) -> {
                    if (value instanceof Long l) {
                        fields.append(name, l);
                    } else {
                        fields.append(name, (String) value);
                    }
                });
            }
        }
        return row;
    }

    private static Group emptyList(SimpleGroupFactory factory, String question) {
        Group row = factory.newGroup().append("question", question);
        row.addGroup("answers");
        return row;
    }

    private static byte[] write(MessageType schema, List<Group> rows) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(byteArrayOutputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (Group row : rows) {
                writer.write(row);
            }
        }
        return bytes.toByteArray();
    }

    private static OutputFile byteArrayOutputFile(ByteArrayOutputStream bytes) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return positionOutputStream(bytes);
            }

            @Override
            public PositionOutputStream createOrOverwrite(long blockSizeHint) {
                return create(blockSizeHint);
            }

            @Override
            public boolean supportsBlockSize() {
                return false;
            }

            @Override
            public long defaultBlockSize() {
                return 0;
            }
        };
    }

    private static PositionOutputStream positionOutputStream(ByteArrayOutputStream bytes) {
        return new PositionOutputStream() {
            private long position = 0;

            @Override
            public long getPos() {
                return position;
            }

            @Override
            public void write(int b) {
                bytes.write(b);
                position++;
            }

            @Override
            public void write(byte[] b, int off, int len) {
                bytes.write(b, off, len);
                position += len;
            }
        };
    }

}
