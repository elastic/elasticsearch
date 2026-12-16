/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.parquet;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpHost;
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
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.test.AzureReactorThreadFilter;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xpack.esql.datasources.DatasetRegistry;
import org.elasticsearch.xpack.esql.qa.rest.EsqlDataSourceMixedClusterTestSupport;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;
import org.junit.runners.model.Statement;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.BUCKET;
import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.WAREHOUSE;
import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.addBlobToFixture;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItems;

/**
 * A column that is a number in some files and a map in others, read through a current coordinator with older nodes scanning
 * some of the files. The current version makes the column unsupported, and an older node must read it as null too, rather
 * than cast the numbers or count them from a file's statistics. Through an older coordinator the column is a keyword the
 * map files cannot be read as, so only a current one is tested.
 */
@ThreadLeakFilters(filters = { TestClustersThreadFilter.class, AzureReactorThreadFilter.class })
public class ParquetColumnKindConflictBwcIT extends ESRestTestCase {

    private static final String DATA_SOURCE = "kind_conflict_s3";
    private static final String DATASET = "kind_conflict";
    private static final String PREFIX = WAREHOUSE + "/kind_conflict";

    /** Enough files of each shape for round-robin to give every node one of each. */
    private static final int FILES_PER_SHAPE = 8;
    private static final int ROWS_PER_FILE = 3;
    private static final int ROWS = 2 * FILES_PER_SHAPE * ROWS_PER_FILE;

    private static final MessageType NUMBER = MessageTypeParser.parseMessageType("""
        message number { required int64 id; optional int64 x; }""");
    private static final MessageType MAP = MessageTypeParser.parseMessageType("""
        message map {
          required int64 id;
          optional group x (MAP) { repeated group key_value { required binary key (UTF8); optional int64 value; } }
        }""");

    @ClassRule
    public static TestRule ruleChain = RuleChain.outerRule((base, description) -> new Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeTrue("needs older nodes", EsqlDataSourceMixedClusterTestSupport.isBwcTest());
            assumeFalse("needs a current coordinator", EsqlDataSourceMixedClusterTestSupport.oldCoordinator());
            base.evaluate();
        }
    }).around(AbstractParquetExternalSpecTestCase.ruleChain);

    @Override
    protected String getTestRestCluster() {
        return AbstractParquetExternalSpecTestCase.cluster.getHttpAddresses();
    }

    /** The cluster is shared with the spec suites, which load their data once. */
    @Override
    protected boolean preserveClusterUponCompletion() {
        return true;
    }

    private ObjectPath nodes;

    @Before
    public void registerConflictingFiles() throws IOException {
        for (int file = 0; file < 2 * FILES_PER_SHAPE; file++) {
            byte[] contents = parquet(file % 2 == 0 ? NUMBER : MAP, (long) file * ROWS_PER_FILE);
            addBlobToFixture(
                AbstractParquetExternalSpecTestCase.s3Fixture.getHandler(),
                PREFIX + "/part-" + (char) ('a' + file) + ".parquet",
                contents
            );
        }
        DatasetRegistry.ensureDataSource(
            client(),
            DATA_SOURCE,
            "s3",
            Map.of("endpoint", AbstractParquetExternalSpecTestCase.s3Fixture.getAddress(), "auth", "anonymous")
        );
        DatasetRegistry.ensureDataset(client(), DATASET, DATA_SOURCE, "s3://" + BUCKET + "/" + PREFIX + "/*.parquet", """
            {"schema_resolution": "union_by_name"}""");
        nodes = ObjectPath.createFromResponse(adminClient().performRequest(new Request("GET", "/_nodes")));
    }

    public void testColumnReadsAsNullOnEveryNode() throws IOException {
        List<List<Object>> expected = new ArrayList<>();
        for (int id = 0; id < ROWS; id++) {
            expected.add(Arrays.asList(id, null));
        }
        Map<String, Object> response = query("FROM " + DATASET + " | KEEP id, x | SORT id | LIMIT 1000");
        assertThat(response.get("values"), equalTo(expected));
        assertOldNodesScanned(response);
    }

    public void testColumnAloneKeepsEveryRow() throws IOException {
        Map<String, Object> response = query("FROM " + DATASET + " | KEEP x | LIMIT 1000");
        List<List<Object>> expected = new ArrayList<>();
        for (int row = 0; row < ROWS; row++) {
            expected.add(Arrays.asList((Object) null));
        }
        assertThat(response.get("values"), equalTo(expected));
        assertOldNodesScanned(response);
    }

    public void testCountsTreatTheColumnAsNull() throws IOException {
        assertValues("STATS c = COUNT(x), n = COUNT(*)", 0, ROWS);
        // A filter keeps the answer from coming from the statistics of the whole dataset.
        assertValues("WHERE id >= 1 | STATS c = COUNT(x), n = COUNT(*)", 0, ROWS - 1);
        assertValues("WHERE id % 2 == 0 | STATS c = COUNT(x), n = COUNT(*)", 0, ROWS / 2);
    }

    public void testNullChecksTreatTheColumnAsNull() throws IOException {
        assertValues("WHERE x IS NULL | STATS n = COUNT(*)", ROWS);
        assertValues("WHERE x IS NOT NULL | STATS n = COUNT(*)", 0);
        assertValues("WHERE x IS NULL AND id % 2 == 0 | STATS n = COUNT(*)", ROWS / 2);
    }

    private void assertValues(String commands, Object... row) throws IOException {
        assertThat(commands, query("FROM " + DATASET + " | " + commands).get("values"), equalTo(List.of(List.of(row))));
    }

    private Map<String, Object> query(String query) throws IOException {
        EsqlDataSourceMixedClusterTestSupport.Node coordinator = randomFrom(
            EsqlDataSourceMixedClusterTestSupport.nodesForCoordinator(nodes, false)
        );
        Request request = new Request("POST", "/_query");
        request.setOptions(request.getOptions().toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        request.setJsonEntity(Strings.format("""
            {
              "query": "%s",
              "profile": true,
              "accept_pragma_risks": true,
              "pragma": {"external_distribution": "round_robin"}
            }""", query));
        try (RestClient client = buildClient(restClientSettings(), new HttpHost[] { HttpHost.create(coordinator.httpAddress()) })) {
            return entityAsMap(client.performRequest(request));
        }
    }

    @SuppressWarnings("unchecked")
    private void assertOldNodesScanned(Map<String, Object> response) throws IOException {
        Set<String> scanned = new HashSet<>();
        Map<String, Object> profile = (Map<String, Object>) response.get("profile");
        for (Map<String, Object> driver : (List<Map<String, Object>>) profile.get("drivers")) {
            for (Map<String, Object> operator : (List<Map<String, Object>>) driver.get("operators")) {
                if (String.valueOf(operator.get("operator")).contains("ExternalDataSourceOperator")) {
                    scanned.add((String) driver.get("node_name"));
                }
            }
        }
        String[] oldNodes = EsqlDataSourceMixedClusterTestSupport.nodesForCoordinator(nodes, true)
            .stream()
            .map(EsqlDataSourceMixedClusterTestSupport.Node::name)
            .toArray(String[]::new);
        assertThat(scanned, hasItems(oldNodes));
    }

    private static byte[] parquet(MessageType schema, long firstId) throws IOException {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        SimpleGroupFactory rows = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(new BytesOutputFile(bytes))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (int i = 0; i < ROWS_PER_FILE; i++) {
                Group row = rows.newGroup().append("id", firstId + i);
                if (schema == NUMBER) {
                    row.append("x", 100L + i);
                } else {
                    row.addGroup("x").addGroup("key_value").append("key", "k").append("value", (long) i);
                }
                writer.write(row);
            }
        }
        return bytes.toByteArray();
    }

    private record BytesOutputFile(ByteArrayOutputStream bytes) implements OutputFile {
        @Override
        public PositionOutputStream create(long blockSizeHint) {
            return new PositionOutputStream() {
                @Override
                public long getPos() {
                    return bytes.size();
                }

                @Override
                public void write(int b) {
                    bytes.write(b);
                }

                @Override
                public void write(byte[] b, int off, int len) {
                    bytes.write(b, off, len);
                }
            };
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
    }
}
