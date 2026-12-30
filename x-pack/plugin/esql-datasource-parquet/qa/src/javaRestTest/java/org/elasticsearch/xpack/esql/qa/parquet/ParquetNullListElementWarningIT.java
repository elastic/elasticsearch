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
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Types;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.test.AzureReactorThreadFilter;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xpack.esql.datasources.AbstractFromDatasetSubqueryRestTestCase;
import org.elasticsearch.xpack.esql.datasources.BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3BackendFixture;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.DataSourcesS3HttpFixture;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.elasticsearch.xcontent.XContentFactory.jsonBuilder;
import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.WAREHOUSE;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;

/**
 * Pins the dropped-null-element notice of a Parquet {@code LIST} read to the response, on a multi-node cluster, for
 * every external distribution mode.
 *
 * <p>An ES|QL multivalue cannot hold null, so a list element that is null is dropped on read and the reader announces
 * the loss with one {@code Warning} per affected column. The notice must travel through
 * the driver's warning channel: a scan node's own response headers do not reach the client when the scan was shipped
 * away from the coordinator. The existing coverage — {@code ListColumnParityTests} at the decoder and the parquet
 * csv-spec suites on a single-node cluster — exercises neither placement, because on one node the coordinator
 * <em>is</em> the data node.
 *
 * <p>So this suite runs the identical read under {@code coordinator_only}, {@code round_robin}, and {@code adaptive}
 * from every coordinator. The dataset is two files (one with a dropped null, one without) so a distributing mode
 * occupies both nodes; the profile must name both, and the notice must appear in every response. A mode that
 * returns the right values with no notice is the silent-loss regression the notice exists to prevent.
 */
@ThreadLeakFilters(filters = { TestClustersThreadFilter.class, AzureReactorThreadFilter.class })
public class ParquetNullListElementWarningIT extends AbstractFromDatasetSubqueryRestTestCase {

    private static final String DATA_SOURCE = "null_list_elem_s3_ds";
    private static final String DATASET = "null_list_elem_s3";
    private static final String BLOB_PREFIX = WAREHOUSE + "/standalone/null_list_elements";
    private static final String WARN_BLOB = BLOB_PREFIX + "-warn.parquet";
    private static final String CLEAN_BLOB = BLOB_PREFIX + "-clean.parquet";
    /** Last path segment keeps a {@code .parquet} suffix so PUT infers format from the glob. */
    private static final String BLOB_GLOB = BLOB_PREFIX + "-*.parquet";

    /** Every external distribution mode {@code QueryPragmas#EXTERNAL_DISTRIBUTION} accepts. */
    private static final List<String> DISTRIBUTION_MODES = List.of("coordinator_only", "round_robin", "adaptive");

    private static final String SUMMARY_WARNING = "Lists hold null elements, which a multivalued field cannot; dropping them";
    private static final String COLUMN_WARNING = "column [ints]: lists with null elements";

    /** The benign notice ES|QL adds for a query without an explicit {@code LIMIT}; not the subject here. */
    private static final String DEFAULT_LIMIT_WARNING = "No limit defined, adding default limit of [1000]";

    public static DataSourcesS3HttpFixture s3Fixture = new DataSourcesS3HttpFixture();
    /**
     * Two nodes so a distributed assignment has somewhere to go: with one node every strategy resolves to the same
     * JVM and the placement axis this suite is about disappears.
     */
    public static ElasticsearchCluster cluster = Clusters.multiNodeTestClusterWithEncryption(() -> s3Fixture.getAddress(), 2);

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

    /**
     * Two files, six rows. The warn file holds {@code [1,2,3]}, {@code [null,1]}, {@code [4]} (the drop); the clean
     * file holds {@code [1,2,3]}, {@code [1]}, {@code [4]}. Together that is ten non-null elements. The value
     * assertions pin the drop semantics and the warning assertion pins that the drop is announced. The warn rows
     * live in only one file so a second local drop cannot hide a broken remote warning channel; the off-coordinator
     * proof is that a distributing mode occupies both nodes, not that the warn split was remote.
     */
    public void testDroppedNullElementIsAnnouncedInEveryDistributionMode() throws Exception {
        BackendFixture s3Backend = new S3BackendFixture(s3Fixture);
        s3Backend.uploadBlob(WARN_BLOB, parquetBytes(new Long[] { 1L, 2L, 3L }, new Long[] { null, 1L }, new Long[] { 4L }));
        s3Backend.uploadBlob(CLEAN_BLOB, parquetBytes(new Long[] { 1L, 2L, 3L }, new Long[] { 1L }, new Long[] { 4L }));
        putDataSource(DATA_SOURCE, s3Backend.dataSourceType(), s3Backend.dataSourceSettings());
        putDataset(DATASET, DATA_SOURCE, s3Backend.resourceUri(BLOB_GLOB), Map.of());

        String query = "FROM " + DATASET + " | STATS rows = COUNT(*), elements = SUM(MV_COUNT(ints))";

        // Every combination is run before anything is asserted, so a failure report names all of them rather than
        // stopping at the first. Two files become two splits; a distributing mode therefore occupies both nodes.
        // The profile assertion below proves that rather than assuming placement from the pragma alone.
        Map<String, QueryOutcome> outcomes = new LinkedHashMap<>();
        Map<String, RestClient> coordinators = perNodeClients();
        for (String mode : DISTRIBUTION_MODES) {
            for (Map.Entry<String, RestClient> coordinator : coordinators.entrySet()) {
                outcomes.put(mode + " @ " + coordinator.getKey(), runQueryWithMode(coordinator.getValue(), query, mode));
            }
        }
        outcomes.forEach((label, outcome) -> {
            assertThat("[" + label + "] rows", outcome.longValue("rows"), equalTo(6L));
            assertThat("[" + label + "] elements (the null element is dropped)", outcome.longValue("elements"), equalTo(10L));
        });
        Map<String, String> report = new LinkedHashMap<>();
        outcomes.forEach((label, outcome) -> report.put(label, "scan on " + outcome.scanNodes() + " warnings " + outcome.warnings()));
        outcomes.forEach(
            (label, outcome) -> assertFalse(
                "[" + label + "] profile names no external scan node; per run: " + report,
                outcome.scanNodes().isEmpty()
            )
        );
        int clusterNodes = coordinators.size();
        for (String mode : DISTRIBUTION_MODES) {
            int expectedScanNodes = mode.equals("coordinator_only") ? 1 : clusterNodes;
            for (String coordinator : coordinators.keySet()) {
                String label = mode + " @ " + coordinator;
                assertThat(
                    "[" + label + "] external scan nodes; per run: " + report,
                    outcomes.get(label).scanNodes().size(),
                    equalTo(expectedScanNodes)
                );
            }
        }
        outcomes.forEach((label, outcome) -> {
            assertThat("[" + label + "] summary notice; per run: " + report, outcome.warnings(), hasItem(SUMMARY_WARNING));
            assertThat("[" + label + "] per-column notice; per run: " + report, outcome.warnings(), hasItem(COLUMN_WARNING));
        });
    }

    /**
     * Regression pin for Libra 4983190475: {@code WHERE tags == 'x'} over a Parquet {@code LIST}
     * column must stay {@code RECHECK} (not promote to {@code YES}) and must not drop multivalued
     * rows inside the reader, so {@code FilterExec} preserves the standard ES|QL
     * {@code "single-value function encountered multi-value"} warning.
     */
    public void testScalarPredicateOnListColumnPreservesMultiValueWarning() throws Exception {
        String ds = "mv_warn_s3_ds";
        String dataset = "mv_warn_s3";
        String blob = WAREHOUSE + "/standalone/mv_scalar_filter_warning.parquet";
        BackendFixture s3Backend = new S3BackendFixture(s3Fixture);
        s3Backend.uploadBlob(blob, tagsListParquetBytes());
        putDataSource(ds, s3Backend.dataSourceType(), s3Backend.dataSourceSettings());
        putDataset(dataset, ds, s3Backend.resourceUri(blob), Map.of());
        try {
            String query = "FROM " + dataset + " | WHERE tags == \"x\" | KEEP id | SORT id ASC";
            RestClient coordinator = perNodeClients().values().iterator().next();
            for (String mode : DISTRIBUTION_MODES) {
                QueryOutcome outcome = runQueryWithMode(coordinator, query, mode);
                assertThat("[" + mode + "] values", outcome.body().get("values"), equalTo(List.of(List.of(1))));
                assertThat(
                    "[" + mode + "] multi-value warning",
                    outcome.warnings(),
                    hasItem(containsString("single-value function encountered multi-value"))
                );
            }
        } finally {
            deleteIgnoringMissing("/_query/dataset/" + dataset);
            deleteIgnoringMissing("/_query/data_source/" + ds);
        }
    }

    /**
     * Regression pin for Libra 4983190488: {@code NOT (missing = 1 AND a = 1) OR b = 1} across
     * {@code union_by_name} files where {@code missing} is absent from file 2 must NOT collapse
     * {@code missing = 1 AND a = 1} to {@code UNKNOWN} and drop rows with {@code a = 0, b = 0}.
     */
    public void testNotMissingAndPresentOrPresentUnionByNamePreservesFalseRows() throws Exception {
        String ds = "not_and_3vl_s3_ds";
        String dataset = "not_and_3vl_s3";
        String prefix = WAREHOUSE + "/standalone/not_and_3vl";
        BackendFixture s3Backend = new S3BackendFixture(s3Fixture);
        s3Backend.uploadBlob(prefix + "-1.parquet", fileWithMissingColumnBytes());
        s3Backend.uploadBlob(prefix + "-2.parquet", fileWithoutMissingColumnBytes());
        putDataSource(ds, s3Backend.dataSourceType(), s3Backend.dataSourceSettings());
        putDataset(dataset, ds, s3Backend.resourceUri(prefix + "-*.parquet"), Map.of("schema_resolution", "union_by_name"));
        try {
            String query = "FROM " + dataset + " | WHERE NOT (missing == 1 AND a == 1) OR b == 1 | KEEP id | SORT id ASC";
            RestClient coordinator = perNodeClients().values().iterator().next();
            for (String mode : DISTRIBUTION_MODES) {
                QueryOutcome outcome = runQueryWithMode(coordinator, query, mode);
                // Row 1 (missing=1, a=1, b=0): NOT(T AND T) OR F = F (dropped)
                // Row 2 (missing=absent/NULL, a=0, b=0): NOT(NULL AND F) OR F = NOT(F) OR F = T (kept!)
                // Row 3 (missing=absent/NULL, a=1, b=0): NOT(NULL AND T) OR F = NOT(NULL) OR F = NULL (dropped)
                // Row 4 (missing=absent/NULL, a=1, b=1): NOT(NULL AND T) OR T = T (kept!)
                assertThat("[" + mode + "] values", outcome.body().get("values"), equalTo(List.of(List.of(2), List.of(4))));
            }
        } finally {
            deleteIgnoringMissing("/_query/dataset/" + dataset);
            deleteIgnoringMissing("/_query/data_source/" + ds);
        }
    }

    /**
     * Regression pin for t39 P2 #2: on a multi-file {@code FIRST_FILE_WINS} dataset where file 1
     * anchors {@code tags} as scalar {@code STRING} (so {@code WHERE tags == "x"} and
     * {@code WHERE NOT (tags == "x")} keep {@code Pushability.YES} with no {@code FilterOperator})
     * and file 2 has {@code LIST<STRING> tags}, the reader must still emit
     * {@code "single-value function encountered multi-value"} and produce exact 3VL rows matching
     * unpushed {@code FilterExec} ({@code union_by_name}).
     */
    public void testFirstFileWinsScalarAnchorAndListFollowerPreservesPushdownAndMultiValueWarning() throws Exception {
        String ds = "ffw_mv_warn_s3_ds";
        String ffwDataset = "ffw_mv_warn_s3";
        String unionDataset = "ffw_mv_warn_union_s3";
        String prefix = WAREHOUSE + "/standalone/ffw_mv_warn";
        BackendFixture s3Backend = new S3BackendFixture(s3Fixture);
        s3Backend.uploadBlob(prefix + "-1.parquet", tagsScalarAnchorParquetBytes());
        s3Backend.uploadBlob(prefix + "-2.parquet", tagsListFollowerParquetBytes());
        putDataSource(ds, s3Backend.dataSourceType(), s3Backend.dataSourceSettings());
        putDataset(ffwDataset, ds, s3Backend.resourceUri(prefix + "-*.parquet"), Map.of());
        putDataset(unionDataset, ds, s3Backend.resourceUri(prefix + "-*.parquet"), Map.of("schema_resolution", "union_by_name"));
        try {
            RestClient coordinator = perNodeClients().values().iterator().next();
            for (String mode : DISTRIBUTION_MODES) {
                QueryOutcome ffwEq = runQueryWithMode(
                    coordinator,
                    "FROM " + ffwDataset + " | WHERE tags == \"x\" | KEEP id | SORT id ASC",
                    mode
                );
                QueryOutcome unionEq = runQueryWithMode(
                    coordinator,
                    "FROM " + unionDataset + " | WHERE tags == \"x\" | KEEP id | SORT id ASC",
                    mode
                );
                assertFalse("[" + mode + "] FIRST_FILE_WINS eq must keep YES pushdown (no FilterOperator)", ffwEq.hasFilterOperator());
                assertTrue("[" + mode + "] union_by_name eq must retain FilterOperator for RECHECK", unionEq.hasFilterOperator());
                assertThat("[" + mode + "] eq values", ffwEq.body().get("values"), equalTo(List.of(List.of(1), List.of(3))));
                assertThat("[" + mode + "] eq matches FilterExec", ffwEq.body().get("values"), equalTo(unionEq.body().get("values")));
                assertThat(
                    "[" + mode + "] FIRST_FILE_WINS eq MV warning header",
                    ffwEq.warnings(),
                    hasItem(
                        containsString(
                            "evaluation of [tags == \\\"x\\\"] failed, treating result as null. Only first 20 failures recorded."
                        )
                    )
                );
                assertThat(
                    "[" + mode + "] FIRST_FILE_WINS eq MV warning detail",
                    ffwEq.warnings(),
                    hasItem(containsString("java.lang.IllegalArgumentException: single-value function encountered multi-value"))
                );
                assertThat(
                    "[" + mode + "] union_by_name eq MV warning header",
                    unionEq.warnings(),
                    hasItem(
                        containsString(
                            "evaluation of [tags == \\\"x\\\"] failed, treating result as null. Only first 20 failures recorded."
                        )
                    )
                );
                assertThat(
                    "[" + mode + "] union_by_name eq MV warning detail",
                    unionEq.warnings(),
                    hasItem(containsString("java.lang.IllegalArgumentException: single-value function encountered multi-value"))
                );

                QueryOutcome ffwNotEq = runQueryWithMode(
                    coordinator,
                    "FROM " + ffwDataset + " | WHERE NOT (tags == \"x\") | KEEP id | SORT id ASC",
                    mode
                );
                QueryOutcome unionNotEq = runQueryWithMode(
                    coordinator,
                    "FROM " + unionDataset + " | WHERE NOT (tags == \"x\") | KEEP id | SORT id ASC",
                    mode
                );
                assertFalse(
                    "[" + mode + "] FIRST_FILE_WINS NOT(eq) must keep YES pushdown (no FilterOperator)",
                    ffwNotEq.hasFilterOperator()
                );
                assertTrue("[" + mode + "] union_by_name NOT(eq) must retain FilterOperator", unionNotEq.hasFilterOperator());
                assertThat("[" + mode + "] NOT(eq) values", ffwNotEq.body().get("values"), equalTo(List.of(List.of(2), List.of(5))));
                assertThat(
                    "[" + mode + "] NOT(eq) matches FilterExec",
                    ffwNotEq.body().get("values"),
                    equalTo(unionNotEq.body().get("values"))
                );
                assertThat(
                    "[" + mode + "] FIRST_FILE_WINS NOT(eq) MV warning header",
                    ffwNotEq.warnings(),
                    hasItem(
                        containsString(
                            "evaluation of [tags == \\\"x\\\"] failed, treating result as null. Only first 20 failures recorded."
                        )
                    )
                );
                assertThat(
                    "[" + mode + "] FIRST_FILE_WINS NOT(eq) MV warning detail",
                    ffwNotEq.warnings(),
                    hasItem(containsString("java.lang.IllegalArgumentException: single-value function encountered multi-value"))
                );
            }
        } finally {
            deleteIgnoringMissing("/_query/dataset/" + ffwDataset);
            deleteIgnoringMissing("/_query/dataset/" + unionDataset);
            deleteIgnoringMissing("/_query/data_source/" + ds);
        }
    }

    /**
     * One client per cluster node, each pinned to that node so it is the coordinator for every request it carries.
     * The shared {@code client()} spreads requests over all nodes, which would leave the placement being tested to
     * chance. Built once per suite and closed in {@link #closePerNodeClients()}.
     */
    private Map<String, RestClient> perNodeClients() throws IOException {
        if (perNodeClients == null) {
            Map<String, RestClient> clients = new LinkedHashMap<>();
            for (String address : cluster.getHttpAddresses().split(",")) {
                HttpHost host = HttpHost.create(address.startsWith("http") ? address : "http://" + address);
                clients.put(address, buildClient(restClientSettings(), new HttpHost[] { host }));
            }
            perNodeClients = clients;
        }
        return perNodeClients;
    }

    private Map<String, RestClient> perNodeClients;

    @After
    public void closePerNodeClients() throws IOException {
        if (perNodeClients != null) {
            IOUtils.close(perNodeClients.values());
            perNodeClients = null;
        }
    }

    /** A single {@code _query} result: the response body plus the {@code Warning} headers it carried. */
    private record QueryOutcome(Map<String, Object> body, List<String> warnings) {
        @SuppressWarnings("unchecked")
        long longValue(String columnName) {
            List<Map<String, Object>> columns = (List<Map<String, Object>>) body.get("columns");
            for (int i = 0; i < columns.size(); i++) {
                if (columnName.equals(columns.get(i).get("name"))) {
                    return ((Number) ((List<List<Object>>) body.get("values")).get(0).get(i)).longValue();
                }
            }
            throw new AssertionError("column [" + columnName + "] not in response " + body);
        }

        /**
         * The names of the nodes that actually ran the external scan, read off the request profile. Reported alongside
         * the warnings so a failure says where the read happened rather than only that the notice went missing.
         */
        @SuppressWarnings("unchecked")
        Set<String> scanNodes() {
            Map<String, Object> profile = (Map<String, Object>) body.get("profile");
            if (profile == null) {
                return Set.of();
            }
            Set<String> nodes = new LinkedHashSet<>();
            for (Map<String, Object> driver : (List<Map<String, Object>>) profile.get("drivers")) {
                for (Map<String, Object> operator : (List<Map<String, Object>>) driver.get("operators")) {
                    if (String.valueOf(operator.get("operator")).contains("ExternalDataSourceOperator")) {
                        nodes.add(String.valueOf(driver.get("node_name")));
                        break;
                    }
                }
            }
            return nodes;
        }

        @SuppressWarnings("unchecked")
        boolean hasFilterOperator() {
            Map<String, Object> profile = (Map<String, Object>) body.get("profile");
            if (profile == null) {
                return false;
            }
            for (Map<String, Object> driver : (List<Map<String, Object>>) profile.get("drivers")) {
                for (Map<String, Object> operator : (List<Map<String, Object>>) driver.get("operators")) {
                    if (String.valueOf(operator.get("operator")).contains("FilterOperator")) {
                        return true;
                    }
                }
            }
            return false;
        }
    }

    /**
     * Runs {@code query} with {@code external_distribution} pinned to {@code mode}, returning the body together with
     * the engine warnings minus the ambient no-limit notice. Warnings are collected rather than asserted by the
     * client, because their presence is what the test measures.
     */
    private static QueryOutcome runQueryWithMode(RestClient coordinator, String query, String mode) throws IOException {
        Request req = new Request("POST", "/_query");
        try (XContentBuilder b = jsonBuilder()) {
            b.startObject().field("query", query).field("profile", true).field("accept_pragma_risks", true);
            b.startObject("pragma").field("external_distribution", mode).endObject();
            b.endObject();
            req.setJsonEntity(Strings.toString(b));
        }
        req.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
        Response r = coordinator.performRequest(req);
        assertThat(r.getStatusLine().getStatusCode(), equalTo(200));
        List<String> warnings = new ArrayList<>(r.getWarnings());
        warnings.remove(DEFAULT_LIMIT_WARNING);
        return new QueryOutcome(entityAsMap(r), warnings);
    }

    /**
     * A one-row-group file with a single 3-level {@code LIST} column of optional {@code int64} elements.
     * A {@code null} vararg entry is a present list element whose value is absent: {@link Group#addGroup}
     * with nothing appended, which is the definition level the reader recognises as a droppable element
     * (as opposed to a null or empty list).
     */
    private static byte[] parquetBytes(Long[]... rows) throws IOException {
        MessageType schema = new MessageType(
            "null_list_elements",
            Types.optionalList().optionalElement(PrimitiveType.PrimitiveTypeName.INT64).named("ints")
        );

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(byteArrayOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            for (Long[] row : rows) {
                writer.write(listRow(factory, row));
            }
        }
        return baos.toByteArray();
    }

    private static Group listRow(SimpleGroupFactory factory, Long... elements) {
        Group row = factory.newGroup();
        Group list = row.addGroup("ints");
        for (Long element : elements) {
            Group entry = list.addGroup("list");
            if (element != null) {
                entry.append("element", element);
            }
        }
        return row;
    }

    private static byte[] tagsListParquetBytes() throws IOException {
        MessageType schema = new MessageType(
            "tags_list",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("tags")
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(byteArrayOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group r1 = factory.newGroup();
            r1.append("id", 1L);
            r1.addGroup("tags").addGroup("list").append("element", Binary.fromString("x"));
            writer.write(r1);

            Group r2 = factory.newGroup();
            r2.append("id", 2L);
            Group t2 = r2.addGroup("tags");
            t2.addGroup("list").append("element", Binary.fromString("x"));
            t2.addGroup("list").append("element", Binary.fromString("y"));
            writer.write(r2);

            Group r3 = factory.newGroup();
            r3.append("id", 3L);
            r3.addGroup("tags").addGroup("list").append("element", Binary.fromString("z"));
            writer.write(r3);
        }
        return baos.toByteArray();
    }

    private static byte[] tagsScalarAnchorParquetBytes() throws IOException {
        MessageType schema = new MessageType(
            "tags_scalar_anchor",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optional(PrimitiveType.PrimitiveTypeName.BINARY).as(LogicalTypeAnnotation.stringType()).named("tags")
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(byteArrayOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group r1 = factory.newGroup();
            r1.append("id", 1L);
            r1.append("tags", Binary.fromString("x"));
            writer.write(r1);

            Group r2 = factory.newGroup();
            r2.append("id", 2L);
            r2.append("tags", Binary.fromString("y"));
            writer.write(r2);
        }
        return baos.toByteArray();
    }

    private static byte[] tagsListFollowerParquetBytes() throws IOException {
        MessageType schema = new MessageType(
            "tags_list_follower",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.optionalList()
                .optionalElement(PrimitiveType.PrimitiveTypeName.BINARY)
                .as(LogicalTypeAnnotation.stringType())
                .named("tags")
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(byteArrayOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group r3 = factory.newGroup();
            r3.append("id", 3L);
            r3.addGroup("tags").addGroup("list").append("element", Binary.fromString("x"));
            writer.write(r3);

            Group r4 = factory.newGroup();
            r4.append("id", 4L);
            Group t4 = r4.addGroup("tags");
            t4.addGroup("list").append("element", Binary.fromString("x"));
            t4.addGroup("list").append("element", Binary.fromString("y"));
            writer.write(r4);

            Group r5 = factory.newGroup();
            r5.append("id", 5L);
            r5.addGroup("tags").addGroup("list").append("element", Binary.fromString("z"));
            writer.write(r5);

            Group r6 = factory.newGroup();
            r6.append("id", 6L);
            r6.addGroup("tags");
            writer.write(r6);
        }
        return baos.toByteArray();
    }

    private static byte[] fileWithMissingColumnBytes() throws IOException {
        MessageType schema = new MessageType(
            "with_missing",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("missing"),
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("a"),
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("b")
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(byteArrayOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group r1 = factory.newGroup();
            r1.append("id", 1L);
            r1.append("missing", 1L);
            r1.append("a", 1L);
            r1.append("b", 0L);
            writer.write(r1);
        }
        return baos.toByteArray();
    }

    private static byte[] fileWithoutMissingColumnBytes() throws IOException {
        MessageType schema = new MessageType(
            "without_missing",
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("id"),
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("a"),
            Types.required(PrimitiveType.PrimitiveTypeName.INT64).named("b")
        );
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        SimpleGroupFactory factory = new SimpleGroupFactory(schema);
        try (
            ParquetWriter<Group> writer = ExampleParquetWriter.builder(byteArrayOutputFile(baos))
                .withConf(new PlainParquetConfiguration())
                .withType(schema)
                .withCompressionCodec(CompressionCodecName.UNCOMPRESSED)
                .build()
        ) {
            Group r2 = factory.newGroup();
            r2.append("id", 2L);
            r2.append("a", 0L);
            r2.append("b", 0L);
            writer.write(r2);

            Group r3 = factory.newGroup();
            r3.append("id", 3L);
            r3.append("a", 1L);
            r3.append("b", 0L);
            writer.write(r3);

            Group r4 = factory.newGroup();
            r4.append("id", 4L);
            r4.append("a", 1L);
            r4.append("b", 1L);
            writer.write(r4);
        }
        return baos.toByteArray();
    }

    private static OutputFile byteArrayOutputFile(ByteArrayOutputStream baos) {
        return new OutputFile() {
            @Override
            public PositionOutputStream create(long blockSizeHint) {
                return positionOutputStream(baos);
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

    private static PositionOutputStream positionOutputStream(ByteArrayOutputStream baos) {
        return new PositionOutputStream() {
            private long position = 0;

            @Override
            public long getPos() {
                return position;
            }

            @Override
            public void write(int b) {
                baos.write(b);
                position++;
            }

            @Override
            public void write(byte[] b, int off, int len) {
                baos.write(b, off, len);
                position += len;
            }
        };
    }
}
