/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.mixed;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpHost;
import org.elasticsearch.Version;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.datasources.DatasetRegistry;
import org.elasticsearch.xpack.esql.datasources.EsqlDataSourcesCapabilities;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.DataSourcesS3HttpFixture;
import org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.S3RequestLog;
import org.elasticsearch.xpack.esql.qa.rest.EsqlDataSourceMixedClusterTestSupport;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.ClassRule;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.ACCESS_KEY;
import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.BUCKET;
import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.SECRET_KEY;
import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.WAREHOUSE;
import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.addBlobToFixture;
import static org.elasticsearch.xpack.esql.datasources.S3FixtureUtils.getRequestLogs;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;

/**
 * Exercises external-source plans and profiles across both directions of a 9.5+ mixed-version cluster.
 */
@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class MixedClusterExternalSourceIT extends ESRestTestCase {

    private static final String DATA_SOURCE = "bwc_s3";
    private static final String PROJECTION_DATASET = "bwc_projection";
    private static final String DISTRIBUTED_AGGREGATE_DATASET = "bwc_distributed_aggregate";
    private static final String CACHE_AGGREGATE_DATASET = "bwc_cache_aggregate";
    private static final String DECLARED_DATASET = "bwc_declared";
    private static final String HIVE_DATASET = "bwc_hive";
    private static final String UNION_DATASET = "bwc_union";
    /**
     * Reads a copy of the projection files through a data source holding stored credentials. Those travel encrypted in the
     * plan and are decrypted by the node that reads, so a node reading for a coordinator on the other version exercises both
     * the carried secrets and an older node's own rebuild of them. The fixture also serves unsigned requests, so the reads
     * of this copy are asserted to be signed.
     */
    private static final String CREDENTIALED_DATA_SOURCE = "bwc_s3_credentialed";
    private static final String CREDENTIALED_DATASET = "bwc_credentialed";
    private static final String PROJECTION_PREFIX = WAREHOUSE + "/bwc_projection";
    private static final String AGGREGATE_PREFIX = WAREHOUSE + "/bwc_aggregate";
    private static final String CACHE_AGGREGATE_PREFIX = WAREHOUSE + "/bwc_cache_aggregate";
    private static final String DECLARED_PREFIX = WAREHOUSE + "/bwc_declared";
    private static final String CREDENTIALED_PREFIX = WAREHOUSE + "/bwc_credentialed";
    private static final String HIVE_PREFIX = WAREHOUSE + "/bwc_hive";
    private static final String UNION_PREFIX = WAREHOUSE + "/bwc_union";
    @SuppressWarnings("checkstyle:EmptyJavadoc") // the glob's '/**/' is misread as Javadoc
    private static final String HIVE_GLOB = "s3://" + BUCKET + "/" + HIVE_PREFIX + "/**/*.csv";
    private static final DataSourcesS3HttpFixture s3Fixture = new DataSourcesS3HttpFixture();
    // Use the no-arg factory: serverless BWC overlays an older Clusters that lacks the Path overload.
    private static final ElasticsearchCluster cluster = Clusters.mixedVersionClusterWithStateEncryption();

    @ClassRule
    public static TestRule ruleChain = RuleChain.outerRule((base, description) -> new org.junit.runners.model.Statement() {
        @Override
        public void evaluate() throws Throwable {
            assumeFalse("FIPS mode requires security enabled; this test uses a plain HTTP S3 fixture", inFipsJvm());
            assumeTrue(
                "external data-source BWC coverage starts at 9.5.0",
                EsqlDataSourceMixedClusterTestSupport.bwcVersion().onOrAfter(Version.V_9_5_0)
            );
            assumeTrue(
                "requires distinguishable old and current nodes",
                EsqlDataSourceMixedClusterTestSupport.bwcVersion().before(Version.CURRENT)
            );
            base.evaluate();
        }
    }).around(s3Fixture).around(cluster);

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @BeforeClass
    public static void uploadCsvFiles() {
        for (String prefix : List.of(PROJECTION_PREFIX, DECLARED_PREFIX, CREDENTIALED_PREFIX)) {
            for (int i = 1; i <= 4; i++) {
                String csv = "id:integer,name:keyword,value:integer\n" + i + ",name-" + i + "," + (i * 10) + "\n";
                addBlobToFixture(s3Fixture.getHandler(), prefix + "/part-" + i + ".csv", csv.getBytes(StandardCharsets.UTF_8));
            }
        }
        for (int part = 0; part < 4; part++) {
            StringBuilder csv = new StringBuilder("id:integer,name:keyword,value:integer\n");
            for (int row = 1; row <= 200; row++) {
                int id = part * 200 + row;
                csv.append(id).append(",name-").append(id).append(',').append(id * 10).append('\n');
            }
            byte[] contents = csv.toString().getBytes(StandardCharsets.UTF_8);
            addBlobToFixture(s3Fixture.getHandler(), AGGREGATE_PREFIX + "/part-" + (part + 1) + ".csv", contents);
            if (part == 0) {
                addBlobToFixture(s3Fixture.getHandler(), CACHE_AGGREGATE_PREFIX + "/part-1.csv", contents);
            }
        }
        // The partition column lives only in the path: rows 1-2 under region=a, rows 3-4 under region=b.
        for (int i = 1; i <= 4; i++) {
            String csv = "id:integer,value:integer\n" + i + "," + (i * 10) + "\n";
            String key = HIVE_PREFIX + "/region=" + (i <= 2 ? "a" : "b") + "/part-" + i + ".csv";
            addBlobToFixture(s3Fixture.getHandler(), key, csv.getBytes(StandardCharsets.UTF_8));
        }
    }

    /**
     * Files that a union-by-name read has to reconcile: the last two order their keys differently, add {@code extra}, and
     * the third leaves {@code name} out of one row, so {@code name} is nullable in that file alone.
     */
    @BeforeClass
    public static void uploadNdJsonFiles() {
        List<String> files = List.of("""
            {"id":1,"name":"name-1","value":10}
            """, """
            {"id":2,"name":"name-2","value":20}
            """, """
            {"value":30,"id":3,"name":"name-3","extra":"extra-3"}
            {"value":50,"id":5,"extra":"extra-5"}
            """, """
            {"value":40,"id":4,"name":"name-4","extra":"extra-4"}
            """);
        for (int i = 0; i < files.size(); i++) {
            byte[] contents = files.get(i).getBytes(StandardCharsets.UTF_8);
            addBlobToFixture(s3Fixture.getHandler(), UNION_PREFIX + "/part-" + (i + 1) + ".ndjson", contents);
        }
    }

    @AfterClass
    public static void cleanupDatasets() throws IOException {
        try {
            DatasetRegistry.cleanup(client());
        } finally {
            DatasetRegistry.clearCaches();
        }
    }

    public void testExternalSourceWireCompatibilityInBothDirections() throws Exception {
        assumeTrue(
            "FROM <dataset> is required",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.DATASET_IN_FROM_COMMAND.capabilityName()))
        );
        assumeTrue(
            "data-source registration is required",
            clusterHasCapability(
                adminClient(),
                "PUT",
                "/_query/data_source/{name}",
                List.of(),
                List.of(EsqlDataSourcesCapabilities.DATA_SOURCES)
            ).orElse(false)
        );
        assumeTrue(
            "declared dataset schemas are required",
            clusterHasCapability(
                adminClient(),
                "PUT",
                "/_query/dataset/{name}",
                List.of(),
                List.of(EsqlDataSourcesCapabilities.DATASET_DECLARED_SCHEMA)
            ).orElse(false)
        );

        registerDatasets();
        if (canStoreSecrets()) {
            registerCredentialedDataset();
        }

        ObjectPath nodesInfo = ObjectPath.createFromResponse(adminClient().performRequest(new Request("GET", "/_nodes")));
        List<EsqlDataSourceMixedClusterTestSupport.Node> oldNodes = EsqlDataSourceMixedClusterTestSupport.nodesForCoordinator(
            nodesInfo,
            true
        );
        List<EsqlDataSourceMixedClusterTestSupport.Node> currentNodes = EsqlDataSourceMixedClusterTestSupport.nodesForCoordinator(
            nodesInfo,
            false
        );

        QueryResult expectedProjection = null;
        QueryResult expectedDistributedAggregate = null;
        QueryResult expectedCacheAggregate = null;
        QueryResult expectedDeclared = null;
        for (EsqlDataSourceMixedClusterTestSupport.Node coordinator : List.of(oldNodes.get(0), currentNodes.get(0))) {
            try (RestClient coordinatorClient = coordinatorClient(coordinator)) {
                Map<String, Object> projection = runQuery(
                    coordinatorClient,
                    "FROM " + PROJECTION_DATASET + " | KEEP id, name, value | SORT id | LIMIT 10",
                    "round_robin"
                );
                QueryResult projectionResult = QueryResult.from(projection);
                assertProjectionResult(projectionResult);
                expectedProjection = assertConsistent(expectedProjection, projectionResult);
                assertDistributedProfile(projection, "csv", oldNodes, currentNodes);

                QueryResult coordinatorOnly = QueryResult.from(
                    runQuery(
                        coordinatorClient,
                        "FROM " + PROJECTION_DATASET + " | KEEP id, name, value | SORT id | LIMIT 10",
                        "coordinator_only"
                    )
                );
                assertEquals("distribution modes must return identical columns", projectionResult.columns(), coordinatorOnly.columns());
                assertEquals("distribution modes must return identical rows", projectionResult.values(), coordinatorOnly.values());

                if (canStoreSecrets()) {
                    int logsBefore = getRequestLogs().size();
                    Map<String, Object> credentialed = runQuery(
                        coordinatorClient,
                        "FROM " + CREDENTIALED_DATASET + " | KEEP id, name, value | SORT id | LIMIT 10",
                        "round_robin"
                    );
                    QueryResult credentialedResult = QueryResult.from(credentialed);
                    assertEquals("stored credentials must read the same rows", projectionResult.columns(), credentialedResult.columns());
                    assertEquals("stored credentials must read the same rows", projectionResult.values(), credentialedResult.values());
                    assertDistributedProfile(credentialed, "csv", oldNodes, currentNodes);
                    List<S3RequestLog> logs = getRequestLogs();
                    List<S3RequestLog> credentialedReads = logs.subList(logsBefore, logs.size())
                        .stream()
                        .filter(log -> log.getRequestType().equals("GET_OBJECT") && log.getPath().contains(CREDENTIALED_PREFIX))
                        .toList();
                    assertFalse("the credentialed query must read its files", credentialedReads.isEmpty());
                    for (S3RequestLog read : credentialedReads) {
                        assertTrue("read without the stored credentials: " + read, read.isSigned());
                    }
                }

                String distributedAggregateQuery = "FROM "
                    + DISTRIBUTED_AGGREGATE_DATASET
                    + " | STATS count = COUNT(*), min = MIN(value), max = MAX(value) | LIMIT 1";
                Map<String, Object> distributedAggregate = runQuery(coordinatorClient, distributedAggregateQuery, "round_robin");
                QueryResult distributedAggregateResult = QueryResult.from(distributedAggregate);
                assertDistributedAggregateResult(distributedAggregateResult);
                expectedDistributedAggregate = assertConsistent(expectedDistributedAggregate, distributedAggregateResult);
                assertColdScan(distributedAggregate);
                assertDistributedProfile(distributedAggregate, "csv", oldNodes, currentNodes);

                String cacheAggregateQuery = "FROM " + CACHE_AGGREGATE_DATASET + " | STATS count = COUNT(*) | LIMIT 1";
                Map<String, Object> coldCacheAggregate = runQuery(coordinatorClient, cacheAggregateQuery, "coordinator_only");
                QueryResult cacheAggregateResult = QueryResult.from(coldCacheAggregate);
                assertCacheAggregateResult(cacheAggregateResult);
                expectedCacheAggregate = assertConsistent(expectedCacheAggregate, cacheAggregateResult);
                assertColdScan(coldCacheAggregate);

                // Cache reconciliation can complete asynchronously on distributed paths. Keep every attempt on the
                // concrete coordinator and wait for its profile to affirm that the aggregate was served warm.
                assertBusy(() -> {
                    Map<String, Object> warmAggregate = runQuery(coordinatorClient, cacheAggregateQuery, "coordinator_only");
                    assertEquals(cacheAggregateResult.columns(), QueryResult.from(warmAggregate).columns());
                    assertEquals(cacheAggregateResult.values(), QueryResult.from(warmAggregate).values());
                    assertWarmAggregate(warmAggregate, 1);
                }, 30, TimeUnit.SECONDS);

                QueryResult declared = QueryResult.from(
                    runQuery(
                        coordinatorClient,
                        "FROM " + DECLARED_DATASET + " | KEEP identifier, label | SORT identifier | LIMIT 10",
                        "round_robin"
                    )
                );
                assertDeclaredResult(declared);
                expectedDeclared = assertConsistent(expectedDeclared, declared);
            }
        }
    }

    /**
     * The plan carries a dataset's schema apart from the relation's output, and the two need not match: a metadata column is
     * output but never in the schema, a projection or a filter leaves schema columns out of the output, a Hive partition
     * column is in the schema but not in any file, FORK reads the same dataset once per branch, and a union-by-name read
     * reconciles files that order their columns differently and disagree on which are nullable. Each is read through an old
     * and a current coordinator with round-robin distribution, so each version writes the schema and the other reads it.
     */
    public void testDatasetSchemaAcrossVersions() throws IOException {
        registerDatasets();
        ObjectPath nodesInfo = ObjectPath.createFromResponse(adminClient().performRequest(new Request("GET", "/_nodes")));
        List<EsqlDataSourceMixedClusterTestSupport.Node> oldNodes = EsqlDataSourceMixedClusterTestSupport.nodesForCoordinator(
            nodesInfo,
            true
        );
        List<EsqlDataSourceMixedClusterTestSupport.Node> currentNodes = EsqlDataSourceMixedClusterTestSupport.nodesForCoordinator(
            nodesInfo,
            false
        );

        List<SchemaCase> cases = List.of(
            new SchemaCase(
                "FROM " + PROJECTION_DATASET + " METADATA _file.path | KEEP id, `_file.path` | SORT id | LIMIT 10",
                "csv",
                List.of(Map.of("name", "id", "type", "integer"), Map.of("name", "_file.path", "type", "keyword")),
                List.of(
                    List.of(1, projectionFile(1)),
                    List.of(2, projectionFile(2)),
                    List.of(3, projectionFile(3)),
                    List.of(4, projectionFile(4))
                )
            ),
            new SchemaCase(
                "FROM " + PROJECTION_DATASET + " METADATA _file.path | WHERE id >= 3 | KEEP `_file.path` | SORT `_file.path` | LIMIT 10",
                null,
                List.of(Map.of("name", "_file.path", "type", "keyword")),
                List.of(List.of(projectionFile(3)), List.of(projectionFile(4)))
            ),
            new SchemaCase(
                "FROM " + HIVE_DATASET + " | KEEP id, region, value | SORT id | LIMIT 10",
                "csv",
                List.of(
                    Map.of("name", "id", "type", "integer"),
                    Map.of("name", "region", "type", "keyword"),
                    Map.of("name", "value", "type", "integer")
                ),
                List.of(List.of(1, "a", 10), List.of(2, "a", 20), List.of(3, "b", 30), List.of(4, "b", 40))
            ),
            new SchemaCase(
                "FROM " + HIVE_DATASET + " | WHERE id >= 3 | KEEP region, value | SORT value | LIMIT 10",
                null,
                List.of(Map.of("name", "region", "type", "keyword"), Map.of("name", "value", "type", "integer")),
                List.of(List.of("b", 30), List.of("b", 40))
            ),
            new SchemaCase(
                "FROM " + PROJECTION_DATASET + " | FORK (WHERE id < 3) (WHERE id >= 3) | KEEP id, name, value, _fork | SORT id | LIMIT 10",
                null,
                List.of(
                    Map.of("name", "id", "type", "integer"),
                    Map.of("name", "name", "type", "keyword"),
                    Map.of("name", "value", "type", "integer"),
                    Map.of("name", "_fork", "type", "keyword")
                ),
                List.of(
                    List.of(1, "name-1", 10, "fork1"),
                    List.of(2, "name-2", 20, "fork1"),
                    List.of(3, "name-3", 30, "fork2"),
                    List.of(4, "name-4", 40, "fork2")
                )
            ),
            new SchemaCase(
                "FROM " + UNION_DATASET + " | KEEP id, name, value, extra | SORT id | LIMIT 10",
                "ndjson",
                List.of(
                    Map.of("name", "id", "type", "integer"),
                    Map.of("name", "name", "type", "keyword"),
                    Map.of("name", "value", "type", "integer"),
                    Map.of("name", "extra", "type", "keyword")
                ),
                List.of(
                    Arrays.asList(1, "name-1", 10, null),
                    Arrays.asList(2, "name-2", 20, null),
                    List.of(3, "name-3", 30, "extra-3"),
                    List.of(4, "name-4", 40, "extra-4"),
                    Arrays.asList(5, null, 50, "extra-5")
                )
            ),
            new SchemaCase(
                "FROM " + UNION_DATASET + " | WHERE name IS NULL | KEEP id | SORT id | LIMIT 10",
                null,
                List.of(Map.of("name", "id", "type", "integer")),
                List.of(List.of(5))
            )
        );

        for (EsqlDataSourceMixedClusterTestSupport.Node coordinator : List.of(oldNodes.get(0), currentNodes.get(0))) {
            String through = " through " + (currentNodes.contains(coordinator) ? "a current" : "an old") + " coordinator";
            try (RestClient coordinatorClient = coordinatorClient(coordinator)) {
                for (SchemaCase schemaCase : cases) {
                    // Older nodes warn that a union-by-name column is missing from some files; that warning, and only that
                    // one, must not fail the request.
                    Map<String, Object> response = runQuery(
                        coordinatorClient,
                        schemaCase.query(),
                        "round_robin",
                        warnings -> warnings.stream().anyMatch(w -> w.contains("is not present in some source files") == false)
                    );
                    QueryResult result = QueryResult.from(response);
                    assertEquals(schemaCase.query() + through, schemaCase.columns(), result.columns());
                    assertEquals(schemaCase.query() + through, schemaCase.values(), result.values());
                    // A filter can leave some files unread, so only an unfiltered read is expected to reach every node.
                    if (schemaCase.format() != null) {
                        assertDistributedProfile(response, schemaCase.format(), oldNodes, currentNodes);
                    }
                }
            }
        }
    }

    /**
     * A query and the exact result it must return. {@code format} names the reader every node must run, or is {@code null}
     * when the query need not read every file.
     */
    private record SchemaCase(String query, @Nullable String format, List<Map<String, Object>> columns, List<List<Object>> values) {}

    private static String projectionFile(int part) {
        return "s3://" + BUCKET + "/" + PROJECTION_PREFIX + "/part-" + part + ".csv";
    }

    /**
     * A request filter on a dataset translates to functions an older node cannot deserialize: a keyword range with one bound
     * becomes {@code mv_less} or {@code mv_greater}, an integer range becomes {@code mv_in_range}, and none of the three
     * exists before 9.6.0. The rewrite is gated on the cluster's minimum transport version, so while an older node is in the
     * cluster the query must not fail: the dataset is read unfiltered, and a current coordinator says so in a warning.
     * Round-robin distribution sends the scan to every old node, so the old nodes really do receive the plan. Once every node
     * is on 9.6.0 or later the filter applies.
     */
    public void testRequestFilterOnDatasetAcrossVersions() throws IOException {
        registerDatasets();
        ObjectPath nodesInfo = ObjectPath.createFromResponse(adminClient().performRequest(new Request("GET", "/_nodes")));
        List<EsqlDataSourceMixedClusterTestSupport.Node> oldNodes = EsqlDataSourceMixedClusterTestSupport.nodesForCoordinator(
            nodesInfo,
            true
        );
        List<EsqlDataSourceMixedClusterTestSupport.Node> currentNodes = EsqlDataSourceMixedClusterTestSupport.nodesForCoordinator(
            nodesInfo,
            false
        );
        boolean everyNodeTranslates = EsqlDataSourceMixedClusterTestSupport.bwcVersion().onOrAfter(Version.V_9_6_0);

        List<Object> allIds = List.of(1, 2, 3, 4);
        List<FilterCase> cases = List.of(new FilterCase("a keyword range with an upper bound (mv_less)", """
            {"range": {"name": {"lt": "name-3"}}}""", List.of(1, 2)), new FilterCase("a keyword range with a lower bound (mv_greater)", """
            {"range": {"name": {"gt": "name-2"}}}""", List.of(3, 4)), new FilterCase("an integer range with both bounds (mv_in_range)", """
            {"range": {"value": {"gte": 15, "lte": 35}}}""", List.of(2, 3)));
        for (FilterCase filterCase : cases) {
            assertThat(
                filterCase.description() + " must select part of the data, or whether it applied cannot be observed",
                filterCase.filteredIds().size(),
                allOf(greaterThan(0), lessThan(allIds.size()))
            );
        }

        for (EsqlDataSourceMixedClusterTestSupport.Node coordinator : List.of(oldNodes.get(0), currentNodes.get(0))) {
            boolean currentCoordinator = currentNodes.contains(coordinator);
            try (RestClient coordinatorClient = coordinatorClient(coordinator)) {
                for (FilterCase filterCase : cases) {
                    for (String distribution : List.of("round_robin", "coordinator_only")) {
                        String context = filterCase.description()
                            + " through "
                            + (currentCoordinator ? "a current" : "an old")
                            + " coordinator with "
                            + distribution;
                        // A failure to deserialize on any node surfaces here as a thrown ResponseException.
                        FilteredResult result = runFilteredQuery(coordinatorClient, filterCase.filter(), distribution);

                        if (everyNodeTranslates) {
                            assertEquals(context + " applies the filter", filterCase.filteredIds(), result.ids());
                            assertThat(context, result.warnings(), not(hasItem(containsString("Request filter not applied"))));
                        } else {
                            assertThat(
                                context + " never returns fewer rows than the filter selects",
                                result.ids(),
                                hasItems(filterCase.filteredIds().toArray())
                            );
                            if (currentCoordinator) {
                                assertEquals(context + " skips the rewrite and reads every row", allIds, result.ids());
                                assertThat(
                                    context + " says the filter was not applied",
                                    result.warnings(),
                                    hasItem(allOf(containsString("a node is too old to evaluate it"), containsString(PROJECTION_DATASET)))
                                );
                            }
                        }
                        if ("round_robin".equals(distribution)) {
                            assertDistributedProfile(result.response(), "csv", oldNodes, currentNodes);
                        }
                    }
                }
            }
        }
    }

    private record FilterCase(String description, String filter, List<Object> filteredIds) {}

    private record FilteredResult(Map<String, Object> response, List<Object> ids, List<String> warnings) {}

    @SuppressWarnings("unchecked")
    private static FilteredResult runFilteredQuery(RestClient coordinatorClient, String filter, String distribution) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity(Strings.format("""
            {
              "query": "FROM %s | KEEP id | SORT id",
              "filter": %s,
              "profile": true,
              "accept_pragma_risks": true,
              "pragma": {"external_distribution": "%s"}
            }""", PROJECTION_DATASET, filter, distribution));
        // The not-applied warning is the behaviour under test; the default strict handler would turn it into a failure.
        request.setOptions(request.getOptions().toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE).build());
        Response response = coordinatorClient.performRequest(request);
        Map<String, Object> body = entityAsMap(response);
        List<Object> ids = ((List<List<Object>>) body.get("values")).stream().map(row -> row.get(0)).toList();
        return new FilteredResult(body, ids, response.getWarnings());
    }

    private static void registerDatasets() throws IOException {
        DatasetRegistry.ensureDataSource(client(), DATA_SOURCE, "s3", Map.of("endpoint", s3Fixture.getAddress(), "auth", "anonymous"));
        DatasetRegistry.ensureDataset(client(), PROJECTION_DATASET, DATA_SOURCE, s3Glob(PROJECTION_PREFIX), null);
        DatasetRegistry.ensureDataset(client(), DISTRIBUTED_AGGREGATE_DATASET, DATA_SOURCE, s3Glob(AGGREGATE_PREFIX), null);
        DatasetRegistry.ensureDataset(
            client(),
            CACHE_AGGREGATE_DATASET,
            DATA_SOURCE,
            "s3://" + BUCKET + "/" + CACHE_AGGREGATE_PREFIX + "/part-1.csv",
            null
        );
        DatasetRegistry.ensureDataset(client(), DECLARED_DATASET, DATA_SOURCE, s3Glob(DECLARED_PREFIX), """
            {
              "mappings": {
                "dynamic": "false",
                "properties": {
                  "identifier": {"type": "integer", "path": "id"},
                  "label": {"type": "keyword", "path": "name"}
                }
              }
            }""");
        DatasetRegistry.ensureDataset(client(), HIVE_DATASET, DATA_SOURCE, HIVE_GLOB, """
            {"partition_detection": "hive"}""");
        DatasetRegistry.ensureDataset(client(), UNION_DATASET, DATA_SOURCE, "s3://" + BUCKET + "/" + UNION_PREFIX + "/*.ndjson", """
            {"schema_resolution": "union_by_name"}""");
    }

    private static void registerCredentialedDataset() throws Exception {
        // the key is created shortly after the master has checked that every node can persist it
        assertBusy(() -> {
            try {
                DatasetRegistry.ensureDataSource(
                    client(),
                    CREDENTIALED_DATA_SOURCE,
                    "s3",
                    Map.of("endpoint", s3Fixture.getAddress(), "access_key", ACCESS_KEY, "secret_key", SECRET_KEY)
                );
            } catch (ResponseException e) {
                if (e.getResponse().getStatusLine().getStatusCode() != RestStatus.SERVICE_UNAVAILABLE.getStatus()) {
                    throw e;
                }
                throw new AssertionError(e);
            }
        }, 30, TimeUnit.SECONDS);
        DatasetRegistry.ensureDataset(client(), CREDENTIALED_DATASET, CREDENTIALED_DATA_SOURCE, s3Glob(CREDENTIALED_PREFIX), null);
    }

    /**
     * Whether the cluster gets a key to encrypt data source secrets with. A current master creates it only once every node can
     * report that it can persist it, which nodes on versions without {@code encryption.can_persist_key_check} can't.
     */
    private static boolean canStoreSecrets() {
        return clusterHasFeature("encryption.can_persist_key_check");
    }

    private static String s3Glob(String prefix) {
        return "s3://" + BUCKET + "/" + prefix + "/*.csv";
    }

    private RestClient coordinatorClient(EsqlDataSourceMixedClusterTestSupport.Node coordinator) throws IOException {
        return buildClient(restClientSettings(), new HttpHost[] { HttpHost.create(coordinator.httpAddress()) });
    }

    private static Map<String, Object> runQuery(RestClient coordinatorClient, String query, String distribution) throws IOException {
        return runQuery(coordinatorClient, query, distribution, WarningsHandler.STRICT);
    }

    private static Map<String, Object> runQuery(
        RestClient coordinatorClient,
        String query,
        String distribution,
        WarningsHandler warningsHandler
    ) throws IOException {
        Request request = new Request("POST", "/_query");
        request.setOptions(request.getOptions().toBuilder().setWarningsHandler(warningsHandler).build());
        request.setJsonEntity(Strings.format("""
            {
              "query": "%s",
              "profile": true,
              "accept_pragma_risks": true,
              "pragma": {"external_distribution": "%s"}
            }""", query, distribution));
        return entityAsMap(coordinatorClient.performRequest(request));
    }

    private static QueryResult assertConsistent(QueryResult expected, QueryResult actual) {
        if (expected != null) {
            assertEquals("coordinator versions must return identical columns", expected.columns(), actual.columns());
            assertEquals("coordinator versions must return identical rows", expected.values(), actual.values());
            return expected;
        }
        return actual;
    }

    private static void assertProjectionResult(QueryResult result) {
        assertEquals(
            List.of(
                Map.of("name", "id", "type", "integer"),
                Map.of("name", "name", "type", "keyword"),
                Map.of("name", "value", "type", "integer")
            ),
            result.columns()
        );
        assertEquals(
            List.of(List.of(1, "name-1", 10), List.of(2, "name-2", 20), List.of(3, "name-3", 30), List.of(4, "name-4", 40)),
            result.values()
        );
    }

    private static void assertDistributedAggregateResult(QueryResult result) {
        assertEquals(1, result.values().size());
        assertEquals(800L, ((Number) result.values().get(0).get(0)).longValue());
        assertEquals(10, ((Number) result.values().get(0).get(1)).intValue());
        assertEquals(8000, ((Number) result.values().get(0).get(2)).intValue());
    }

    private static void assertCacheAggregateResult(QueryResult result) {
        assertEquals(1, result.values().size());
        assertEquals(200L, ((Number) result.values().get(0).get(0)).longValue());
    }

    private static void assertDeclaredResult(QueryResult result) {
        assertEquals(
            List.of(Map.of("name", "identifier", "type", "integer"), Map.of("name", "label", "type", "keyword")),
            result.columns()
        );
        assertEquals(List.of(List.of(1, "name-1"), List.of(2, "name-2"), List.of(3, "name-3"), List.of(4, "name-4")), result.values());
    }

    @SuppressWarnings("unchecked")
    private static void assertDistributedProfile(
        Map<String, Object> response,
        String format,
        List<EsqlDataSourceMixedClusterTestSupport.Node> oldNodes,
        List<EsqlDataSourceMixedClusterTestSupport.Node> currentNodes
    ) {
        Set<String> readerNodes = readerNodes(response, format);
        assertFalse("profile must contain a " + format + " reader status", readerNodes.isEmpty());
        assertTrue(
            "round_robin must execute " + format + " scans on every old node that runs external scans; saw " + readerNodes,
            readerNodes.containsAll(scanningNodeNames(oldNodes))
        );
        assertTrue(
            "round_robin must execute " + format + " scans on every current node that runs external scans; saw " + readerNodes,
            readerNodes.containsAll(scanningNodeNames(currentNodes))
        );
    }

    /**
     * The nodes a round-robin scan is expected to reach. A stateless cluster's index nodes never get one, so they are left
     * out rather than expected to read external data.
     */
    private static List<String> scanningNodeNames(List<EsqlDataSourceMixedClusterTestSupport.Node> nodes) {
        return nodes.stream()
            .filter(EsqlDataSourceMixedClusterTestSupport.Node::runsExternalScans)
            .map(EsqlDataSourceMixedClusterTestSupport.Node::name)
            .toList();
    }

    @SuppressWarnings("unchecked")
    private static Set<String> readerNodes(Map<String, Object> response, String format) {
        Map<String, Object> profile = (Map<String, Object>) response.get("profile");
        assertNotNull("profile is required", profile);
        List<Map<String, Object>> drivers = (List<Map<String, Object>>) profile.get("drivers");
        Set<String> readerNodes = new HashSet<>();
        for (Map<String, Object> driver : drivers) {
            List<Map<String, Object>> operators = (List<Map<String, Object>>) driver.get("operators");
            for (Map<String, Object> operator : operators) {
                Map<String, Object> status = (Map<String, Object>) operator.get("status");
                if (status == null) {
                    continue;
                }
                Map<String, Object> formatReader = (Map<String, Object>) status.get("format_reader");
                if (formatReader != null && format.equals(formatReader.get("format"))) {
                    readerNodes.add((String) driver.get("node_name"));
                }
            }
        }
        return readerNodes;
    }

    @SuppressWarnings("unchecked")
    private static void assertColdScan(Map<String, Object> response) {
        Map<String, Object> profile = (Map<String, Object>) response.get("profile");
        assertNotNull("profile is required", profile);
        assertTrue("cold aggregate must scan external splits", ((Number) profile.get("splits_scanned")).intValue() > 0);
        assertNull("cold aggregate must not report a warm short-circuit", profile.get("external_warm_aggregates"));
    }

    @SuppressWarnings("unchecked")
    private static void assertWarmAggregate(Map<String, Object> response, int expectedWarmAggregates) {
        Map<String, Object> profile = (Map<String, Object>) response.get("profile");
        assertNotNull("profile is required", profile);
        Number warm = (Number) profile.get("external_warm_aggregates");
        assertNotNull("warm aggregate must report cached source metadata", warm);
        assertEquals("every aggregate branch must be served from cached metadata", expectedWarmAggregates, warm.intValue());
        assertNull("warm aggregate must not scan external splits", profile.get("splits_scanned"));
    }

    private record QueryResult(List<Map<String, Object>> columns, List<List<Object>> values) {
        @SuppressWarnings("unchecked")
        static QueryResult from(Map<String, Object> response) {
            return new QueryResult((List<Map<String, Object>>) response.get("columns"), (List<List<Object>>) response.get("values"));
        }
    }
}
