/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */
package org.elasticsearch.xpack.esql.qa.single_node;

import com.carrotsearch.randomizedtesting.annotations.ParametersFactory;
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.HttpEntity;
import org.apache.http.util.EntityUtils;
import org.apache.lucene.search.DocIdSetIterator;
import org.elasticsearch.Build;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.ListMatcher;
import org.elasticsearch.test.MapMatcher;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.LogType;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.elasticsearch.xpack.esql.planner.PlannerSettings;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase;
import org.elasticsearch.xpack.esql.tools.ProfileParser;
import org.hamcrest.Matcher;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.ClassRule;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.test.ListMatcher.matchesList;
import static org.elasticsearch.test.MapMatcher.assertMap;
import static org.elasticsearch.test.MapMatcher.matchesMap;
import static org.elasticsearch.xpack.esql.core.type.DataType.isMillisOrNanos;
import static org.elasticsearch.xpack.esql.planner.PlannerSettings.LUCENE_TOPN_LIMIT;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.Mode.SYNC;
import static org.elasticsearch.xpack.esql.tools.ProfileParser.parseProfile;
import static org.elasticsearch.xpack.esql.tools.ProfileParser.readProfileFromResponse;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.any;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.either;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.oneOf;
import static org.hamcrest.Matchers.startsWith;
import static org.hamcrest.core.Is.is;

@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class RestEsqlIT extends RestEsqlTestCase {
    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(
        specBuilder -> specBuilder.name("esql-cluster").plugin("mapper-size").plugin("mapper-murmur3")
    );

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @ParametersFactory(argumentFormatting = "%1s")
    public static List<Object[]> modes() {
        return Arrays.stream(Mode.values()).map(m -> new Object[] { m }).toList();
    }

    public RestEsqlIT(Mode mode) {
        super(mode);
    }

    public void testBasicEsql() throws IOException {
        indexTimestampData(1);

        RequestObjectBuilder builder = requestObjectBuilder().query(fromIndex() + " | stats avg(value)");
        if (Build.current().isSnapshot()) {
            builder.pragmas(Settings.builder().put("data_partitioning", "shard").build());
        }
        Map<String, Object> result = runEsql(builder);

        Map<String, String> colA = Map.of("name", "avg(value)", "type", "double");
        assertResultMap(result, List.of(colA), List.of(List.of(499.5d)));
        assertTrue(result.containsKey("took"));
    }

    public void testInvalidPragma() throws IOException {
        assumeTrue("pragma only enabled on snapshot builds", Build.current().isSnapshot());
        createIndex("test-index");
        for (int i = 0; i < 10; i++) {
            Request request = new Request("POST", "/test-index/_doc/");
            request.addParameter("refresh", "true");
            request.setJsonEntity("{\"f\":" + i + "}");
            assertOK(client().performRequest(request));
        }
        RequestObjectBuilder builder = requestObjectBuilder().query("from test-index | limit 1 | keep f").allowPartialResults(false);
        builder.pragmas(Settings.builder().put("data_partitioning", "invalid-option").build());
        ResponseException re = expectThrows(ResponseException.class, () -> runEsqlSync(builder));
        assertThat(EntityUtils.toString(re.getResponse().getEntity()), containsString("No enum constant"));

        assertThat(deleteIndex("test-index").isAcknowledged(), is(true)); // clean up
    }

    public void testPragmaNotAllowed() throws IOException {
        assumeFalse("pragma only disabled on release builds", Build.current().isSnapshot());
        RequestObjectBuilder builder = requestObjectBuilder().query("row a = 1, b = 2");
        builder.pragmas(Settings.builder().put("data_partitioning", "shard").build());
        ResponseException re = expectThrows(ResponseException.class, () -> runEsqlSync(builder));
        assertThat(EntityUtils.toString(re.getResponse().getEntity()), containsString("[pragma] only allowed in snapshot builds"));
    }

    public void testStreamingParameterNotAcceptedOnQuery() {
        Request request = new Request("POST", "/_query");
        request.addParameter("streaming", "true");
        request.addParameter("format", "ndjson");
        request.setJsonEntity("{\"query\": \"ROW a = 1\"}");
        ResponseException re = expectThrows(
            ResponseException.class,
            containsString("contains unrecognized parameter: [streaming]"),
            () -> client().performRequest(request)
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testStreamingEndpointNotAvailableOnReleaseBuilds() {
        assumeFalse("streaming is disabled on release builds", Build.current().isSnapshot());
        Request request = new Request("POST", "/_query/stream");
        request.setJsonEntity("{\"query\": \"ROW a = 1\"}");
        ResponseException re = expectThrows(
            ResponseException.class,
            containsString("no handler found for uri"),
            () -> client().performRequest(request)
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testDoNotLogWithInfo() throws IOException {
        try {
            setLoggingLevel("INFO");
            RequestObjectBuilder builder = requestObjectBuilder().query("ROW DO_NOT_LOG_ME = 1");
            Map<String, Object> result = runEsql(builder);
            Map<String, String> colA = Map.of("name", "DO_NOT_LOG_ME", "type", "integer");
            assertResultMap(result, List.of(colA), List.of(List.of(1)));
            for (int i = 0; i < cluster.getNumNodes(); i++) {
                try (InputStream log = cluster.getNodeLog(i, LogType.SERVER)) {
                    Streams.readAllLines(log, line -> assertThat(line, not(containsString("DO_NOT_LOG_ME"))));
                }
            }
        } finally {
            setLoggingLevel(null);
        }
    }

    public void testDoLogWithDebug() throws IOException {
        try {
            setLoggingLevel("DEBUG");
            RequestObjectBuilder builder = requestObjectBuilder().query("ROW DO_LOG_ME = 1");
            Map<String, Object> result = runEsql(builder);
            Map<String, String> colA = Map.of("name", "DO_LOG_ME", "type", "integer");
            assertResultMap(result, List.of(colA), List.of(List.of(1)));
            boolean[] found = new boolean[] { false };
            for (int i = 0; i < cluster.getNumNodes(); i++) {
                try (InputStream log = cluster.getNodeLog(i, LogType.SERVER)) {
                    Streams.readAllLines(log, line -> {
                        if (line.contains("DO_LOG_ME")) {
                            found[0] = true;
                        }
                    });
                }
            }
            assertThat(found[0], equalTo(true));
        } finally {
            setLoggingLevel(null);
        }
    }

    private void setLoggingLevel(String level) throws IOException {
        Request request = new Request("PUT", "/_cluster/settings");
        request.setJsonEntity("""
            {
                "persistent": {
                    "logger.org.elasticsearch.xpack.esql.action": $LEVEL$
                }
            }
            """.replace("$LEVEL$", level == null ? "null" : '"' + level + '"'));
        client().performRequest(request);
    }

    private void setTruncationWindowMax(Integer size) throws IOException {
        Request request = new Request("PUT", "/_cluster/settings");
        request.setJsonEntity("""
            {
                "persistent": {
                    "esql.query.result_truncation_max_size": $SIZE$
                }
            }
            """.replace("$SIZE$", size == null ? "null" : Integer.toString(size)));
        client().performRequest(request);
    }

    public void testIncompatibleMappingsErrors() throws IOException {
        // create first index
        Request request = new Request("PUT", "/index1");
        request.setJsonEntity("""
            {
               "mappings": {
                 "_size": {
                   "enabled": true
                 },
                 "properties": {
                   "message": {
                     "type": "keyword",
                     "fields": {
                       "hash": {
                         "type": "murmur3"
                       }
                     }
                   }
                 }
               }
            }
            """);
        assertEquals(200, client().performRequest(request).getStatusLine().getStatusCode());

        // create second index
        request = new Request("PUT", "/index2");
        request.setJsonEntity("""
            {
              "mappings": {
                "properties": {
                  "message": {
                    "type": "long",
                    "fields": {
                      "hash": {
                        "type": "integer"
                      }
                    }
                  }
                }
              }
            }
            """);
        assertEquals(200, client().performRequest(request).getStatusLine().getStatusCode());

        // create alias
        request = new Request("POST", "/_aliases");
        request.setJsonEntity("""
            {
              "actions": [
                {
                  "add": {
                    "index": "index1",
                    "alias": "test_alias"
                  }
                },
                {
                  "add": {
                    "index": "index2",
                    "alias": "test_alias"
                  }
                }
              ]
            }
            """);
        assertEquals(200, client().performRequest(request).getStatusLine().getStatusCode());
        assertException(
            "from index1,index2 | stats count(message)",
            "VerificationException",
            "Cannot use field [message] due to ambiguities",
            "incompatible types: [keyword] in [index1], [long] in [index2]"
        );
        assertException(
            "from test_alias | where message is not null",
            "VerificationException",
            "Cannot use field [message] due to ambiguities",
            "incompatible types: [keyword] in [index1], [long] in [index2]"
        );
        assertException("from test_alias | where _size is not null | limit 1", "Unknown column [_size]");
        assertException(
            "from test_alias | where message.hash is not null | limit 1",
            "Cannot use field [message.hash] with unsupported type [murmur3]"
        );
        assertException(
            "from index1 | where message.hash is not null | limit 1",
            "Cannot use field [message.hash] with unsupported type [murmur3]"
        );
        // clean up
        assertThat(deleteIndex("index1").isAcknowledged(), Matchers.is(true));
        assertThat(deleteIndex("index2").isAcknowledged(), Matchers.is(true));
    }

    public void testTableDuplicateNames() throws IOException {
        Request request = new Request("POST", "/_query");
        request.setJsonEntity("""
            {
              "query": "FROM a=1",
              "tables": {
                "t": {
                  "a": {"integer": [1]},
                  "a": {"integer": [1]}
                }
              }
            }""");
        ResponseException re = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(re.getMessage(), containsString("[6:10] Duplicate field 'a'"));
    }

    public void testProfile() throws IOException {
        indexTimestampData(1);

        RequestObjectBuilder builder = requestObjectBuilder().query(fromIndex() + " | STATS AVG(value)");
        builder.profile(true);
        if (Build.current().isSnapshot()) {
            // Lock to shard level partitioning, so we get consistent profile output
            builder.pragmas(Settings.builder().put("data_partitioning", "shard").build());
        }
        Map<String, Object> result = runEsql(builder);
        assertResultMap(
            result,
            getResultMatcher(result).entry("profile", getProfileMatcher()),
            matchesList().item(matchesMap().entry("name", "AVG(value)").entry("type", "double")),
            equalTo(List.of(List.of(499.5d)))
        );

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> profiles = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers");
        for (Map<String, Object> p : profiles) {
            fixTypesOnProfile(p);
            assertThat(p, commonProfile());
            List<String> sig = new ArrayList<>();
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> operators = (List<Map<String, Object>>) p.get("operators");
            for (Map<String, Object> o : operators) {
                sig.add(signature(o));
            }
            for (Map<String, Object> o : operators) {
                checkOperatorProfile(sig, o);
            }
            String description = p.get("description").toString();
            switch (description) {
                case "data" -> assertMap(
                    sig,
                    // No EvalOperator: the sum reads the long itself, instead of a TO_DOUBLE of it.
                    matchesList().item("LuceneSourceOperator")
                        .item("ValuesSourceReaderOperator")
                        .item("AggregationOperator")
                        .item("ExchangeSinkOperator")
                );
                case "node_reduce" -> assertThat(
                    sig,
                    either(matchesList().item("ExchangeSourceOperator").item("ExchangeSinkOperator")).or(
                        matchesList().item("ExchangeSourceOperator").item("AggregationOperator").item("ExchangeSinkOperator")
                    )
                );
                case "final" -> assertMap(
                    sig,
                    matchesList().item("ExchangeSourceOperator")
                        .item("AggregationOperator")
                        .item("ProjectOperator")
                        .item("LimitOperator")
                        .item("EvalOperator")
                        .item("ProjectOperator")
                        .item("OutputOperator")
                );
                default -> throw new IllegalArgumentException("can't match " + description);
            }
        }
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> plans = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("plans");
        for (Map<String, Object> plan : plans) {
            assertThat(plan.get("cluster_name"), equalTo("esql-cluster"));
            assertThat(plan.get("node_name"), notNullValue());
            assertThat(plan.get("plan"), notNullValue());
            String description = (String) plan.get("description");
            assertTrue("Unexpected plan description " + description, Set.of("final", "node_reduce", "data").contains(description));
            switch (description) {
                case "final", "data" -> {
                    assertThat((int) plan.get("logical_optimization_nanos"), greaterThanOrEqualTo(0));
                    assertThat((int) plan.get("physical_optimization_nanos"), greaterThanOrEqualTo(0));
                    assertFalse(plan.containsKey("reduction_nanos"));
                }
                case "node_reduce" -> {
                    assertThat((int) plan.get("reduction_nanos"), greaterThanOrEqualTo(0));
                    assertFalse(plan.containsKey("logical_optimization_nanos"));
                    assertFalse(plan.containsKey("physical_optimization_nanos"));
                }
                default -> {
                }
            }
        }
    }

    private final String PROCESS_NAME = "process_name";
    private final String THREAD_NAME = "thread_name";

    @SuppressWarnings("unchecked")
    public void testProfileParsing() throws IOException {
        indexTimestampData(1);

        RequestObjectBuilder builder = new RequestObjectBuilder(XContentType.JSON).query(fromIndex() + " | stats avg(value)").profile(true);
        Request request = prepareRequestWithOptions(builder, SYNC);
        HttpEntity response = performRequest(request).getEntity();

        ProfileParser.Profile profile;
        try (InputStream responseContent = response.getContent()) {
            profile = readProfileFromResponse(responseContent);
        }

        ByteArrayOutputStream os = new ByteArrayOutputStream();
        try (XContentBuilder jsonOutputBuilder = new XContentBuilder(JsonXContent.jsonXContent, os)) {
            parseProfile(profile, jsonOutputBuilder);
        }

        // Read the written JSON again into a map, so we can make assertions on it
        ByteArrayInputStream profileJson = new ByteArrayInputStream(os.toByteArray());
        Map<String, Object> parsedProfile = XContentHelper.convertToMap(JsonXContent.jsonXContent, profileJson, true);

        assertEquals("ns", parsedProfile.get("displayTimeUnit"));
        List<Map<String, Object>> events = (List<Map<String, Object>>) parsedProfile.get("traceEvents");
        // At least 1 metadata event to declare the node, and 2 events each for the data and final drivers, resp.
        assertThat(events.size(), greaterThanOrEqualTo(5));

        String clusterName = "esql-cluster";
        Set<String> expectedProcessNames = new HashSet<>();
        for (int i = 0; i < cluster.getNumNodes(); i++) {
            expectedProcessNames.add(clusterName + ":" + cluster.getName(i));
        }

        int seenNodes = 0;
        int seenDrivers = 0;
        // Declaration of each node as a "process" via a metadata event (phase `ph` is `M`)
        // First event has to declare the first seen node.
        Map<String, Object> nodeMetadata = events.get(0);
        assertProcessMetadataForNextNode(nodeMetadata, expectedProcessNames, seenNodes++);

        // The rest should be pairs of 2 events: first, a metadata event, declaring 1 "thread" per driver in the profile, then
        // a "complete" event (phase `ph` is `X`) with a timestamp, duration `dur`, thread duration `tdur` (cpu time) and additional
        // arguments obtained from the driver.
        // Except when run as part of the Serverless tests, which can involve more than 1 node - in which case, there will be more node
        // metadata events.
        for (int i = 1; i < events.size() - 1;) {
            String eventName = (String) events.get(i).get("name");
            assertTrue(Set.of(THREAD_NAME, PROCESS_NAME).contains(eventName));
            if (eventName.equals(THREAD_NAME)) {
                Map<String, Object> metadataEventForDriver = events.get(i);
                Map<String, Object> eventForDriver = events.get(i + 1);
                assertDriverData(metadataEventForDriver, eventForDriver, seenNodes, seenDrivers);
                i = i + 2;
                seenDrivers++;
            } else if (eventName.equals(PROCESS_NAME)) {
                Map<String, Object> metadataEventForNode = events.get(i);
                assertProcessMetadataForNextNode(metadataEventForNode, expectedProcessNames, seenNodes);
                i++;
                seenNodes++;
            }
        }
    }

    @SuppressWarnings("unchecked")
    public void assertProcessMetadataForNextNode(Map<String, Object> nodeMetadata, Set<String> expectedNamesForNodes, int seenNodes) {
        assertEquals("M", nodeMetadata.get("ph"));
        assertEquals(PROCESS_NAME, nodeMetadata.get("name"));
        assertEquals(seenNodes, nodeMetadata.get("pid"));

        Map<String, Object> nodeMetadataArgs = (Map<String, Object>) nodeMetadata.get("args");
        assertTrue(expectedNamesForNodes.contains((String) nodeMetadataArgs.get("name")));
    }

    @SuppressWarnings("unchecked")
    public void assertDriverData(Map<String, Object> driverMetadata, Map<String, Object> driverEvent, int seenNodes, int seenDrivers) {
        assertEquals("M", driverMetadata.get("ph"));
        assertEquals(THREAD_NAME, driverMetadata.get("name"));
        assertTrue((int) driverMetadata.get("pid") < seenNodes);
        assertEquals(seenDrivers, driverMetadata.get("tid"));
        Map<String, Object> driverMetadataArgs = (Map<String, Object>) driverMetadata.get("args");
        String driverType = (String) driverMetadataArgs.get("name");
        assertThat(driverType, oneOf("data", "node_reduce", "final"));

        assertEquals("X", driverEvent.get("ph"));
        assertThat((String) driverEvent.get("name"), startsWith(driverType));
        // Category used to implicitly colour-code and group drivers
        assertEquals(driverType, driverEvent.get("cat"));
        assertTrue((int) driverEvent.get("pid") < seenNodes);
        assertEquals(seenDrivers, driverEvent.get("tid"));
        long timestampMillis = (long) driverEvent.get("ts");
        double durationMicros = (double) driverEvent.get("dur");
        double cpuDurationMicros = (double) driverEvent.get("tdur");
        assertTrue(timestampMillis >= 0);
        assertTrue(durationMicros >= 0);
        assertTrue(cpuDurationMicros >= 0);
        assertTrue(durationMicros >= cpuDurationMicros);

        // This should contain the essential information from a driver, like its operators, and will be just attached to the slice/
        // visible when clicking on it.
        Map<String, Object> driverSliceArgs = (Map<String, Object>) driverEvent.get("args");
        assertNotNull(driverSliceArgs.get("cpu_nanos"));
        assertNotNull(driverSliceArgs.get("took_nanos"));
        assertNotNull(driverSliceArgs.get("iterations"));
        assertNotNull(driverSliceArgs.get("sleeps"));
        assertThat(((List<String>) driverSliceArgs.get("operators")), not(empty()));
    }

    @AwaitsFix(bugUrl = "disabled until JOIN infrastructrure properly lands")
    public void testInlineStatsProfile() throws IOException {
        indexTimestampData(1);

        RequestObjectBuilder builder = requestObjectBuilder().query(fromIndex() + " | INLINE STATS AVG(value) | SORT value ASC");
        builder.profile(true);
        if (Build.current().isSnapshot()) {
            // Lock to shard level partitioning, so we get consistent profile output
            builder.pragmas(Settings.builder().put("data_partitioning", "shard").build());
        }

        Map<String, Object> result = runEsql(builder);
        ListMatcher values = matchesList();
        for (int i = 0; i < 1000; i++) {
            values = values.item(matchesList().item("2020-12-12T00:00:00.000Z").item("value" + i).item("value" + i).item(i).item(499.5));
        }
        assertResultMap(
            result,
            getResultMatcher(result).entry("profile", getProfileMatcher()),
            matchesList().item(matchesMap().entry("name", "@timestamp").entry("type", "date"))
                .item(matchesMap().entry("name", "test").entry("type", "text"))
                .item(matchesMap().entry("name", "test.keyword").entry("type", "keyword"))
                .item(matchesMap().entry("name", "value").entry("type", "long"))
                .item(matchesMap().entry("name", "AVG(value)").entry("type", "double")),
            values
        );

        List<List<String>> signatures = new ArrayList<>();
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> profiles = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers");
        for (Map<String, Object> p : profiles) {
            fixTypesOnProfile(p);
            assertThat(p, commonProfile());
            List<String> sig = new ArrayList<>();
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> operators = (List<Map<String, Object>>) p.get("operators");
            for (Map<String, Object> o : operators) {
                sig.add(signature(o));
            }
            for (Map<String, Object> o : operators) {
                checkOperatorProfile(sig, o);
            }
            signatures.add(sig);
        }
        // TODO adapt this to use description once this is re-enabled
        assertThat(
            signatures,
            containsInAnyOrder(
                // First pass read and start agg
                matchesList().item("LuceneSourceOperator")
                    .item("ValuesSourceReaderOperator")
                    .item("AggregationOperator")
                    .item("ExchangeSinkOperator"),
                // First pass node level reduce
                matchesList().item("ExchangeSourceOperator").item("ExchangeSinkOperator"),
                // First pass finish agg
                matchesList().item("ExchangeSourceOperator")
                    .item("AggregationOperator")
                    .item("ProjectOperator")
                    .item("EvalOperator")
                    .item("ProjectOperator")
                    .item("OutputOperator"),
                // Second pass read and join via eval
                matchesList().item("LuceneTopNSourceOperator")
                    .item("EvalOperator")
                    .item("ValuesSourceReaderOperator")
                    .item("ProjectOperator")
                    .item("ExchangeSinkOperator"),
                // Second pass node level reduce
                matchesList().item("ExchangeSourceOperator").item("ExchangeSinkOperator"),
                // Second pass finish
                matchesList().item("ExchangeSourceOperator").item("TopNOperator").item("OutputOperator")
            )
        );
    }

    public void testSmallTopNProfile() throws IOException {
        testTopNProfile(false);
    }

    public void testGiantTopNProfile() throws IOException {
        testTopNProfile(true);
    }

    private void testTopNProfile(boolean giant) throws IOException {
        try {
            setTruncationWindowMax(1000000);
            indexTimestampData(1);

            int size = between(1, LUCENE_TOPN_LIMIT.get(Settings.EMPTY).intValue() - 1);
            if (giant) {
                size += LUCENE_TOPN_LIMIT.get(Settings.EMPTY).intValue();
            }
            RequestObjectBuilder builder = requestObjectBuilder().query(fromIndex() + " | KEEP value | SORT value ASC | LIMIT " + size);

            builder.pragmas(Settings.builder().put("data_partitioning", "shard").build());
            builder.profile(true);
            builder.pragmasOk();

            Map<String, Object> result = runEsql(builder);
            ListMatcher values = matchesList();
            for (int i = 0; i < Math.min(1000, size); i++) {
                values = values.item(List.of(i));
            }
            assertResultMap(
                result,
                getResultMatcher(result).entry("profile", getProfileMatcher()),
                matchesList().item(matchesMap().entry("name", "value").entry("type", "long")),
                values
            );

            @SuppressWarnings("unchecked")
            List<Map<String, Object>> profiles = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers");
            for (Map<String, Object> p : profiles) {
                fixTypesOnProfile(p);
                assertThat(p, commonProfile());
                List<String> sig = new ArrayList<>();
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> operators = (List<Map<String, Object>>) p.get("operators");
                for (Map<String, Object> o : operators) {
                    sig.add(signature(o));
                }
                for (Map<String, Object> o : operators) {
                    checkOperatorProfile(sig, o);
                }
                String description = p.get("description").toString();
                switch (description) {
                    case "data" -> assertMap(
                        sig,
                        giant
                            ? matchesList().item("LuceneSourceOperator")
                                .item("ValuesSourceReaderOperator")
                                .item("TopNOperator")
                                .item("ProjectOperator")
                                .item("ExchangeSinkOperator")
                            : matchesList().item("LuceneTopNSourceOperator")
                                .item("ValuesSourceReaderOperator")
                                .item("ProjectOperator")
                                .item("ExchangeSinkOperator")
                    );
                    case "node_reduce" -> assertThat(
                        sig,
                        // If the coordinating node and data node are the same node then we get this
                        either(matchesList().item("ExchangeSourceOperator").item("ExchangeSinkOperator"))
                            // If the coordinating node and data node are *not* the same node we get this
                            .or(
                                matchesList().item("ExchangeSourceOperator")
                                    .item("TopNOperator")
                                    .item("ProjectOperator")
                                    .item("ExchangeSinkOperator")
                            )
                    );
                    case "final" -> assertMap(
                        sig,
                        matchesList().item("ExchangeSourceOperator").item("TopNOperator").item("ProjectOperator").item("OutputOperator")
                    );
                    default -> throw new IllegalArgumentException("can't match " + description);
                }
            }
        } finally {
            setTruncationWindowMax(null);
        }
    }

    public void testForceSleepsProfile() throws IOException {
        assumeTrue("requires pragmas", Build.current().isSnapshot());

        Request createIndex = new Request("PUT", testIndexName());
        createIndex.setJsonEntity("""
            {
              "settings": {
                "index": {
                  "number_of_shards": 1
                }
              }
            }""");
        Response response = client().performRequest(createIndex);
        assertThat(
            entityToMap(response.getEntity(), XContentType.JSON),
            matchesMap().entry("shards_acknowledged", true).entry("index", testIndexName()).entry("acknowledged", true)
        );

        int groupCount = 300;
        for (int group1 = 0; group1 < groupCount; group1++) {
            StringBuilder b = new StringBuilder();
            for (int group2 = 0; group2 < groupCount; group2++) {
                b.append(String.format(Locale.ROOT, """
                    {"create":{"_index":"%s"}}
                    {"@timestamp":"2020-12-12","value":1,"group1":%d,"group2":%d}
                    """, testIndexName(), group1, group2));
            }
            Request bulk = new Request("POST", "/_bulk");
            bulk.addParameter("refresh", "true");
            bulk.addParameter("filter_path", "errors");
            bulk.setJsonEntity(b.toString());
            response = client().performRequest(bulk);
            Assert.assertEquals("{\"errors\":false}", EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));
        }

        RequestObjectBuilder builder = requestObjectBuilder().query(
            fromIndex() + " | STATS AVG(value), MAX(value), MIN(value) BY group1, group2 | SORT group1, group2 ASC | LIMIT 10"
        );
        // Lock to shard level partitioning, so we get consistent profile output
        builder.pragmas(
            Settings.builder()
                .put("data_partitioning", "shard")
                .put("page_size", 10)
                .put("esql.agg.partitioning_count_threshold", 1_000_000)
                .build()
        );
        builder.profile(true);
        Map<String, Object> result = runEsql(builder);
        List<List<?>> expectedValues = new ArrayList<>();
        for (int group2 = 0; group2 < 10; group2++) {
            expectedValues.add(List.of(1.0, 1, 1, 0, group2));
        }
        assertResultMap(
            result,
            getResultMatcher(result).entry("profile", getProfileMatcher()),
            matchesList().item(matchesMap().entry("name", "AVG(value)").entry("type", "double"))
                .item(matchesMap().entry("name", "MAX(value)").entry("type", "long"))
                .item(matchesMap().entry("name", "MIN(value)").entry("type", "long"))
                .item(matchesMap().entry("name", "group1").entry("type", "long"))
                .item(matchesMap().entry("name", "group2").entry("type", "long")),
            equalTo(expectedValues)
        );

        @SuppressWarnings("unchecked")
        List<Map<String, Object>> profiles = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers");

        for (Map<String, Object> p : profiles) {
            fixTypesOnProfile(p);
            assertMap(p, commonProfile());
            Map<?, ?> sleeps = (Map<?, ?>) p.get("sleeps");
            String description = p.get("description").toString();
            switch (description) {
                case "data" -> {
                    /*
                     * We force a page size of 10 so there are likely to be sleeps with the
                     * outbound buffer full. "Driver iterations" sleeps *may* happen if the
                     * buffer doesn't fill up fast enough.
                     */
                    assertMap(
                        sleeps,
                        matchesMap().entry("counts", matchesMap().entry("exchange full", greaterThanOrEqualTo(0)).extraOk()).extraOk()
                    );
                    assertSleeps(sleeps, sleepMatcher(either(equalTo("exchange full")).or(equalTo("driver iterations"))));
                }
                case "node_reduce" -> {
                    /*
                     * There will always be sleeps on the reduce drivers because they won't
                     * have results ready. "Driver iterations" sleeps *may* happen if the
                     * buffer doesn't fill up fast enough.
                     */
                    Map<?, ?> counts = (Map<?, ?>) sleeps.get("counts");
                    assertThat(counts, either(hasKey((Object) "exchange empty")).or(hasKey("exchange empty OR exchange full")));
                    assertSleeps(
                        sleeps,
                        sleepMatcher(
                            either(equalTo("exchange empty")).or(equalTo("exchange full"))
                                .or(equalTo("exchange empty OR exchange full"))
                                .or(equalTo("driver iterations"))
                        )
                    );
                }
                case "final" -> {
                    /*
                     * There will always be sleeps on the reduce drivers because they won't
                     * have results ready. "Driver iterations" sleeps *may* happen if the
                     * buffer doesn't fill up fast enough.
                     */
                    assertMap(
                        sleeps,
                        matchesMap().entry("counts", matchesMap().entry("exchange empty", greaterThan(0)).extraOk()).extraOk()
                    );
                    assertSleeps(sleeps, sleepMatcher(either(equalTo("exchange empty")).or(equalTo("driver iterations"))));
                }
                default -> throw new IllegalArgumentException("unknown task: " + description);
            }
        }
    }

    private MapMatcher sleepMatcher(Object reason) {
        return matchesMap().entry("reason", reason)
            .entry("sleep_millis", greaterThan(0L))
            .entry("thread_name", containsString("[esql_worker]"))
            .entry("wake_millis", greaterThan(0L));
    }

    private void assertSleeps(Map<?, ?> sleeps, MapMatcher sleepMatcher) {
        List<?> first = (List<?>) sleeps.get("first");
        for (Object s : first) {
            assertMap((Map<?, ?>) s, sleepMatcher);
        }
        List<?> last = (List<?>) sleeps.get("last");
        for (Object s : last) {
            assertMap((Map<?, ?>) s, sleepMatcher);
        }
    }

    public void testSuggestedCast() throws IOException {
        doTestSuggestedCast(
            "FROM index-%s,index-%s | LIMIT 100 | KEEP my_field",
            "FROM index-%s,index-%s | LIMIT 100 | EVAL my_field = my_field::%s"
        );
    }

    public void testSubquerySuggestedCast() throws IOException {
        assumeTrue("subqueries in from command", EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND.isEnabled());
        assumeTrue(
            "union types conflict resolution",
            EsqlCapabilities.Cap.SUBQUERY_IN_FROM_COMMAND_UNION_TYPES_CONFLICT_RESOLUTION.isEnabled()
        );
        doTestSuggestedCast(
            "FROM (FROM index-%s), (FROM index-%s) | LIMIT 100 | KEEP my_field",
            "FROM (FROM index-%s), (FROM index-%s) | LIMIT 100 | EVAL my_field = my_field::%s"
        );
    }

    /**
     * Shared implementation for suggested-cast tests. Creates one index per data type, iterates over
     * all type pairs using the given query format strings, and asserts the response contains the
     * correct {@code original_types} and {@code suggested_cast} metadata.
     *
     * @param queryFormat       format string with 2 string args: type1, type2
     * @param castedQueryFormat format string with 3 string args: type1, type2, castType
     */
    private void doTestSuggestedCast(String queryFormat, String castedQueryFormat) throws IOException {
        // TODO: Figure out how best to make sure we don't leave out new types
        Map<DataType, String> typesAndValues = new HashMap<>(
            Map.ofEntries(
                Map.entry(DataType.BOOLEAN, "\"true\""),
                Map.entry(DataType.LONG, "-1234567890234567"),
                Map.entry(DataType.INTEGER, "123"),
                Map.entry(DataType.UNSIGNED_LONG, "1234567890234567"),
                Map.entry(DataType.DOUBLE, "12.4"),
                Map.entry(DataType.KEYWORD, "\"keyword\""),
                Map.entry(DataType.TEXT, "\"some text\""),
                Map.entry(DataType.DATE_NANOS, "\"2015-01-01T12:10:30.123456789Z\""),
                Map.entry(DataType.DATETIME, "\"2015-01-01T12:10:30Z\""),
                Map.entry(DataType.IP, "\"192.168.30.1\""),
                Map.entry(DataType.VERSION, "\"8.19.0\""),
                Map.entry(DataType.GEO_POINT, "[-71.34, 41.12]"),
                Map.entry(DataType.GEO_SHAPE, """
                    {
                      "type": "Point",
                      "coordinates": [-77.03653, 38.897676]
                    }
                    """)
            )
        );
        if (EsqlCapabilities.Cap.FLATTENED_DATATYPE.isEnabled()) {
            typesAndValues.put(DataType.FLATTENED, """
                {
                  "foo": "a",
                  "o": {
                    "bar": "b"
                  }
                }
                """);
        }
        if (EsqlCapabilities.Cap.AGGREGATE_METRIC_DOUBLE_V0.isEnabled()) {
            typesAndValues.put(DataType.AGGREGATE_METRIC_DOUBLE, """
                {
                  "max": 14983.1
                }
                """);
        }
        Set<DataType> shouldBeSupported = Stream.of(DataType.values())
            .filter(DataType::isRepresentableInOutput)
            .collect(Collectors.toSet());
        shouldBeSupported.remove(DataType.CARTESIAN_POINT);
        shouldBeSupported.remove(DataType.CARTESIAN_SHAPE);
        shouldBeSupported.remove(DataType.GEOHASH);
        shouldBeSupported.remove(DataType.GEOTILE);
        shouldBeSupported.remove(DataType.GEOHEX);
        shouldBeSupported.remove(DataType.NULL);
        // These response types require metadata, time-series mappings, or unsupported fields rather than ordinary mapped fields.
        shouldBeSupported.remove(DataType.SOURCE);
        shouldBeSupported.remove(DataType.UNSUPPORTED);
        shouldBeSupported.removeIf(type -> type.isCounter());
        shouldBeSupported.remove(DataType.TSID_DATA_TYPE);
        shouldBeSupported.remove(DataType.TIME_SERIES_METADATA_DATA_TYPE);
        shouldBeSupported.remove(DataType.DENSE_VECTOR);
        shouldBeSupported.remove(DataType.EXPONENTIAL_HISTOGRAM); // TODO(b/133393): add support when blockloader is implemented
        shouldBeSupported.remove(DataType.DATE_RANGE);
        shouldBeSupported.remove(DataType.DOUBLE_RANGE);
        shouldBeSupported.remove(DataType.TDIGEST);
        shouldBeSupported.remove(DataType.HISTOGRAM);
        if (EsqlCapabilities.Cap.FLATTENED_DATATYPE.isEnabled() == false) {
            shouldBeSupported.remove(DataType.FLATTENED);
        }
        if (EsqlCapabilities.Cap.AGGREGATE_METRIC_DOUBLE_V0.isEnabled() == false) {
            shouldBeSupported.remove(DataType.AGGREGATE_METRIC_DOUBLE);
        }
        for (DataType type : shouldBeSupported) {
            assertTrue(type.typeName(), typesAndValues.containsKey(type));
        }
        assertThat(typesAndValues.size(), equalTo(shouldBeSupported.size()));

        for (DataType type : typesAndValues.keySet()) {
            String additionalProperties = "";
            if (type == DataType.AGGREGATE_METRIC_DOUBLE) {
                additionalProperties += """
                        ,
                        "metrics": ["max"]
                    """;
            }
            createIndex("index-" + type.esType(), null, String.format(Locale.ROOT, """
                 "properties": {
                   "my_field": {
                     "type": "%s" %s
                   }
                 }
                """, type.esType(), additionalProperties));
            Request doc = new Request("PUT", "index-" + type.esType() + "/_doc/1");
            doc.setJsonEntity("{\"my_field\": " + typesAndValues.get(type) + "}");
            client().performRequest(doc);
        }

        List<DataType> listOfTypes = new ArrayList<>(typesAndValues.keySet());
        listOfTypes.sort(Comparator.comparing(DataType::typeName));

        for (int i = 0; i < listOfTypes.size(); i++) {
            for (int j = i + 1; j < listOfTypes.size(); j++) {
                String fromClause = String.format(Locale.ROOT, queryFormat, listOfTypes.get(i).esType(), listOfTypes.get(j).esType());
                String query = String.format(Locale.ROOT, """
                    {
                        "query": "%s"
                    }
                    """, fromClause);
                Request request = new Request("POST", "/_query");
                request.setJsonEntity(query);
                Response resp = client().performRequest(request);
                Map<String, Object> results = entityAsMap(resp);
                List<?> columns = (List<?>) results.get("columns");
                DataType suggestedCast = DataType.suggestedCast(Set.of(listOfTypes.get(i), listOfTypes.get(j)));
                if (isMillisOrNanos(listOfTypes.get(i)) && isMillisOrNanos(listOfTypes.get(j))) {
                    // datetime and date_nanos are casted to date_nanos implicitly
                    assertThat(columns, equalTo(List.of(Map.ofEntries(Map.entry("name", "my_field"), Map.entry("type", "date_nanos")))));
                } else {
                    assertThat(
                        columns,
                        equalTo(
                            List.of(
                                Map.ofEntries(
                                    Map.entry("name", "my_field"),
                                    Map.entry("type", "unsupported"),
                                    Map.entry("original_types", List.of(listOfTypes.get(i).typeName(), listOfTypes.get(j).typeName())),
                                    Map.entry("suggested_cast", suggestedCast.typeName())
                                )
                            )
                        )
                    );
                }

                String castedFromClause = String.format(
                    Locale.ROOT,
                    castedQueryFormat,
                    listOfTypes.get(i).esType(),
                    listOfTypes.get(j).esType(),
                    suggestedCast == DataType.KEYWORD ? "STRING" : suggestedCast.nameUpper()
                );
                String castedQuery = String.format(Locale.ROOT, """
                    {
                        "query": "%s"
                    }
                    """, castedFromClause);
                Request castedRequest = new Request("POST", "/_query");
                castedRequest.setJsonEntity(castedQuery);
                Response castedResponse = client().performRequest(castedRequest);
                Map<String, Object> castedResults = entityAsMap(castedResponse);
                List<?> castedColumns = (List<?>) castedResults.get("columns");
                assertThat(
                    castedColumns,
                    equalTo(List.of(Map.ofEntries(Map.entry("name", "my_field"), Map.entry("type", suggestedCast.typeName()))))
                );
            }
        }
        for (DataType type : typesAndValues.keySet()) {
            deleteIndex("index-" + type.esType());
        }
    }

    public void testDateMathIndexPattern() throws IOException {
        ZonedDateTime now = ZonedDateTime.now(ZoneOffset.UTC);

        String[] indices = {
            "test-index-" + DateTimeFormatter.ofPattern("yyyy", Locale.ROOT).format(now),
            "test-index-" + DateTimeFormatter.ofPattern("yyyy", Locale.ROOT).format(now.minusYears(1)),
            "test-index-" + DateTimeFormatter.ofPattern("yyyy", Locale.ROOT).format(now.minusYears(2)) };

        int idx = 0;
        for (String index : indices) {
            createIndex(index);
            for (int i = 0; i < 10; i++) {
                Request request = new Request("POST", "/" + index + "/_doc/");
                request.addParameter("refresh", "true");
                request.setJsonEntity("{\"f\":" + idx++ + "}");
                assertOK(client().performRequest(request));
            }
        }

        String query = """
            {
                "query": "from <test-index-{now/d{yyyy}}> | sort f asc | limit 1 | keep f"
            }
            """;
        Request request = new Request("POST", "/_query");
        request.setJsonEntity(query);
        Response resp = client().performRequest(request);
        Map<String, Object> results = entityAsMap(resp);
        List<?> values = (List<?>) results.get("values");
        assertThat(values.size(), is(1));
        List<?> row = (List<?>) values.get(0);
        assertThat(row.get(0), is(0));

        query = """
            {
                "query": "from <test-index-{now/d-1y{yyyy}}> | sort f asc | limit 1 | keep f"
            }
            """;
        request = new Request("POST", "/_query");
        request.setJsonEntity(query);
        resp = client().performRequest(request);
        results = entityAsMap(resp);
        values = (List<?>) results.get("values");
        assertThat(values.size(), is(1));
        row = (List<?>) values.get(0);
        assertThat(row.get(0), is(10));

        for (String index : indices) {
            assertThat(deleteIndex(index).isAcknowledged(), is(true)); // clean up
        }
    }

    public void testDateMathInJoin() throws IOException {
        ZonedDateTime now = ZonedDateTime.now(ZoneOffset.UTC);

        createIndex("idx", Settings.EMPTY, """
            {
                "properties": {
                    "key": {
                        "type": "keyword"
                    }
                }
            }
            """);

        Request request = new Request("POST", "/idx/_doc/");
        request.addParameter("refresh", "true");
        request.setJsonEntity("{\"key\":\"foo\"}");
        assertOK(client().performRequest(request));

        String[] lookupIndices = {
            "lookup-index-" + DateTimeFormatter.ofPattern("yyyy", Locale.ROOT).format(now),
            "lookup-index-" + DateTimeFormatter.ofPattern("yyyy", Locale.ROOT).format(now.minusYears(1)) };

        for (String index : lookupIndices) {
            createIndex(index, Settings.builder().put("mode", "lookup").build(), """
                {
                    "properties": {
                        "key": {
                            "type": "keyword"
                        }
                    }
                }
                """);
            request = new Request("POST", "/" + index + "/_doc/");
            request.addParameter("refresh", "true");
            request.setJsonEntity("{\"key\":\"foo\", \"value\": \"" + index + "\"}");
            assertOK(client().performRequest(request));
        }

        String[] queries = {
            "from idx | lookup join <lookup-index-{now/d{yyyy}}> on key | limit 1",
            "from idx | lookup join <lookup-index-{now/d-1y{yyyy}}> on key | limit 1" };
        for (int i = 0; i < queries.length; i++) {
            String queryPayload = "{\"query\": \"" + queries[i] + "\"}";
            request = new Request("POST", "/_query");
            request.setJsonEntity(queryPayload);
            Response resp = client().performRequest(request);
            Map<String, Object> results = entityAsMap(resp);
            List<?> values = (List<?>) results.get("values");
            assertThat(values.size(), is(1));
            List<?> row = (List<?>) values.get(0);
            assertThat(row.get(1), is(lookupIndices[i]));
        }

        assertThat(deleteIndex("idx").isAcknowledged(), is(true)); // clean up
        for (String index : lookupIndices) {
            assertThat(deleteIndex(index).isAcknowledged(), is(true)); // clean up
        }
    }

    /**
     * Runs enough aggs that we don't reuse column block loaders and
     * asserts that we don't.
     */
    public void testAggManyFieldsNoReuse() throws IOException {
        testAggManyFields(PlannerSettings.REUSE_COLUMN_LOADERS_THRESHOLD.get(Settings.EMPTY) + 1, greaterThan(1));
    }

    /**
     * Runs just less than enough aggs that we still reuse column
     * block loaders and asserts that we don't.
     */
    public void testAggManyFieldsReuse() throws IOException {
        testAggManyFields(PlannerSettings.REUSE_COLUMN_LOADERS_THRESHOLD.get(Settings.EMPTY), equalTo(1));
    }

    private void testAggManyFields(int fieldCount, Matcher<Integer> readerMatcher) throws IOException {
        initMany(fieldCount);

        StringBuilder query = new StringBuilder(fromIndex()).append(" | STATS ");
        for (int f = 0; f < fieldCount; f++) {
            if (f != 0) {
                query.append(", ");
            }
            query.append(String.format(Locale.ROOT, "AVG(f%03d)", f));
        }
        RequestObjectBuilder builder = requestObjectBuilder().query(query.toString());
        builder.profile(true);
        // Lock to shard level partitioning, so we get consistent profile output
        builder.pragmas(Settings.builder().put("data_partitioning", "shard").build());
        builder.pragmasOk();
        Map<String, Object> result = runEsql(builder);
        ListMatcher schemaMatcha = matchesList();
        ListMatcher resultMatcher = matchesList();
        for (int f = 0; f < fieldCount; f++) {
            schemaMatcha = schemaMatcha.item(Map.of("name", String.format(Locale.ROOT, "AVG(f%03d)", f), "type", "double"));
            resultMatcher = resultMatcher.item(499.5);
        }
        assertResultMap(
            result,
            getResultMatcher(result).entry("profile", getProfileMatcher()),
            schemaMatcha,
            matchesList().item(resultMatcher)
        );

        Map<String, Object> reader = findSingleReaderProfile("data", result);
        MapMatcher readersBuiltMatcher = matchesMap();
        for (int f = 0; f < fieldCount; f++) {
            readersBuiltMatcher = readersBuiltMatcher.entry(
                String.format(Locale.ROOT, "f%03d:column_at_a_time:LongsFromDocValues.Singleton", f),
                readerMatcher
            );
        }
        assertMap(reader, matchesMap().extraOk().entry("status", matchesMap().extraOk().entry("readers_built", readersBuiltMatcher)));
    }

    /**
     * Fetches enough fields that we don't reuse column block loaders and
     * asserts that we don't.
     */
    public void testLoadManyFieldsNoReuse() throws IOException {
        // + 2 because one field is loaded for the top n - then we need one more than the setting
        testLoadManyFields(PlannerSettings.REUSE_COLUMN_LOADERS_THRESHOLD.get(Settings.EMPTY) + 2, greaterThan(1));
    }

    /**
     * Fetches just less than enough fields that we still reuse column
     * block loaders and asserts that we don't.
     */
    public void testLoadManyFieldsReuse() throws IOException {
        // One field is loaded by the top n - then we need
        testLoadManyFields(PlannerSettings.REUSE_COLUMN_LOADERS_THRESHOLD.get(Settings.EMPTY) + 1, greaterThanOrEqualTo(1));
        // TODO if we emitted the docs in doc order, collected, then re-sorted - *then* we would always reuse the loaders
    }

    private void testLoadManyFields(int fieldCount, Matcher<Integer> readerMatcher) throws IOException {
        assumeTrue("asserts based on later materialization plan", EsqlCapabilities.Cap.ENABLE_REDUCE_NODE_LATE_MATERIALIZATION.isEnabled());
        initMany(fieldCount);

        int limit = 10;
        int pageSize = 2;
        RequestObjectBuilder builder = requestObjectBuilder().query(fromIndex() + " | SORT f000 ASC | LIMIT " + limit);
        builder.profile(true);
        // Lock to shard level partitioning, so we get consistent profile output
        builder.pragmas(
            Settings.builder().put(QueryPragmas.DATA_PARTITIONING.getKey(), "shard").put(QueryPragmas.PAGE_SIZE.getKey(), pageSize).build()
        );
        builder.pragmasOk();
        Map<String, Object> result = runEsql(builder);
        ListMatcher schemaMatcha = matchesList();
        for (int f = 0; f < fieldCount; f++) {
            schemaMatcha = schemaMatcha.item(Map.of("name", String.format(Locale.ROOT, "f%03d", f), "type", "long"));
        }
        ListMatcher finalResultMatcher = matchesList();
        for (int i = 0; i < limit; i++) {
            ListMatcher resultMatcher = matchesList();
            for (int f = 0; f < fieldCount; f++) {
                resultMatcher = resultMatcher.item(0);
            }
            finalResultMatcher = finalResultMatcher.item(resultMatcher);
        }
        assertResultMap(result, getResultMatcher(result).entry("profile", getProfileMatcher()), schemaMatcha, finalResultMatcher);

        Map<String, Object> reader = findSingleReaderProfile("node_reduce", result);
        MapMatcher readersBuiltMatcher = matchesMap();
        for (int f = 1; f < fieldCount; f++) { // <--- starts at 1 because we load 0 on the data node
            readersBuiltMatcher = readersBuiltMatcher.entry(
                String.format(Locale.ROOT, "f%03d:column_at_a_time:LongsFromDocValues.Singleton", f),
                readerMatcher
            );
        }
        assertMap(reader, matchesMap().extraOk().entry("status", matchesMap().extraOk().entry("readers_built", readersBuiltMatcher)));
    }

    private void initMany(int fieldCount) throws IOException {
        Request createIndex = new Request("PUT", testIndexName());
        createIndex.setJsonEntity("""
            {
              "settings": {
                "index": {
                  "number_of_shards": 1
                }
              }
            }""");
        Response response = client().performRequest(createIndex);
        assertThat(
            entityToMap(response.getEntity(), XContentType.JSON),
            matchesMap().entry("shards_acknowledged", true).entry("index", testIndexName()).entry("acknowledged", true)
        );

        StringBuilder b = new StringBuilder();
        for (int round = 0; round < 10; round++) {
            for (int i = 0; i < 1000; i++) {
                b.append(String.format(Locale.ROOT, """
                    {"create":{"_index":"%s"}}
                    {""", testIndexName()));
                for (int f = 0; f < fieldCount; f++) {
                    if (f != 0) {
                        b.append(", ");
                    }
                    b.append(String.format(Locale.ROOT, "\"f%03d\": %s", f, i));
                }
                b.append("}\n");
            }
            Request bulk = new Request("POST", "/_bulk");
            bulk.addParameter("refresh", "true");
            bulk.addParameter("filter_path", "errors");
            bulk.setJsonEntity(b.toString());
            response = client().performRequest(bulk);
            Assert.assertEquals("{\"errors\":false}", EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));
        }

        Request forceMerge = new Request("POST", '/' + testIndexName() + "/_forcemerge");
        forceMerge.addParameter("max_num_segments", String.valueOf(1));
        assertOK(client().performRequest(forceMerge));
    }

    static MapMatcher commonProfile() {
        return matchesMap() //
            .entry("description", any(String.class))
            .entry("cluster_name", any(String.class))
            .entry("node_name", any(String.class))
            .entry("kind", any(String.class))
            .entry("start_millis", greaterThan(0L))
            .entry("stop_millis", greaterThan(0L))
            .entry("iterations", greaterThan(0L))
            // Thread CPU time can read 0 for a short driver where it ticks coarsely, like on Windows.
            .entry("cpu_nanos", greaterThanOrEqualTo(0L))
            .entry("driver_nanos", greaterThan(0L))
            .entry("took_nanos", greaterThan(0L))
            .entry("operators", instanceOf(List.class))
            .entry("sleeps", matchesMap().extraOk())
            .entry("documents_found", greaterThanOrEqualTo(0))
            .entry("values_loaded", greaterThanOrEqualTo(0))
            .entry("rows_emitted", greaterThanOrEqualTo(0L))
            .entry("bytes_read", greaterThanOrEqualTo(0L))
            .entry("read_nanos", greaterThanOrEqualTo(0L))
            .entry("read_cpu_nanos", greaterThanOrEqualTo(0L))
            // The labels of a driver of a FORK or UNION (branch) or of a query that runs in several phases (phase, phase_kind)
            .extraOk();
    }

    public void testProfileConditionalBlockLoader() throws IOException {
        createIndex(testIndexName(), Settings.builder().put("index.number_of_shards", "1").build(), """
            {
              "properties": {
                "message": {
                  "type": "text",
                  "fields": {
                    "keyword": {
                      "type": "keyword",
                      "ignore_above": 256
                    }
                  }
                }
              }
            }
            """);

        Request bulk = new Request("POST", testIndexName() + "/_bulk");
        bulk.addParameter("refresh", "true");
        bulk.addParameter("filter_path", "errors");
        bulk.setJsonEntity(String.format(Locale.ROOT, """
            {"index": {}}
            {"message": "words words words"}
            {"index": {}}
            {"message": "%s"}
            """, "words ".repeat(256)));

        Response response = client().performRequest(bulk);
        assertEquals("{\"errors\":false}", EntityUtils.toString(response.getEntity(), StandardCharsets.UTF_8));

        RequestObjectBuilder builder = requestObjectBuilder().query(fromIndex() + " | KEEP message | SORT message ASC | LIMIT 2");
        builder.profile(true);
        // Lock to shard level partitioning, so we get consistent profile output
        builder.pragmas(
            Settings.builder().put(QueryPragmas.DATA_PARTITIONING.getKey(), "shard").put(QueryPragmas.PAGE_SIZE.getKey(), 1000).build()
        );
        builder.pragmasOk();
        Map<String, Object> result = runEsql(builder);
        ListMatcher schemaMatcha = matchesList();
        schemaMatcha = schemaMatcha.item(Map.of("name", "message", "type", "text"));
        ListMatcher rowsMatcher = matchesList();
        rowsMatcher = rowsMatcher.item(List.of("words words words"));
        rowsMatcher = rowsMatcher.item(Arrays.asList("words ".repeat(256)));
        assertResultMap(result, getResultMatcher(result).entry("profile", getProfileMatcher()), schemaMatcha, rowsMatcher);

        Map<String, Object> reader = findSingleReaderProfile("data", result);
        MapMatcher readersBuiltMatcher = matchesMap();
        readersBuiltMatcher = readersBuiltMatcher.entry("message:column_at_a_time:null", greaterThanOrEqualTo(1));
        readersBuiltMatcher = readersBuiltMatcher.entry(
            "stored_fields[requires_source:true, fields:0, sequential: false]",
            greaterThanOrEqualTo(1)
        );
        readersBuiltMatcher = readersBuiltMatcher.entry(
            "message:row_stride:[Delegating[to=message.keyword, impl=BytesRefsFromOrds.RowStride]/BlockSourceReader.Bytes]",
            greaterThanOrEqualTo(1)
        );
        assertMap(reader, matchesMap().extraOk().entry("status", matchesMap().extraOk().entry("readers_built", readersBuiltMatcher)));
    }

    public void testConditionalBlockLoaderSwitchesStrategyAcrossSegments() throws IOException {
        assumeTrue(
            "requires fixed ValuesReader state after conditional block loaders switch strategies across segments",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.FIX_VALUES_READER_STALE_ROW_STRIDE_READER.capabilityName()))
        );
        createIndex(testIndexName(), Settings.builder().put("index.number_of_shards", "1").build(), """
            {
              "properties": {
                "sort": {
                  "type": "integer"
                },
                "message": {
                  "type": "text",
                  "fields": {
                    "keyword": {
                      "type": "keyword",
                      "ignore_above": 256
                    }
                  }
                }
              }
            }
            """);

        CheckedConsumer<Map.Entry<Integer, String>, IOException> indexMessageDoc = doc -> {
            Request request = new Request("POST", testIndexName() + "/_doc");
            request.addParameter("refresh", "true");
            request.setJsonEntity(String.format(Locale.ROOT, "{\"sort\": %d, \"message\": \"%s\"}", doc.getKey(), doc.getValue()));
            Response response = client().performRequest(request);
            assertThat(response.getStatusLine().getStatusCode(), oneOf(200, 201));
        };

        String longMessage = "words ".repeat(256);
        String shortMessage = "words words words";
        indexMessageDoc.accept(Map.entry(0, longMessage));
        indexMessageDoc.accept(Map.entry(1, shortMessage));

        Map<String, Object> result = runEsql(
            requestObjectBuilder().query(fromIndex() + " | SORT sort ASC | KEEP message")
                .profile(true)
                .pragmas(
                    Settings.builder()
                        .put(QueryPragmas.DATA_PARTITIONING.getKey(), "shard")
                        .put(QueryPragmas.PAGE_SIZE.getKey(), 1000)
                        .build()
                )
                .pragmasOk()
        );

        ListMatcher schemaMatcher = matchesList().item(Map.of("name", "message", "type", "text"));
        ListMatcher rowsMatcher = matchesList().item(List.of(longMessage)).item(List.of(shortMessage));
        assertResultMap(result, getResultMatcher(result).entry("profile", getProfileMatcher()), schemaMatcher, rowsMatcher);

        Map<String, Object> reader = findSingleReaderProfile("node_reduce", result);
        @SuppressWarnings("unchecked")
        Map<String, Integer> readersBuilt = (Map<String, Integer>) ((Map<String, Object>) reader.get("status")).get("readers_built");
        assertThat(readersBuilt, hasKey("message:column_at_a_time:Delegating[to=message.keyword, impl=BytesRefsFromOrds.Singleton]"));
        assertThat(readersBuilt, hasKey(allOf(startsWith("message:row_stride:["), endsWith("/BlockSourceReader.Bytes]"))));
    }

    public void testAutoPartitioning() throws IOException {
        indexTimestampData(1);
        assumeTrue("require pragmas", Build.current().isSnapshot());
        {
            RequestObjectBuilder builder = requestObjectBuilder().query(fromIndex() + " | STATS AVG(value)");
            builder.profile(true);
            builder.pragmas(
                Settings.builder().put("data_partitioning", "auto").put("esql.docs_threshold_auto_partitioning", 1000_000).build()
            );
            Map<String, Object> result = runEsql(builder);
            assertResultMap(
                result,
                getResultMatcher(result).entry("profile", getProfileMatcher()),
                matchesList().item(matchesMap().entry("name", "AVG(value)").entry("type", "double")),
                equalTo(List.of(List.of(499.5d)))
            );
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> profiles = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers");
            for (Map<String, Object> p : profiles) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> operators = (List<Map<String, Object>>) p.get("operators");
                for (Map<String, Object> o : operators) {
                    String name = signature(o);
                    if (name.equals("LuceneSourceOperator")) {
                        MapMatcher status = matchesMap().entry("total_slices", equalTo(1))
                            .entry("partitioning_strategies", matchesMap().entry("rest-esql-test:0", "SHARD"))
                            .extraOk();
                        assertMap(o, matchesMap().entry("operator", startsWith(name)).entry("status", status).extraOk());
                    }
                }
            }
        }
        {
            RequestObjectBuilder builder = requestObjectBuilder().query(fromIndex() + " | STATS AVG(value)");
            builder.profile(true);
            builder.pragmas(Settings.builder().put("data_partitioning", "auto").put("esql.docs_threshold_auto_partitioning", 20).build());
            Map<String, Object> result = runEsql(builder);
            assertResultMap(
                result,
                getResultMatcher(result).entry("profile", getProfileMatcher()),
                matchesList().item(matchesMap().entry("name", "AVG(value)").entry("type", "double")),
                equalTo(List.of(List.of(499.5d)))
            );
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> profiles = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers");
            for (Map<String, Object> p : profiles) {
                @SuppressWarnings("unchecked")
                List<Map<String, Object>> operators = (List<Map<String, Object>>) p.get("operators");
                for (Map<String, Object> o : operators) {
                    String name = signature(o);
                    if (name.equals("LuceneSourceOperator")) {
                        // AUTO routes to DOC (docs_threshold_auto_partitioning=20 is below this
                        // index's 1000 docs), but the DOC partitioner caps slices at
                        // totalDocs / MIN_DOCS_PER_SLICE (50_000), so this 1000-doc index —
                        // even when Lucene flushed multiple segments — must stay on a single
                        // slice rather than opening one bin per segment.
                        MapMatcher status = matchesMap().entry("total_slices", equalTo(1))
                            .entry("partitioning_strategies", matchesMap().entry("rest-esql-test:0", "DOC"))
                            .extraOk();
                        assertMap(o, matchesMap().entry("operator", startsWith(name)).entry("status", status).extraOk());
                    }
                }
            }
        }
    }

    /** A point range matching enough docs in one segment is {@code DOC}, so several drivers read it; fewer stays {@code SEGMENT}. */
    public void testAutoPartitioningPointRange() throws IOException {
        indexTimestampData(1);
        assumeTrue("require pragmas", Build.current().isSnapshot());
        String query = fromIndex() + " | WHERE value >= 100 AND value < 900 | STATS AVG(value)";
        // 800 matches against a bar of about 100 docs.
        Map<String, Object> result = runWithLuceneSourceProfile(query, 10);
        assertResultMap(
            result,
            getResultMatcher(result).entry("profile", getProfileMatcher()),
            matchesList().item(matchesMap().entry("name", "AVG(value)").entry("type", "double")),
            equalTo(List.of(List.of(499.5d)))
        );
        assertLuceneSourceStrategy(result, "DOC");
        // A bar of about 2,000 docs, more than the index has.
        assertLuceneSourceStrategy(runWithLuceneSourceProfile(query, 200), "SEGMENT");
    }

    /** A wildcard next to a point range does not stop the range from taking {@code DOC}: only the range is counted. */
    public void testAutoPartitioningPointRangeWithWildcard() throws IOException {
        indexTimestampData(1);
        assumeTrue("require pragmas", Build.current().isSnapshot());
        String query = fromIndex() + " | WHERE value >= 100 AND value < 900 AND test.keyword LIKE \"value*\" | STATS AVG(value)";
        assertLuceneSourceStrategy(runWithLuceneSourceProfile(query, 10), "DOC");
        // The same query with a bar above the index.
        assertLuceneSourceStrategy(runWithLuceneSourceProfile(query, 200), "SEGMENT");
        // The wildcard alone has no point clause to say where the matches are.
        String wildcardOnly = fromIndex() + " | WHERE test.keyword LIKE \"value*\" | STATS AVG(value)";
        assertLuceneSourceStrategy(runWithLuceneSourceProfile(wildcardOnly, 10), "SEGMENT");
    }

    /**
     * Wide rows (many fields and {@code EVAL}s before the aggregation) keep {@code SEGMENT}, because {@code DOC} costs them
     * several times the CPU. The query setting {@code doc_partitioning_for_wide_rows} is off by default. When it is on,
     * wide rows take {@code DOC} whatever the match count.
     */
    public void testAutoPartitioningWideRowsOption() throws IOException {
        indexTimestampData(1);
        assumeTrue("require pragmas", Build.current().isSnapshot());
        int fields = 14; // about 50 estimated bytes each
        StringBuilder evals = new StringBuilder();
        StringBuilder aggs = new StringBuilder();
        for (int i = 0; i < fields; i++) {
            evals.append(i == 0 ? "" : ", ").append("k").append(i).append(" = TO_STRING(value + ").append(i).append(")");
            aggs.append(i == 0 ? "" : ", ").append("m").append(i).append(" = MIN(k").append(i).append(")");
        }
        // With a bar of about 100 docs the point range would take DOC, but wide rows keep SEGMENT unless opted in.
        String wide = fromIndex() + " | WHERE value >= 100 AND value < 900 | EVAL " + evals + " | STATS " + aggs;
        assertLuceneSourceStrategy(runWithLuceneSourceProfile(wide, 10), "SEGMENT");
        assertLuceneSourceStrategy(runWithLuceneSourceProfile("SET doc_partitioning_for_wide_rows = true; " + wide, 10), "DOC");
        // Narrow rows take DOC by the point range rule, with or without the option.
        String narrow = fromIndex() + " | WHERE value >= 100 AND value < 900 | STATS m = MIN(value)";
        assertLuceneSourceStrategy(runWithLuceneSourceProfile(narrow, 10), "DOC");
    }

    /**
     * A point range under {@code NOT} only removes docs from the scan, so it does not keep the scan on {@code SEGMENT}. The
     * negation comes from the request filter, where a detection rule puts its exception list.
     */
    public void testAutoPartitioningNegatedPointRange() throws IOException {
        indexTimestampData(1);
        assumeTrue("require pragmas", Build.current().isSnapshot());
        String query = fromIndex() + " | STATS AVG(value)";
        CheckedConsumer<XContentBuilder, IOException> notInRange = b -> {
            b.startObject("bool").startObject("must_not").startObject("range");
            b.startObject("value").field("gte", 100).field("lt", 900).endObject();
            b.endObject().endObject().endObject();
        };
        assertLuceneSourceStrategy(runWithLuceneSourceProfile(query, 10, notInRange), "DOC");
        // The same query with a cost threshold above the 1,000 docs of the index.
        assertLuceneSourceStrategy(runWithLuceneSourceProfile(query, 2000, notInRange), "SEGMENT");
    }

    private Map<String, Object> runWithLuceneSourceProfile(String query, int minDocsPerSlice) throws IOException {
        return runWithLuceneSourceProfile(query, minDocsPerSlice, null);
    }

    private Map<String, Object> runWithLuceneSourceProfile(
        String query,
        int minDocsPerSlice,
        CheckedConsumer<XContentBuilder, IOException> filter
    ) throws IOException {
        RequestObjectBuilder builder = requestObjectBuilder().query(query);
        if (filter != null) {
            builder.filter(filter);
        }
        builder.profile(true);
        builder.pragmas(
            Settings.builder()
                .put("data_partitioning", "auto")
                .put("esql.docs_threshold_auto_partitioning", 20)
                .put("min_docs_per_slice", minDocsPerSlice)
                .build()
        );
        return runEsql(builder);
    }

    private static void assertLuceneSourceStrategy(Map<String, Object> result, String expectedStrategy) {
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> profiles = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers");
        int sources = 0;
        for (Map<String, Object> p : profiles) {
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> operators = (List<Map<String, Object>>) p.get("operators");
            for (Map<String, Object> o : operators) {
                String name = signature(o);
                if (name.equals("LuceneSourceOperator")) {
                    sources++;
                    MapMatcher status = matchesMap().entry(
                        "partitioning_strategies",
                        matchesMap().entry("rest-esql-test:0", expectedStrategy)
                    ).extraOk();
                    assertMap(o, matchesMap().entry("operator", startsWith(name)).entry("status", status).extraOk());
                }
            }
        }
        assertThat("query should read with a LuceneSourceOperator", sources, greaterThan(0));
    }

    /**
     * {@code LOAD_ALL} and {@code LOAD} read {@code _source} for the fields that are not mapped, and the profile counts what they read.
     * A {@code KEEP} with a wildcard makes {@code LOAD_ALL} build the {@code _unmapped_fields} column, which reads the whole
     * {@code _source} of each document, while naming the field reads just that field, so the first reads far more. The counters
     * must not stay at zero if the column stops being backed by {@code _source}.
     */
    public void testSourceLoadCountersForUnmappedFields() throws IOException {
        String index = "source_load_counters";
        int docs = 100;
        int fields = 100;
        Request create = new Request("PUT", index);
        create.setJsonEntity("""
            {
              "settings": { "index": { "number_of_shards": 1 } },
              "mappings": { "dynamic": false, "properties": { "mapped": { "type": "keyword" } } }
            }""");
        client().performRequest(create);
        try {
            StringBuilder bulk = new StringBuilder();
            for (int d = 0; d < docs; d++) {
                bulk.append("{\"create\":{\"_index\":\"").append(index).append("\"}}\n{\"mapped\":\"m").append(d).append('"');
                for (int f = 0; f < fields; f++) {
                    bulk.append(String.format(Locale.ROOT, ",\"u%03d\":\"value-%d-%03d\"", f, d, f));
                }
                bulk.append("}\n");
            }
            Request bulkRequest = new Request("POST", "/_bulk");
            bulkRequest.addParameter("refresh", "true");
            // _bulk answers 200 also when an item failed, so check the errors flag.
            bulkRequest.addParameter("filter_path", "errors");
            bulkRequest.setJsonEntity(bulk.toString());
            Response bulkResponse = client().performRequest(bulkRequest);
            assertEquals("{\"errors\":false}", EntityUtils.toString(bulkResponse.getEntity(), StandardCharsets.UTF_8));

            // Naming the field reads only that field. The wildcard reads the whole _source, though it matches the same field. A wildcard
            // that matches every unmapped field reads it once per document too. Each query must return every document, and the
            // _unmapped_fields column, where there is one, must hold the fields that the wildcard matches, so that the counters are
            // read for the fields that were materialized and not for a column that is empty.
            Set<String> allKeys = IntStream.range(0, fields)
                .mapToObj(f -> String.format(Locale.ROOT, "u%03d", f))
                .collect(Collectors.toSet());
            Map<String, Object> named = sourceReadProfile("load_all", index, "KEEP mapped, u099", docs, null);
            Map<String, Object> wildcard = sourceReadProfile("load_all", index, "KEEP mapped, u099*", docs, Set.of("u099"));
            Map<String, Object> allFields = sourceReadProfile("load_all", index, "KEEP mapped, u*", docs, allKeys);
            Map<String, Object> load = sourceReadProfile("load", index, "KEEP mapped, u099", docs, null);

            assertThat(sourceCounter(named, "source_docs_loaded"), equalTo((long) docs));
            assertThat(sourceCounter(named, "source_bytes_loaded"), greaterThan(0L));
            assertThat(sourceCounter(named, "source_field_reads"), equalTo((long) docs));
            assertThat(sourceCounter(wildcard, "source_docs_loaded"), equalTo((long) docs));
            // One read of _source per document, whatever the number of fields in it: it does not scale with them.
            assertThat(sourceCounter(wildcard, "source_field_reads"), equalTo((long) docs));
            assertThat(sourceCounter(allFields, "source_docs_loaded"), equalTo((long) docs));
            assertThat(sourceCounter(allFields, "source_field_reads"), equalTo((long) docs));
            assertThat(
                "the wildcard reads the whole _source, the named field only itself",
                sourceCounter(wildcard, "source_bytes_loaded"),
                greaterThan(10 * sourceCounter(named, "source_bytes_loaded"))
            );
            assertThat(sourceCounter(load, "source_docs_loaded"), equalTo((long) docs));
            assertThat(sourceCounter(load, "source_bytes_loaded"), greaterThan(0L));
            assertThat(sourceCounter(load, "source_field_reads"), equalTo((long) docs));
        } finally {
            client().performRequest(new Request("DELETE", index));
        }
    }

    /**
     * {@code DEDUP} compares a {@code _source} column by the bytes loaded for it, so documents whose JSON holds the same keys and values in
     * a different order are not duplicates. With stored {@code _source} the keys come back in the order they were indexed, and the
     * {@code _unmapped_fields} column of {@code LOAD_ALL} writes its keys in the order the fields are found in the document. This is a
     * documented limitation (see the {@code DEDUP} docs), not a goal: the test pins it so that a change of this behavior is deliberate.
     * It does not mean the behavior is desired. See https://github.com/elastic/elasticsearch/issues/167199.
     * <p>
     * This is a Java test and not a YAML one because the YAML runner does not keep the order of the keys of a document it indexes.
     */
    public void testDedupKeepsARowForEachKeyOrderOfSource() throws IOException {
        assumeTrue("DEDUP", EsqlCapabilities.Cap.DEDUP_COMMAND.isEnabled());
        String index = "dedup_key_order";
        Request create = new Request("PUT", index);
        create.setJsonEntity("""
            {
              "settings": { "index": { "number_of_shards": 1, "mapping.source.mode": "stored" } },
              "mappings": { "dynamic": false }
            }""");
        client().performRequest(create);
        try {
            // Three documents with the same object: two spell it with a first, one with b first. Nothing is mapped, so both the keys and
            // their order are only in _source.
            Request bulk = new Request("POST", "/_bulk");
            bulk.addParameter("refresh", "true");
            bulk.addParameter("filter_path", "errors");
            bulk.setJsonEntity(String.format(Locale.ROOT, """
                {"create":{"_index":"%1$s","_id":"1"}}
                {"a": 1, "b": 2}
                {"create":{"_index":"%1$s","_id":"2"}}
                {"b": 2, "a": 1}
                {"create":{"_index":"%1$s","_id":"3"}}
                {"a": 1, "b": 2}
                """, index));
            Response bulkResponse = client().performRequest(bulk);
            assertEquals("{\"errors\":false}", EntityUtils.toString(bulkResponse.getEntity(), StandardCharsets.UTF_8));

            assertThat(dedupRows("FROM " + index + " METADATA _source | KEEP _source | DEDUP | LIMIT 1000"), equalTo(2));
            // The control: the same key order is one group.
            assertThat(
                dedupRows("FROM " + index + " METADATA _source, _id | WHERE _id IN (\"1\", \"3\") | KEEP _source | DEDUP | LIMIT 1000"),
                equalTo(1)
            );
            if (EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_V2.isEnabled()
                && EsqlCapabilities.Cap.OPTIONAL_FIELDS_LOAD_ALL_DEDUP_COMPARES_UNMAPPED_FIELDS.isEnabled()) {
                assertThat(dedupRows("SET unmapped_fields=\"LOAD_ALL\"; FROM " + index + " | DEDUP | LIMIT 1000"), equalTo(2));
            }
        } finally {
            client().performRequest(new Request("DELETE", index));
        }
    }

    private int dedupRows(String query) throws IOException {
        return ((List<?>) runEsql(requestObjectBuilder().query(query)).get("values")).size();
    }

    /**
     * Runs a query under {@code unmapped_fields}, pins what the profile reports for the setting and that the query returned
     * {@code expectedRows} rows, and returns its {@code data} reader. When {@code expectedUnmappedKeys} is not {@code null}, every
     * row must have an {@code _unmapped_fields} object with exactly those keys, and when it is {@code null} the query must not return
     * that column.
     */
    private Map<String, Object> sourceReadProfile(
        String setting,
        String index,
        String projection,
        int expectedRows,
        @Nullable Set<String> expectedUnmappedKeys
    ) throws IOException {
        RequestObjectBuilder builder = requestObjectBuilder().query(
            "SET unmapped_fields=\"" + setting.toUpperCase(Locale.ROOT) + "\"; FROM " + index + " | " + projection + " | LIMIT 1000"
        ).profile(true);
        builder.pragmas(Settings.builder().put("data_partitioning", "shard").build());
        builder.pragmasOk();
        Map<String, Object> result = runEsql(builder);
        @SuppressWarnings("unchecked")
        Map<String, Object> profile = (Map<String, Object>) result.get("profile");
        assertThat(profile.get("unmapped_fields"), equalTo(setting));
        List<?> rows = (List<?>) result.get("values");
        assertThat(rows.size(), equalTo(expectedRows));
        int unmappedColumn = -1;
        List<?> columns = (List<?>) result.get("columns");
        for (int c = 0; c < columns.size(); c++) {
            if ("_unmapped_fields".equals(((Map<?, ?>) columns.get(c)).get("name"))) {
                unmappedColumn = c;
            }
        }
        if (expectedUnmappedKeys == null) {
            assertThat("the query returned an _unmapped_fields column", unmappedColumn, equalTo(-1));
        } else {
            assertThat("the query did not return an _unmapped_fields column", unmappedColumn, greaterThanOrEqualTo(0));
            for (Object row : rows) {
                Object unmapped = ((List<?>) row).get(unmappedColumn);
                assertThat(unmapped, instanceOf(Map.class));
                assertThat(((Map<?, ?>) unmapped).keySet(), equalTo(expectedUnmappedKeys));
            }
        }
        return findSingleReaderProfile("data", result);
    }

    private static long sourceCounter(Map<String, Object> reader, String name) {
        @SuppressWarnings("unchecked")
        Map<String, Object> status = (Map<String, Object>) reader.get("status");
        return ((Number) status.get(name)).longValue();
    }

    private Map<String, Object> findSingleReaderProfile(String driverDescription, Map<String, Object> result) {
        Map<String, Object> reader = null;
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> profiles = (List<Map<String, Object>>) ((Map<String, Object>) result.get("profile")).get("drivers");
        for (Map<String, Object> p : profiles) {
            String description = p.get("description").toString();
            if (description.equals(driverDescription) == false) {
                continue;
            }
            fixTypesOnProfile(p);
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> operators = (List<Map<String, Object>>) p.get("operators");
            for (Map<String, Object> o : operators) {
                String name = (String) o.get("operator");
                if (name.startsWith("ValuesSourceReader")) {
                    assertThat(reader, nullValue());
                    reader = o;
                }
            }
        }
        assertNotNull(reader);
        return reader;
    }

    /**
     * Fix some of the types on the profile results. Sometimes they
     * come back as integers and sometimes longs. This just promotes
     * them to long every time.
     */
    static void fixTypesOnProfile(Map<String, Object> profile) {
        profile.put("iterations", ((Number) profile.get("iterations")).longValue());
        profile.put("cpu_nanos", ((Number) profile.get("cpu_nanos")).longValue());
        profile.put("driver_nanos", ((Number) profile.get("driver_nanos")).longValue());
        profile.put("took_nanos", ((Number) profile.get("took_nanos")).longValue());
        profile.put("rows_emitted", ((Number) profile.get("rows_emitted")).longValue());
        profile.put("bytes_read", ((Number) profile.get("bytes_read")).longValue());
        profile.put("read_nanos", ((Number) profile.get("read_nanos")).longValue());
        if (profile.containsKey("read_cpu_nanos")) {
            profile.put("read_cpu_nanos", ((Number) profile.get("read_cpu_nanos")).longValue());
        }
    }

    static String signature(Map<String, Object> o) {
        String name = (String) o.get("operator");
        return name.replaceAll("\\[.+", "");
    }

    private void checkOperatorProfile(List<String> signature, Map<String, Object> o) {
        String name = signature(o);
        MapMatcher status = switch (name) {
            case "LuceneSourceOperator" -> matchesMap().entry("processed_slices", greaterThan(0))
                .entry("processed_shards", List.of(testIndexName() + ":0"))
                .entry("total_slices", greaterThan(0))
                .entry("slice_index", 0)
                .entry("slice_max", 0)
                .entry("slice_min", 0)
                .entry("current", DocIdSetIterator.NO_MORE_DOCS)
                .entry("pages_emitted", greaterThan(0))
                .entry("rows_emitted", greaterThan(0))
                .entry("process_nanos", greaterThan(0))
                .entry("processed_queries", List.of("*:*"))
                .entry("bytes_read", greaterThanOrEqualTo(0))
                .entry("partitioning_strategies", matchesMap().entry("rest-esql-test:0", "SHARD"))
                .extraOk();
            case "ValuesSourceReaderOperator" -> basicProfile().entry("pages_received", greaterThan(0))
                .entry("pages_emitted", greaterThan(0))
                .entry("values_loaded", greaterThanOrEqualTo(0))
                .entry("bytes_read", greaterThanOrEqualTo(0))
                .entry("bytes_decoded", greaterThanOrEqualTo(0))
                .entry("readers_built", matchesMap().extraOk())
                .entry("source_docs_loaded", greaterThanOrEqualTo(0))
                .entry("source_field_reads", greaterThanOrEqualTo(0))
                .entry("source_bytes_loaded", greaterThanOrEqualTo(0));
            case "AggregationOperator" -> matchesMap().entry("pages_processed", greaterThan(0))
                .entry("rows_received", greaterThan(0))
                .entry("rows_emitted", greaterThan(0))
                .entry("aggregation_nanos", greaterThan(0))
                .entry("aggregation_finish_nanos", greaterThan(0));
            case "ExchangeSinkOperator" -> matchesMap().entry("pages_received", greaterThan(0)).entry("rows_received", greaterThan(0));
            case "ExchangeSourceOperator" -> matchesMap().entry("pages_waiting", 0)
                .entry("pages_emitted", greaterThan(0))
                .entry("rows_emitted", greaterThan(0));
            case "ProjectOperator", "EvalOperator" -> basicProfile().entry("pages_processed", greaterThan(0));
            case "LimitOperator" -> matchesMap().entry("pages_processed", greaterThan(0))
                .entry("limit", 1000)
                .entry("limit_remaining", 999)
                .entry("rows_received", greaterThan(0))
                .entry("rows_emitted", greaterThan(0));
            case "OutputOperator" -> null;
            case "TopNOperator" -> matchesMap().entry("occupied_rows", 0)
                .entry("pages_received", greaterThan(0))
                .entry("pages_emitted", greaterThan(0))
                .entry("rows_received", greaterThan(0))
                .entry("rows_emitted", greaterThan(0))
                .entry("ram_used", instanceOf(String.class))
                .entry("ram_bytes_used", greaterThan(0))
                .entry("receive_nanos", greaterThan(0))
                .entry("emit_nanos", greaterThan(0))
                .entry("min_competitive_updates", greaterThanOrEqualTo(0));
            case "LuceneTopNSourceOperator" -> matchesMap().entry("pages_emitted", greaterThan(0))
                .entry("rows_emitted", greaterThan(0))
                .entry("current", greaterThan(0))
                .entry("processed_slices", greaterThan(0))
                .entry("processed_shards", List.of("rest-esql-test:0"))
                .entry("total_slices", greaterThan(0))
                .entry("slice_max", 0)
                .entry("slice_min", 0)
                .entry("process_nanos", greaterThan(0))
                .entry("processed_queries", List.of("*:*"))
                .entry("slice_index", 0)
                .entry("bytes_read", greaterThanOrEqualTo(0))
                .entry("partitioning_strategies", matchesMap().entry("rest-esql-test:0", "SHARD"));
            default -> throw new AssertionError("unexpected status: " + o);
        };

        MapMatcher expectedOp = matchesMap().entry("operator", startsWith(name));
        if (status != null) {
            expectedOp = expectedOp.entry("status", status);
        }

        // Operators built from a plan node also report its id, and exchange operators their exchange
        assertMap(o, expectedOp.extraOk());
    }

    private MapMatcher basicProfile() {
        return matchesMap().entry("process_nanos", greaterThan(0))
            .entry("rows_received", greaterThan(0))
            .entry("rows_emitted", greaterThan(0));
    }

    private void assertException(String query, String... errorMessages) throws IOException {
        ResponseException re = expectThrows(ResponseException.class, () -> runEsqlSync(requestObjectBuilder().query(query)));
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        for (var error : errorMessages) {
            assertThat(re.getMessage(), containsString(error));
        }
    }

    public void testExplain() throws IOException {
        assumeTrue("EXPLAIN is snapshot only", Build.current().isSnapshot());

        String indexName = "test-explain-" + randomAlphaOfLength(10).toLowerCase(Locale.ROOT);

        // Create an index with some data
        createIndex(indexName);
        Request doc = new Request("PUT", "/" + indexName + "/_doc/1");
        doc.addParameter("refresh", "true");
        doc.setJsonEntity("{\"value\": 42}");
        client().performRequest(doc);

        try {
            // Run EXPLAIN query
            Request request = new Request("POST", "/_query");
            request.setJsonEntity(
                "{\"query\": \"EXPLAIN (FROM " + indexName + " | WHERE value > 10 | STATS count = COUNT(*) | LIMIT 10)\"}"
            );
            Response response = client().performRequest(request);
            Map<String, Object> result = entityAsMap(response);

            // Verify columns
            @SuppressWarnings("unchecked")
            List<Map<String, String>> columns = (List<Map<String, String>>) result.get("columns");
            assertThat(columns.size(), equalTo(6));
            assertThat(columns.get(0).get("name"), equalTo("cluster"));
            assertThat(columns.get(1).get("name"), equalTo("node"));
            assertThat(columns.get(2).get("name"), equalTo("role"));
            assertThat(columns.get(3).get("name"), equalTo("type"));
            assertThat(columns.get(4).get("name"), equalTo("plan"));
            assertThat(columns.get(5).get("name"), equalTo("plan_json"));

            // Verify we have plan rows
            @SuppressWarnings("unchecked")
            List<List<Object>> values = (List<List<Object>>) result.get("values");
            assertThat(values.size(), greaterThanOrEqualTo(3));

            // Check for expected plan types
            boolean hasParsedPlan = false;
            boolean hasOptimizedLogicalPlan = false;
            boolean hasOptimizedPhysicalPlan = false;
            boolean hasLocalLogicalPlan = false;
            boolean hasLocalPhysicalPlan = false;
            boolean hasError = false;
            String errorMessage = null;

            for (List<Object> row : values) {
                String role = (String) row.get(2);
                String type = (String) row.get(3);
                String plan = (String) row.get(4);

                if ("coordinator".equals(role) && "parsedPlan".equals(type)) {
                    hasParsedPlan = true;
                    assertThat("Parsed plan should contain UnresolvedRelation", plan, containsString("UnresolvedRelation"));
                }
                if ("coordinator".equals(role) && "optimizedLogicalPlan".equals(type)) {
                    hasOptimizedLogicalPlan = true;
                    assertThat("Optimized logical plan should contain EsRelation", plan, containsString("EsRelation"));
                }
                if ("coordinator".equals(role) && "optimizedPhysicalPlan".equals(type)) {
                    hasOptimizedPhysicalPlan = true;
                    // Coordinator physical plan should contain FragmentExec (to be sent to data nodes)
                    assertThat("Coordinator physical plan should contain FragmentExec", plan, containsString("FragmentExec"));
                }
                if ("data".equals(role) && "optimizedLocalLogicalPlan".equals(type)) {
                    hasLocalLogicalPlan = true;
                    // Optimized local logical plan should contain EsRelation (not LocalRelation) when using real search contexts
                    assertThat("Optimized local logical plan should contain EsRelation", plan, containsString("EsRelation"));
                    // Should contain Aggregate based on the query
                    assertThat("Optimized local logical plan should contain Aggregate", plan, containsString("Aggregate"));
                }
                if ("data".equals(role) && "localPhysicalPlan".equals(type)) {
                    hasLocalPhysicalPlan = true;
                    // Local physical plan should contain an Elasticsearch execution node
                    assertThat(
                        "Local physical plan should contain an Es*Exec node",
                        plan,
                        either(containsString("EsQueryExec")).or(containsString("EsStatsQueryExec"))
                    );
                    // Should not contain FragmentExec - that should be mapped to concrete operators
                    assertThat("Local physical plan should not contain FragmentExec", plan, not(containsString("FragmentExec")));
                }
                if ("data".equals(role) && "error".equals(type)) {
                    hasError = true;
                    errorMessage = plan;
                }
            }

            assertThat("Should have parsed plan", hasParsedPlan, is(true));
            assertThat("Should have optimized logical plan", hasOptimizedLogicalPlan, is(true));
            assertThat("Should have optimized physical plan", hasOptimizedPhysicalPlan, is(true));
            assertThat("Should not have error: " + errorMessage, hasError, is(false));
            assertThat("Should have optimized local logical plan from data node", hasLocalLogicalPlan, is(true));
            assertThat("Should have local physical plan from data node", hasLocalPhysicalPlan, is(true));
        } finally {
            // Clean up
            deleteIndex(indexName);
        }
    }

    public void testBucketColumnMetadataCsvTxtFormat() throws IOException {
        Request indexRequest = new Request("POST", "/bucket_csv_test/_doc/");
        indexRequest.addParameter("refresh", "true");
        indexRequest.setJsonEntity("{\"date\":\"1985-07-09T00:00:00.000Z\"}");
        assertOK(client().performRequest(indexRequest));

        try {
            String query = "FROM bucket_csv_test | STATS c=COUNT(*) BY bucket=BUCKET(date, 1 month) | LIMIT 10";
            // CSV: verify the writer handles a metadata-bearing bucket column without error and produces correct output
            String csvBody = runEsqlAsTextWithFormat(requestObjectBuilder().query(query), "csv", null, mode);
            assertThat(csvBody, equalTo("c,bucket\r\n1,1985-07-01T00:00:00.000Z\r\n"));

            // TXT: smoke-check only — the columnar writer pads/aligns differently, no exact match needed
            String txtBody = runEsqlAsTextWithFormat(requestObjectBuilder().query(query), "txt", null, mode);
            assertThat(txtBody, containsString("bucket"));
            assertThat(txtBody, containsString("1985-07-01T00:00:00.000Z"));
        } finally {
            deleteIndex("bucket_csv_test");
        }
    }
}
