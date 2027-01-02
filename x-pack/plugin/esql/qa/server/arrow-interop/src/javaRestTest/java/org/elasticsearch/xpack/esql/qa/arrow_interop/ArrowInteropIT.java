/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.arrow_interop;

import com.carrotsearch.randomizedtesting.ThreadFilter;
import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.entity.ContentType;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.WarningsHandler;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.network.NetworkAddress;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.RestApiVersion;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.fixtures.arrowinterop.ArrowInteropContainer;
import org.elasticsearch.test.fixtures.arrowinterop.ArrowInteropContainer.Language;
import org.elasticsearch.test.fixtures.testcontainers.DockerAvailability;
import org.elasticsearch.test.fixtures.testcontainers.TestContainersThreadFilter;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.XContentParser;
import org.elasticsearch.xcontent.XContentParserConfiguration;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.core.type.DataType;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;
import org.junit.rules.ExternalResource;
import org.junit.rules.RuleChain;
import org.junit.rules.TestRule;

import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.URL;
import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static java.util.stream.Collectors.joining;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.lessThanOrEqualTo;

/**
 * Checks that the official Arrow libraries of other languages ({@code pyarrow} and {@code apache-arrow} for Node.js)
 * can fetch and decode ES|QL Arrow responses over HTTP.
 * <p>
 * The clients run in Docker containers (see {@link ArrowInteropContainer}), which print a normalized JSON description of
 * what they decoded. As both languages print the same JSON, a single table of expectations is used for all of them.
 * <p>
 * Test data and expectations are in {@code src/javaRestTest/resources/arrow-interop}:
 * <ul>
 * <li>{@code mapping.json} and {@code bulk.ndjson} define the {@value #INDEX} index that most tests query. It has one
 * column per type under test, and three documents: a first one with values, a second one with only nulls, and a last one
 * with other values;</li>
 * <li>{@code mv_mapping.json} and {@code mv_bulk.ndjson} define the {@code arrow-interop-mv} index of the multivalued fields: a
 * document with several values, one with none, and one with a single value;</li>
 * <li>{@code expected/<scenario>.json} is the array of columns that clients must decode for a scenario;</li>
 * <li>{@link ArrowRandomData} has the fields of the random documents that {@link #testRandomDataAgainstJson} compares with JSON.</li>
 * </ul>
 */
@ThreadLeakFilters(
    filters = { TestClustersThreadFilter.class, TestContainersThreadFilter.class, ArrowInteropIT.PortRelayThreadFilter.class }
)
public class ArrowInteropIT extends ESRestTestCase {

    private static final String INDEX = "arrow-interop";

    /** The number of rows of the large results. */
    private static final int LARGE_ROWS = 200_000;

    /**
     * Details that a client reports for some columns only. They are compared only for the columns whose expectations have them,
     * so that most scenarios don't need to repeat them: {@code children} are the fields of nested types, with their nullability and
     * metadata, {@code rawValues} are the exact integers of timestamps that are finer than milliseconds, and {@code geojson} are the
     * geometries that WKB libraries parse from the geometry columns.
     */
    private static final List<String> OPTIONAL_DETAILS = List.of("children", "rawValues", "geojson");

    /** The scenarios whose columns are all in the result of {@link #allTypesQuery}, in that order. */
    private static final List<String> ALL_TYPES_SCENARIOS = List.of(
        "basic_types",
        "ip",
        "version",
        "tdigest",
        "aggregate_metric_double",
        "geo",
        "numeric_and_text",
        "dense_vector",
        "histogram",
        "exponential_histogram",
        "json",
        "ranges",
        "geo_grids",
        "null_and_unsupported"
    );

    /** Number of documents of {@link #testMultipleBatches} that are multivalued, the last ones. */
    private static final int MULTIVALUED_TAIL = 5;

    /**
     * The relay that Testcontainers sets up to expose the node to the containers has an unnamed thread, that is
     * running for the whole JVM and that we can't stop. It is identified by its stack.
     */
    public static class PortRelayThreadFilter implements ThreadFilter {
        @Override
        public boolean reject(Thread t) {
            return Arrays.stream(t.getStackTrace()).anyMatch(e -> e.getClassName().startsWith("org.testcontainers.shaded.com.trilead."));
        }
    }

    private static String localhostAddress() {
        try {
            return NetworkAddress.format(InetAddress.getByName("localhost"));
        } catch (UnknownHostException e) {
            throw new IllegalStateException(e);
        }
    }

    private static final ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.INTEG_TEST)
        .module("x-pack-esql")
        .module("x-pack-eql")
        .module("x-pack-ql")
        .module("mapper-version")
        .module("unsigned-long")
        .module("x-pack-aggregate-metric")
        .module("spatial")
        .module("x-pack-analytics")
        .module("lang-painless")
        .module("mapper-extras")
        .module("data-streams")
        .module("aggregations")
        .module("x-pack-autoscaling")
        .module("x-pack-ilm")
        .setting("xpack.security.enabled", "false")
        .setting("xpack.license.self_generated.type", "trial")
        // Results are truncated to 10,000 rows by default
        .setting("esql.query.result_truncation_max_size", Integer.toString(LARGE_ROWS))
        // The relay forwards connections to "localhost", whose loopback address (IPv4 or IPv6) depends on the JVM settings
        .setting("http.host", localhostAddress())
        .build();

    /**
     * The Arrow clients run in Docker containers, that reach the node through a relay set up by Testcontainers: the node
     * only listens on loopback, and isn't exposed to the network. Docker availability is checked first so that nothing is
     * started if the tests are skipped. The relay is set up once the node is started, and before the clients start, hence
     * the explicit order of the rules.
     * <p>
     * The clients are started once for all tests, as each test then only runs a client in its container.
     * The tests are skipped if Docker is not available.
     */
    private static final ArrowInteropContainer pythonClient = new ArrowInteropContainer(Language.PYTHON);
    private static final ArrowInteropContainer nodeClient = new ArrowInteropContainer(Language.NODE);

    @ClassRule
    public static TestRule rules = RuleChain.outerRule(new ExternalResource() {
        @Override
        protected void before() {
            DockerAvailability.assumeDockerIsAvailable();
        }
    }).around(cluster).around(new ExternalResource() {
        @Override
        protected void before() {
            ArrowInteropContainer.exposeHostPort(httpPort());
        }
    }).around(pythonClient).around(nodeClient);

    private static List<ArrowInteropContainer> clients() {
        return List.of(pythonClient, nodeClient);
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Before
    public void initIndex() throws IOException {
        indexResources(INDEX, "mapping.json", "bulk.ndjson");
    }

    /**
     * Arrow responses hold on to the pages of the result until they are sent, or the connection is closed. Check that nothing is
     * leaked, which would stay in the request circuit breaker.
     */
    @Before
    @After
    public void assertRequestBreakerEmpty() throws Exception {
        assertBusy(() -> {
            Map<String, Object> stats = entityAsMap(client().performRequest(new Request("GET", "/_nodes/stats/breaker")));
            for (Map.Entry<?, ?> node : ((Map<?, ?>) stats.get("nodes")).entrySet()) {
                Map<?, ?> breakers = (Map<?, ?>) ((Map<?, ?>) node.getValue()).get("breakers");
                Map<?, ?> request = (Map<?, ?>) breakers.get("request");
                assertEquals(
                    "Request circuit breaker of node " + node.getKey(),
                    0,
                    ((Number) request.get("estimated_size_in_bytes")).intValue()
                );
            }
        });
    }

    /** Creates an index with the mapping of a resource, and loads the documents of another one. */
    private void indexResources(String index, String mapping, String bulk) throws IOException {
        Request request = new Request("PUT", "/" + index);
        request.setJsonEntity(resource(mapping));
        assertOK(client().performRequest(request));

        request = new Request("POST", "/_bulk?index=" + index + "&refresh=true");
        request.setJsonEntity(resource(bulk));
        assertBulkSuccess(client().performRequest(request));
    }

    public void testBasicTypes() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP i, l, d, k, b, t, mv", "basic_types");
    }

    /** IPv4 addresses are 4 bytes, IPv6 ones are 16 bytes. */
    public void testIp() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP ip", "ip");
    }

    /** Versions are binary-encoded in ES|QL, but are turned into strings in the Arrow output. */
    public void testVersion() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP v", "version");
    }

    /**
     * T-Digests are the only histogram type with an Arrow representation (others are not implemented yet).
     * A struct is null for a missing digest, and an empty digest is a struct with empty lists and null min/max/sum.
     */
    public void testTDigest() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP td", "tdigest");
    }

    /** A struct of nullable metrics, which is null for a missing summary. */
    public void testAggregateMetricDouble() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP m", "aggregate_metric_double");
    }

    /**
     * Geometries are WKB binary, tagged as GeoArrow through the field metadata (what Arrow calls an extension type, which
     * libraries that don't know it read as the underlying binary type). Only geographic types have a CRS.
     * Coordinates are chosen so that they are exactly represented by the encoding of the geo types. The clients also parse the WKB
     * with a library of their own, which must find the geometries that were indexed.
     */
    public void testGeo() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP gp, gs, cp, cs", "geo");
    }

    /** Unsigned longs are unsigned 64-bit integers in Arrow, nanosecond dates keep their unit, and text is a string. */
    public void testNumericAndTextTypes() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP big, ul, dn, tx", "numeric_and_text");
    }

    /** Dense vectors are lists of {@code float32}, with no sign of the {@code dims} in the Arrow type. */
    public void testDenseVector() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP dv", "dense_vector");
    }

    /** Classic histograms are structs of parallel values and counts lists. */
    public void testHistogram() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP hi", "histogram");
    }

    /** Exponential histograms are structs with summary values, a zero bucket and positive and negative buckets. */
    public void testExponentialHistogram() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP eh", "exponential_histogram");
    }

    /** {@code _source} and {@code flattened} are JSON text, tagged with the {@code arrow.json} extension type. */
    public void testJson() throws IOException {
        assertColumns("FROM arrow-interop METADATA _source | SORT i | KEEP fl, _source", "json");
    }

    /**
     * The parent of nested objects is a JSON array of the objects of the row, tagged with the {@code arrow.json} extension type. A query
     * with {@code NESTED_ANY} discovers nested fields.
     */
    public void testNested() throws IOException {
        assumeTrue("requires the nested type", returnsNestedObjects());
        indexResources("arrow-interop-nested", "nested_mapping.json", "nested_bulk.ndjson");
        assertColumns("FROM arrow-interop-nested | WHERE i > 0 OR NESTED_ANY(items.qty > 0) | SORT i | KEEP items", "nested");
    }

    /** Ranges are structs with a {@code from} and a {@code to} field. */
    public void testRanges() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP dr, dbr", "ranges");
    }

    /** Geohash and geohex are integers, and geotile is a struct of its zoom, x and y components. */
    public void testGeoGrids() throws IOException {
        assertColumns(
            "FROM arrow-interop | SORT i | EVAL gh = ST_GEOHASH(gp, 4), gx = ST_GEOHEX(gp, 3), gt = ST_GEOTILE(gp, 3) | KEEP gh, gx, gt",
            "geo_grids"
        );
    }

    /**
     * A column that is multivalued for some rows is a list for all of them: a single value is a list of one value, and a missing
     * value is a null list. This holds for all the types that can have several values. The type of the elements, and not of the
     * list, has the extension type of the geometries (GeoArrow), and the elements can't be null. Values are in the order that
     * Elasticsearch returns them, which is not the order of the documents.
     * <p>
     * Histograms, T-Digests and aggregate metrics can't be indexed with several values, so they are never lists.
     */
    public void testMultivalues() throws IOException {
        indexResources("arrow-interop-mv", "mv_mapping.json", "mv_bulk.ndjson");
        String query = "FROM arrow-interop-mv | SORT i | KEEP int, lng, dbl, bool, dt, dn, ul, ip, v, tx, kw, gp, gs, cp, cs, dr, dbr";
        assertColumns(query, "multivalues");
        // With a row per batch the lists of a batch have no nulls, or are only nulls
        assertColumns(query, expectedColumns("multivalues"), Set.of(), pageSize(1), List.of(1, 1, 1));
    }

    /** Geo grids of several points are lists too, including the geotile, a list of structs. */
    public void testMultivalueGeoGrids() throws IOException {
        indexResources("arrow-interop-mv", "mv_mapping.json", "mv_bulk.ndjson");
        assertColumns(
            "FROM arrow-interop-mv | SORT i | EVAL gh = ST_GEOHASH(gp, 4), gx = ST_GEOHEX(gp, 3), gt = ST_GEOTILE(gp, 3) | KEEP gh, gx, gt",
            "multivalue_geo_grids"
        );
    }

    /** Fields that ES|QL can't handle are reported as the {@code null} type, as is a literal {@code null}. */
    public void testNullAndUnsupported() throws IOException {
        assertColumns("FROM arrow-interop | SORT i | KEEP bin | EVAL n = null", "null_and_unsupported");
    }

    /** Counters have the type of their underlying number, and time series IDs are binary. */
    public void testTimeSeries() throws IOException {
        indexResources("arrow-interop-ts", "time_series_mapping.json", "time_series_bulk.ndjson");

        // The _tsid is a hash that is an implementation detail: only check that every series has a distinct, non-empty one
        String query = "TS arrow-interop-ts METADATA _tsid | SORT host | KEEP ci, cl, cd, _tsid";
        assertColumns(query, "time_series", Set.of("_tsid"));
        // The same, with a series per batch
        assertColumns(query, expectedColumns("time_series"), Set.of("_tsid"), pageSize(1), List.of(1, 1));
    }

    /**
     * Every other test asks for Arrow with {@code format=arrow}, which has precedence: this one only has the {@code Accept} header,
     * and checks the content type of the response that the clients got too.
     */
    public void testAcceptHeaderNegotiation() throws IOException {
        List<?> expected = expectedColumns("ip");
        for (ArrowInteropContainer client : clients()) {
            Map<String, Object> result = fetch(client, "FROM arrow-interop | SORT i | KEEP ip", Map.of(), false);
            // Exact media type, ignoring parameters
            assertEquals(
                "Content type seen by " + client.language(),
                "application/vnd.apache.arrow.stream",
                ContentType.parse((String) result.get("contentType")).getMimeType()
            );
            assertEquals("Columns decoded by " + client.language(), expected, decodedColumns(result, expected, Set.of(), client));
        }
    }

    /**
     * A client that asks for a compatible version of the API, which requires the vendor media types on both the {@code Accept} and
     * {@code Content-Type} headers, gets the same stream, with the same content type.
     */
    public void testVendorMediaType() throws IOException {
        String compatible = "; compatible-with=" + RestApiVersion.current().major;
        List<?> expected = expectedColumns("ip");
        for (ArrowInteropContainer client : clients()) {
            Map<String, Object> result = fetch(
                client,
                "FROM arrow-interop | SORT i | KEEP ip",
                Map.of(),
                false,
                Map.of(
                    "Accept",
                    "application/vnd.elasticsearch+arrow+stream" + compatible,
                    "Content-Type",
                    "application/vnd.elasticsearch+json" + compatible
                ),
                0
            );
            assertEquals(
                "Content type seen by " + client.language(),
                "application/vnd.apache.arrow.stream",
                ContentType.parse((String) result.get("contentType")).getMimeType()
            );
            assertEquals("Columns decoded by " + client.language(), expected, decodedColumns(result, expected, Set.of(), client));
        }
    }

    /**
     * Values at the limits of their type, that clients may mishandle: integers that don't fit in a JavaScript number, floats that are
     * widened to doubles, strings that are empty, or have characters outside of the Basic Multilingual Plane or a NUL, and addresses
     * and versions that are not the ones of the usual examples. Dates at the limits of {@code date} and {@code date_nanos} are
     * too large for the milliseconds of the clients, which print them as strings, and so the exact nanoseconds are checked.
     * Geometries have a polygon with a hole, and a collection of several types, which are the layouts of WKB that are nested the deepest.
     */
    public void testEdgeValues() throws IOException {
        indexResources("arrow-interop-edge", "edge_mapping.json", "edge_bulk.ndjson");
        String query = "FROM arrow-interop-edge | SORT i | KEEP by, sh, inte, lng, fl, hf, sf, ul, t, dn, k, ip, v, gs, dv";
        assertColumns(query, "edge_values");
        assertColumns(query, expectedColumns("edge_values"), Set.of(), pageSize(1), List.of(1, 1, 1));
    }

    /** The schema is sent even if there are no rows. */
    public void testEmptyResult() throws IOException {
        assertColumns("FROM arrow-interop | WHERE i > 100 | KEEP i", "empty_result");
    }

    /**
     * The results of an asynchronous query are fetched with a {@code GET}, which has no body, and is the only way to get the results
     * of a query that was started with another format. The query is started as JSON, with no wait, so that there is an id, and
     * the Arrow clients fetch the stored results, with the format as a parameter and with only an {@code Accept} header. The results
     * are the ones of a synchronous query, in the same batches.
     */
    public void testAsyncResult() throws Exception {
        // With a LIMIT: without one, the implicit limit warning could fail the request if the query completes in no time
        String query = "FROM arrow-interop | SORT i | KEEP i, l, d, k, b, t, mv | LIMIT 100";
        Request start = new Request("POST", "/_query/async");
        start.setJsonEntity(
            Strings.toString(
                JsonXContent.contentBuilder()
                    .startObject()
                    .field("query", query)
                    .field("wait_for_completion_timeout", "0ms")
                    .field("keep_on_completion", true)
                    .mapContents(pageSize(1))
                    .endObject()
            )
        );
        String id = (String) entityAsMap(client().performRequest(start)).get("id");
        assertNotNull("Id of the asynchronous query", id);
        try {
            // The results are only stored once the query is done
            assertBusy(() -> {
                Request poll = new Request("GET", "/_query/async/" + id + "?wait_for_completion_timeout=10s");
                poll.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
                Map<String, Object> status = entityAsMap(client().performRequest(poll));
                assertEquals("Is the query running", false, status.get("is_running"));
            });

            List<?> expected = expectedColumns("basic_types");
            for (ArrowInteropContainer client : clients()) {
                for (boolean formatParam : List.of(true, false)) {
                    String url = "http://" + ArrowInteropContainer.HOST_ADDRESS + ":" + httpPort() + "/_query/async/" + id;
                    Map<String, Object> result = parseJson(
                        client.fetch("GET", formatParam ? url + "?format=arrow" : url, null, Map.of(), 0)
                    );
                    String description = " decoded by "
                        + client.language()
                        + (formatParam ? " with a format parameter" : " with Accept only");
                    assertEquals(
                        "Content type" + description,
                        "application/vnd.apache.arrow.stream",
                        ContentType.parse((String) result.get("contentType")).getMimeType()
                    );
                    assertEquals("Rows in the batches" + description, List.of(1, 1, 1), result.get("batches"));
                    assertEquals("Columns" + description, expected, decodedColumns(result, expected, Set.of(), client));
                }
            }
        } finally {
            Request delete = new Request("DELETE", "/_query/async/" + id);
            // The warning about the default limit of the query is kept with its results
            delete.setOptions(RequestOptions.DEFAULT.toBuilder().setWarningsHandler(WarningsHandler.PERMISSIVE));
            client().performRequest(delete);
        }
    }

    /**
     * A result whose columns are all dropped, as they have only nulls, has no column. Its schema is a valid one with no field, and
     * the clients must still read the stream. The other formats are the reference for the number of rows.
     */
    public void testNoColumns() throws IOException {
        String query = "FROM arrow-interop | WHERE i == 2 | KEEP l, k | LIMIT 10";
        Request request = new Request("POST", "/_query?format=json&drop_null_columns=true");
        request.setJsonEntity(Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject()));
        Map<String, Object> json = entityAsMap(client().performRequest(request));
        assertEquals("Columns of the JSON response", List.of(), json.get("columns"));

        String url = "http://" + ArrowInteropContainer.HOST_ADDRESS + ":" + httpPort() + "/_query?format=arrow&drop_null_columns=true";
        String body = Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject());
        for (ArrowInteropContainer client : clients()) {
            Map<String, Object> result = parseJson(client.fetch(url, body));
            assertEquals("Columns decoded by " + client.language(), List.of(), result.get("columns"));
            assertEquals(
                "Rows decoded by " + client.language(),
                ((List<?>) json.get("values")).size(),
                ((List<?>) result.get("batches")).stream().mapToInt(batch -> (Integer) batch).sum()
            );
        }
    }

    /**
     * Columns that have only nulls are dropped when {@code drop_null_columns} is set, as for the other formats, and the other columns
     * have their values.
     */
    public void testDropNullColumns() throws IOException {
        String query = "FROM arrow-interop | WHERE i == 2 | KEEP i, l, k";
        String url = "http://" + ArrowInteropContainer.HOST_ADDRESS + ":" + httpPort() + "/_query?format=arrow&drop_null_columns=true";
        String body = Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject());
        for (ArrowInteropContainer client : clients()) {
            Map<String, Object> result = parseJson(client.fetch(url, body));
            List<?> expected = List.of(
                Map.of("name", "i", "type", "int32", "nullable", true, "metadata", Map.of("elastic:type", "integer"), "values", List.of(2))
            );
            assertEquals("Columns decoded by " + client.language(), expected, decodedColumns(result, expected, Set.of(), client));
        }
    }

    /**
     * Names of columns, that are what the schema has to carry unchanged: spaces, dots, quotes, backslashes, characters outside of the
     * Basic Multilingual Plane, and a very long one.
     */
    public void testColumnNames() throws IOException {
        List<String> names = List.of("a b", "a.b", "é", "😀 x", "say \"hi\"", "back\\slash", "tab\there", "x".repeat(300));
        StringBuilder query = new StringBuilder("FROM arrow-interop | SORT i | KEEP i | EVAL ");
        for (int n = 0; n < names.size(); n++) {
            // A backtick in a name is doubled
            query.append(n == 0 ? "" : ", ").append('`').append(names.get(n).replace("`", "``")).append("` = i + ").append(n);
        }
        for (ArrowInteropContainer client : clients()) {
            Map<String, Object> result = fetch(client, query.toString());
            List<?> columns = (List<?>) result.get("columns");
            List<String> expectedNames = new ArrayList<>(List.of("i"));
            expectedNames.addAll(names);
            assertEquals(
                "Names decoded by " + client.language(),
                expectedNames,
                columns.stream().map(c -> ((Map<?, ?>) c).get("name")).toList()
            );
            for (int n = 0; n < names.size(); n++) {
                assertEquals(
                    "Values of [" + names.get(n) + "] decoded by " + client.language(),
                    List.of(1 + n, 2 + n, 3 + n),
                    values(columns, n + 1)
                );
            }
        }
    }

    /**
     * The {@code elastic:type} of the columns that Elasticsearch can output as Arrow: the name on the response of the types that are
     * {@link DataType#isRepresentableInOutput representable in output}, which is also what {@code ArrowResponse} gives a formatter to.
     * It is derived from {@link DataType} so that a new type is reported as missing here until a scenario has it.
     */
    private static final Set<String> ARROW_OUTPUT_TYPES = Arrays.stream(DataType.values())
        .filter(DataType::isRepresentableInOutput)
        .map(DataType::outputType)
        .collect(Collectors.toUnmodifiableSet());

    /** Whether the cluster returns the nested objects of a nested parent, which it does only where the nested type is enabled. */
    private static boolean returnsNestedObjects() throws IOException {
        return clusterHasCapability("POST", "/_query", List.of(), List.of("nested_collection_value")).orElse(false);
    }

    /** Every type that can be output is in the expectations of at least one scenario, which the clients must then decode. */
    public void testAllOutputTypesAreCovered() throws Exception {
        URL expectations = ArrowInteropIT.class.getResource("/arrow-interop/expected");
        assertNotNull(expectations);
        assertEquals("The expectations must be in a directory", "file", expectations.getProtocol());

        Set<String> covered = new TreeSet<>();
        try (Stream<Path> files = Files.list(PathUtils.get(expectations.toURI()))) {
            for (Path file : files.toList()) {
                String name = file.getFileName().toString();
                collectTypes(expectedColumns(name.substring(0, name.length() - ".json".length())), covered);
            }
        }

        Set<String> missing = new TreeSet<>(ARROW_OUTPUT_TYPES);
        missing.removeAll(covered);
        if (returnsNestedObjects() == false) {
            missing.remove(DataType.NESTED.outputType());
        }
        assertEquals("Types that no scenario has", Set.of(), missing);
        Set<String> unknown = new TreeSet<>(covered);
        unknown.removeAll(ARROW_OUTPUT_TYPES);
        assertEquals("Types of the scenarios that are not in the list of the types that are output", Set.of(), unknown);
    }

    /** The {@code elastic:type} of columns, and of the children of the nested ones. */
    private static void collectTypes(List<?> columns, Set<String> types) {
        for (Object column : columns) {
            Map<?, ?> map = (Map<?, ?>) column;
            if (map.get("metadata") instanceof Map<?, ?> metadata && metadata.get("elastic:type") != null) {
                types.add((String) metadata.get("elastic:type"));
            }
            if (map.get("children") instanceof List<?> children) {
                collectTypes(children, types);
            }
        }
    }

    /**
     * A query for all the columns of the scenarios above (but the time series), in the same order, with the data of the {@value #INDEX}
     * index. Its expectations are those of the scenarios.
     */
    private static String allTypesQuery(List<?> columns) {
        String names = columns.stream().map(c -> (String) ((Map<?, ?>) c).get("name")).collect(joining(", "));
        return "FROM arrow-interop METADATA _source | SORT i"
            + " | EVAL gh = ST_GEOHASH(gp, 4), gx = ST_GEOHEX(gp, 3), gt = ST_GEOTILE(gp, 3), n = null | KEEP "
            + names;
    }

    private static List<?> allTypesColumns() throws IOException {
        List<Object> columns = new ArrayList<>();
        for (String scenario : ALL_TYPES_SCENARIOS) {
            columns.addAll(expectedColumns(scenario));
        }
        return columns;
    }

    /** All the types in the same result, in a single batch. */
    public void testAllTypesInOneBatch() throws IOException {
        List<?> expected = allTypesColumns();
        assertColumns(allTypesQuery(expected), expected, Set.of(), Map.of(), List.of(3));
    }

    /**
     * Rows are in a batch each, and the types then see all the layouts that a column can have: in the first and last batches, no
     * column has a null (but the ones that are always null), and in the middle one every column is entirely null. This is when
     * Arrow libraries have to deal with the validity buffer being absent (no nulls), or all unset (all nulls), and with
     * lists, structs and strings that have no values.
     */
    public void testAllTypesInBatchesOfOneRow() throws IOException {
        List<?> expected = allTypesColumns();
        assertColumns(allTypesQuery(expected), expected, Set.of(), pageSize(1), List.of(1, 1, 1));
    }

    /** Batches of two rows, the first one with a null and the last one with a single row. */
    public void testAllTypesInBatchesOfTwoRows() throws IOException {
        List<?> expected = allTypesColumns();
        assertColumns(allTypesQuery(expected), expected, Set.of(), pageSize(2), List.of(2, 1));
    }

    private static String generatedKeyword(int n) {
        return n % 3 == 2 ? null : "k" + n;
    }

    private static Boolean generatedBoolean(int n) {
        return n % 3 == 1 ? null : n % 2 == 0;
    }

    /** Single-valued, but for the last documents. */
    private static List<String> generatedMultivalue(int n, int docCount) {
        if (n >= docCount - MULTIVALUED_TAIL) {
            return List.of("a" + n, "b" + n);
        }
        return n % 5 == 0 ? null : List.of("s" + n);
    }

    /**
     * A result that is larger than one ES|QL page is streamed as several Arrow record batches, that the clients must read to
     * the end. A small page size makes the result span several pages without needing a lot of documents.
     * <p>
     * The numbers are chosen to be awkward for the Arrow encoding. Batches have 777 rows, and the last one is shorter, so that the
     * validity bitmaps, which pack rows by 8, never end on a byte boundary. Strings and booleans are null every 3 rows, and the
     * variable-sized strings have offsets that keep growing. The multivalued column is only multivalued in the last documents,
     * so in the last batch. As the schema is sent before the first batch, and can't change, the column must still be a list
     * in all batches.
     */
    public void testMultipleBatches() throws IOException {
        int docCount = 4_999;
        int pageSize = 777;
        indexGeneratedDocuments("arrow-interop-big", docCount);

        List<Integer> numbers = IntStream.range(0, docCount).boxed().toList();
        List<String> keywords = numbers.stream().map(ArrowInteropIT::generatedKeyword).toList();
        List<Boolean> booleans = numbers.stream().map(ArrowInteropIT::generatedBoolean).toList();
        List<List<String>> multivalues = numbers.stream().map(n -> generatedMultivalue(n, docCount)).toList();

        for (ArrowInteropContainer client : clients()) {
            String language = client.language().toString();
            Map<String, Object> result = fetch(
                client,
                "FROM arrow-interop-big | SORT n | KEEP n, k, b, mv | LIMIT " + docCount,
                pageSize(pageSize)
            );
            List<?> batches = (List<?>) result.get("batches");
            assertThat("Batches decoded by " + language, batches.size(), greaterThanOrEqualTo(Math.ceilDiv(docCount, pageSize)));
            for (Object batch : batches) {
                assertThat("Batch decoded by " + language, (Integer) batch, lessThanOrEqualTo(pageSize));
            }

            List<?> columns = decodedColumns(result, List.of(), Set.of(), client);
            assertEquals(
                "Types decoded by " + language,
                List.of("int32", "string", "bool", "list<string>"),
                columns.stream().map(c -> ((Map<?, ?>) c).get("type")).toList()
            );
            assertEquals("Numbers decoded by " + language, numbers, values(columns, 0));
            assertEquals("Keywords decoded by " + language, keywords, values(columns, 1));
            assertEquals("Booleans decoded by " + language, booleans, values(columns, 2));
            assertEquals("Multivalues decoded by " + language, multivalues, values(columns, 3));
        }
    }

    private static List<?> values(List<?> columns, int column) {
        return (List<?>) ((Map<?, ?>) columns.get(column)).get("values");
    }

    /** The {@code pragma} that sets the number of rows of ES|QL pages, and so of Arrow batches. */
    private static Map<String, Object> pageSize(int rows) {
        return Map.of("pragma", Map.of("page_size", rows), "accept_pragma_risks", true);
    }

    /** A request that fails has an error as its response, that the clients report instead of trying to read it as Arrow. */
    public void testErrorResponse() {
        for (ArrowInteropContainer client : clients()) {
            AssertionError error = expectThrows(AssertionError.class, () -> fetch(client, "FROM arrow-interop | KEEP missing"));
            assertThat("Error reported by " + client.language(), error.getMessage(), containsString("HTTP 400"));
            assertThat("Error reported by " + client.language(), error.getMessage(), containsString("Unknown column [missing]"));
        }
    }

    /**
     * Responses are compressed when the client accepts it, which the clients must undo before they decode the stream. The result
     * has several batches, so that the compressed stream is made of several chunks.
     */
    public void testCompression() throws IOException {
        int docCount = 4_999;
        indexGeneratedDocuments("arrow-interop-big", docCount);
        List<Integer> numbers = IntStream.range(0, docCount).boxed().toList();

        for (ArrowInteropContainer client : clients()) {
            for (String encoding : List.of("gzip", "deflate", "identity")) {
                String description = " by " + client.language() + " with Accept-Encoding: " + encoding;
                Map<String, Object> result = fetch(
                    client,
                    "FROM arrow-interop-big | SORT n | KEEP n | LIMIT " + docCount,
                    pageSize(777),
                    true,
                    Map.of("Accept-Encoding", encoding),
                    0
                );
                assertEquals(
                    "Content encoding seen" + description,
                    encoding.equals("identity") ? null : encoding,
                    result.get("contentEncoding")
                );
                assertThat("Batches decoded" + description, ((List<?>) result.get("batches")).size(), greaterThan(1));
                assertEquals("Numbers decoded" + description, numbers, values(decodedColumns(result, List.of(), Set.of(), client), 0));
            }
        }
    }

    private static String largeKeyword(int n) {
        return String.format(Locale.ROOT, "row-%07d-", n) + "abcdefghij".repeat(9);
    }

    /** Never a whole number, so that every client prints it with a decimal part. */
    private static double largeDouble(int n) {
        return n + 0.5;
    }

    /**
     * Creates an index of {@code count} documents with an integer {@code n}, a keyword {@code k} of about 100 bytes and a double
     * {@code d}.
     */
    private void indexLargeDocuments(String index, int count) throws IOException {
        Request request = new Request("PUT", "/" + index);
        request.setJsonEntity("""
            { "mappings": { "properties": {
              "n": { "type": "integer" },
              "k": { "type": "keyword" },
              "d": { "type": "double" }
            } } }""");
        assertOK(client().performRequest(request));

        for (int from = 0; from < count; from += 10_000) {
            StringBuilder bulk = new StringBuilder();
            for (int n = from; n < Math.min(count, from + 10_000); n++) {
                bulk.append("{\"index\": {}}\n{\"n\": ").append(n);
                bulk.append(", \"k\": \"").append(largeKeyword(n)).append("\", \"d\": ").append(largeDouble(n)).append("}\n");
            }
            request = new Request("POST", "/_bulk?index=" + index);
            request.setJsonEntity(bulk.toString());
            assertBulkSuccess(client().performRequest(request));
        }
        assertOK(client().performRequest(new Request("POST", "/" + index + "/_refresh")));
    }

    private static final String LARGE_QUERY = "FROM arrow-interop-large | SORT n | KEEP n, k, d | LIMIT " + LARGE_ROWS;

    /**
     * A result of tens of megabytes, with the default page size. It is much larger than what the network buffers hold, so the server
     * writes it while the client reads it, in many chunks and batches.
     */
    public void testLargeResult() throws IOException {
        indexLargeDocuments("arrow-interop-large", LARGE_ROWS);
        List<Integer> numbers = IntStream.range(0, LARGE_ROWS).boxed().toList();

        for (ArrowInteropContainer client : clients()) {
            String language = client.language().toString();
            Map<String, Object> result = fetch(client, LARGE_QUERY);
            assertThat("Batches decoded by " + language, ((List<?>) result.get("batches")).size(), greaterThan(1));

            List<?> columns = decodedColumns(result, List.of(), Set.of(), client);
            assertSameValues("Numbers decoded by " + language, numbers, values(columns, 0));
            assertSameValues(
                "Keywords decoded by " + language,
                numbers.stream().map(ArrowInteropIT::largeKeyword).toList(),
                values(columns, 1)
            );
            assertSameValues(
                "Doubles decoded by " + language,
                numbers.stream().map(ArrowInteropIT::largeDouble).toList(),
                values(columns, 2)
            );
        }
    }

    /** Like {@code assertEquals} on lists, but that doesn't print the lists, which are too large to be read. */
    private static void assertSameValues(String description, List<?> expected, List<?> actual) {
        assertEquals(description + ": number of values", expected.size(), actual.size());
        for (int i = 0; i < expected.size(); i++) {
            if (Objects.equals(expected.get(i), actual.get(i)) == false) {
                assertEquals(description + ": value at " + i, expected.get(i), actual.get(i));
            }
        }
    }

    /**
     * A client that stops reading and closes the connection while the server is still sending a large response. The server must
     * then release what it hasn't sent, which the circuit breaker check that is done after each test makes sure of, and still work.
     */
    public void testClientAbortsStream() throws Exception {
        indexLargeDocuments("arrow-interop-large", LARGE_ROWS);

        for (ArrowInteropContainer client : clients()) {
            String language = client.language().toString();
            Map<String, Object> result = fetch(client, LARGE_QUERY, Map.of(), true, Map.of(), 1);
            assertEquals("Client " + language + " aborted", true, result.get("aborted"));
            List<?> batches = (List<?>) result.get("batches");
            assertEquals("Batches read by " + language, 1, batches.size());
            assertThat("Rows read by " + language, (Integer) batches.get(0), lessThan(LARGE_ROWS));

            assertRequestBreakerEmpty();
            // The node still serves the same result to a client that reads it all
            Map<String, Object> full = fetch(client, LARGE_QUERY);
            assertEquals("Rows read by " + language, LARGE_ROWS, ((List<?>) full.get("batches")).stream().mapToInt(b -> (Integer) b).sum());
        }
    }

    /**
     * Compares what the clients decode with what ES|QL returns as JSON for the same query, on random data. Instead of a table of
     * expectations that says what Arrow should look like, the JSON response, which is much older and well tested, tells what the values
     * are. It checks the same things as the other tests, but over combinations that nobody thought of: random values for every type that
     * has a simple generator (see {@link ArrowRandomData}) in a random number of documents, that miss a field with a probability that
     * depends on the field, a random choice of the columns, in a random order, and a random number of rows per batch.
     * <p>
     * It is reproduced with the seed of the test, and the failures tell the parameters that were chosen.
     */
    public void testRandomDataAgainstJson() throws IOException {
        List<ArrowRandomData.Field> fields = new ArrayList<>(
            randomSubsetOf(randomIntBetween(1, ArrowRandomData.fields().size()), ArrowRandomData.fields())
        );
        Collections.shuffle(fields, random());
        int docCount = randomIntBetween(1, 1000);
        Map<String, Object> extraBody = randomBoolean() ? Map.of() : pageSize(randomIntBetween(1, docCount));
        indexRandomDocuments("arrow-interop-random", ArrowRandomData.fields(), docCount);
        String parameters = "fields "
            + fields.stream().map(ArrowRandomData.Field::name).toList()
            + ", "
            + docCount
            + " documents, "
            + extraBody;

        String query = "FROM arrow-interop-random | SORT id | KEEP "
            + fields.stream().map(ArrowRandomData.Field::name).collect(joining(", "))
            + " | LIMIT "
            + docCount;
        Request request = new Request("POST", "/_query?format=json");
        request.setJsonEntity(Strings.toString(JsonXContent.contentBuilder().startObject().field("query", query).endObject()));
        Map<String, Object> json = entityAsMap(client().performRequest(request));
        List<?> jsonColumns = (List<?>) json.get("columns");
        List<?> rows = (List<?>) json.get("values");
        assertEquals("Rows of the JSON response, with " + parameters, docCount, rows.size());

        // The values that are more exact than the ones of the columns, are in details that the clients only give if the test asks
        List<Map<String, Object>> wanted = fields.stream()
            .map(f -> f.arrowDetail().equals("values") ? Map.<String, Object>of() : Map.<String, Object>of(f.arrowDetail(), List.of()))
            .toList();
        for (ArrowInteropContainer client : clients()) {
            Map<String, Object> result = fetch(client, query, extraBody);
            String description = " decoded by " + client.language() + ", with " + parameters;
            assertEquals("Rows" + description, docCount, ((List<?>) result.get("batches")).stream().mapToInt(b -> (Integer) b).sum());
            List<?> columns = decodedColumns(result, wanted, Set.of(), client);
            assertEquals("Columns" + description, fields.size(), columns.size());

            for (int i = 0; i < fields.size(); i++) {
                ArrowRandomData.Field field = fields.get(i);
                Map<?, ?> column = (Map<?, ?>) columns.get(i);
                String columnDescription = "Column [" + field.name() + "]" + description;
                assertEquals("Name of " + columnDescription, field.name(), column.get("name"));
                assertEquals(
                    "Type in the JSON response, " + columnDescription,
                    field.elasticType(),
                    ((Map<?, ?>) jsonColumns.get(i)).get("type")
                );
                assertEquals(
                    "ES|QL type of " + columnDescription,
                    field.elasticType(),
                    ((Map<?, ?>) column.get("metadata")).get("elastic:type")
                );

                // A column that is a list in Arrow has a list for every row, while JSON has a scalar for a single value
                boolean list = ((String) column.get("type")).startsWith("list<");
                int jsonColumn = i;
                List<Object> expected = rows.stream()
                    .map(row -> comparable(((List<?>) row).get(jsonColumn), list, field.fromJson()))
                    .toList();
                List<Object> actual = ((List<?>) column.get(field.arrowDetail())).stream()
                    .map(value -> comparable(value, false, field.fromArrow()))
                    .toList();
                assertSameValues(columnDescription, expected, actual);
            }
        }
    }

    /** A null, a scalar or a list of values as a comparable value: the list of the values if it is one, or if it must be one. */
    private static Object comparable(Object value, boolean mustBeList, Function<Object, Object> convert) {
        if (value == null) {
            return null;
        }
        if (value instanceof List<?> values) {
            return values.stream().map(convert).toList();
        }
        return mustBeList ? List.of(convert.apply(value)) : convert.apply(value);
    }

    /**
     * Creates an index of documents {@code 0..count-1} that have an {@code id}, and random values for the fields, each missing from a
     * proportion of the documents that is chosen for the field.
     */
    private void indexRandomDocuments(String index, List<ArrowRandomData.Field> fields, int count) throws IOException {
        StringBuilder mapping = new StringBuilder("{ \"mappings\": { \"properties\": { \"id\": { \"type\": \"integer\" }");
        Map<String, Double> missing = new LinkedHashMap<>();
        for (ArrowRandomData.Field field : fields) {
            mapping.append(", \"").append(field.name()).append("\": ").append(field.mapping());
            missing.put(field.name(), randomFrom(0.0, 0.1, 0.5, 0.9, 1.0));
        }
        Request request = new Request("PUT", "/" + index);
        request.setJsonEntity(mapping.append(" } } }").toString());
        assertOK(client().performRequest(request));

        StringBuilder bulk = new StringBuilder();
        for (int n = 0; n < count; n++) {
            Map<String, Object> document = new LinkedHashMap<>();
            document.put("id", n);
            for (ArrowRandomData.Field field : fields) {
                Object value = field.generate().get();
                if (value != null && randomDouble() >= missing.get(field.name())) {
                    document.put(field.name(), value);
                }
            }
            bulk.append("{\"index\": {}}\n").append(Strings.toString(JsonXContent.contentBuilder().map(document))).append('\n');
        }
        request = new Request("POST", "/_bulk?index=" + index + "&refresh=true");
        request.setJsonEntity(bulk.toString());
        assertBulkSuccess(client().performRequest(request));
    }

    /** A bulk request that has failing items still returns HTTP 200, which would silently drop test documents. */
    private static void assertBulkSuccess(Response response) throws IOException {
        assertOK(response);
        Map<String, Object> body = entityAsMap(response);
        assertEquals(body.toString(), false, body.get("errors"));
    }

    /**
     * Creates an index with documents {@code 0..count-1}, that have an integer {@code n}, and a keyword {@code k}, a boolean {@code b}
     * and a keyword with possibly many values {@code mv} that are absent for some documents.
     */
    private void indexGeneratedDocuments(String index, int count) throws IOException {
        Request request = new Request("PUT", "/" + index);
        request.setJsonEntity("""
            { "mappings": { "properties": {
              "n": { "type": "integer" },
              "k": { "type": "keyword" },
              "b": { "type": "boolean" },
              "mv": { "type": "keyword" }
            } } }""");
        assertOK(client().performRequest(request));

        StringBuilder bulk = new StringBuilder();
        for (int n = 0; n < count; n++) {
            bulk.append("{\"index\": {}}\n{\"n\": ").append(n);
            if (generatedKeyword(n) != null) {
                bulk.append(", \"k\": \"").append(generatedKeyword(n)).append('"');
            }
            if (generatedBoolean(n) != null) {
                bulk.append(", \"b\": ").append(generatedBoolean(n));
            }
            List<String> multivalue = generatedMultivalue(n, count);
            if (multivalue != null) {
                bulk.append(", \"mv\": [").append(multivalue.stream().map(v -> '"' + v + '"').collect(joining(", "))).append(']');
            }
            bulk.append("}\n");
        }
        request = new Request("POST", "/_bulk?index=" + index + "&refresh=true");
        request.setJsonEntity(bulk.toString());
        assertBulkSuccess(client().performRequest(request));
    }

    /**
     * Runs the query with every Arrow client, and checks that the columns they decoded are the expected ones.
     *
     * @param expectedColumns name of the resource {@code expected/<name>.json}, a JSON array of the expected columns
     *                        in the format printed by the clients
     */
    private void assertColumns(String query, String expectedColumns) throws IOException {
        assertColumns(query, expectedColumns, Set.of());
    }

    /**
     * Same, where the values of the columns named in {@code opaque} are not compared, as their encoding is an implementation
     * detail. Instead, the column is compared with a list of booleans that tell for each row if it has a non-empty value, followed
     * by {@code "not distinct"} if some values are equal.
     */
    private void assertColumns(String query, String expectedColumns, Set<String> opaque) throws IOException {
        assertColumns(query, expectedColumns(expectedColumns), opaque, Map.of(), null);
    }

    /**
     * Same, with additional fields in the request body, and the number of rows that each batch is expected to have
     * ({@code null} to ignore that).
     */
    private void assertColumns(
        String query,
        List<?> expected,
        Set<String> opaque,
        Map<String, Object> extraBody,
        @Nullable List<Integer> expectedBatches
    ) throws IOException {
        for (ArrowInteropContainer client : clients()) {
            Map<String, Object> result = fetch(client, query, extraBody);
            if (expectedBatches != null) {
                assertEquals("Rows in the batches decoded by " + client.language(), expectedBatches, result.get("batches"));
            }
            assertEquals("Columns decoded by " + client.language(), expected, decodedColumns(result, expected, opaque, client));
        }
    }

    /** The expected columns of a scenario, parsed the same way as the clients' output, so that numbers have the same Java types. */
    private static List<?> expectedColumns(String name) throws IOException {
        List<?> expected = (List<?>) parseJson("{\"columns\":" + resource("expected/" + name + ".json") + "}").get("columns");
        return expected.stream().map(ArrowInteropIT::parseJsonValues).toList();
    }

    /**
     * The columns that a client decoded, ready to be compared to the expected ones. Before that, it checks what does not depend
     * on the scenario:
     * <ul>
     * <li>every column has as many values as the batches have rows;</li>
     * <li>the number of nulls that the stream declares for a column is the number of nulls that the client found in its values.</li>
     * </ul>
     *
     * @param expected the expected columns, which tell what optional details to keep
     * @param opaque names of the columns whose values are not compared, see {@link #assertColumns(String, String, Set)}
     */
    private static List<?> decodedColumns(Map<String, Object> result, List<?> expected, Set<String> opaque, ArrowInteropContainer client) {
        int rows = ((List<?>) result.get("batches")).stream().mapToInt(b -> (Integer) b).sum();
        List<?> actual = (List<?>) result.get("columns");
        List<Object> columns = new ArrayList<>(actual.size());
        for (int i = 0; i < actual.size(); i++) {
            Map<Object, Object> column = new LinkedHashMap<>((Map<?, ?>) actual.get(i));
            String description = "Column [" + column.get("name") + "] decoded by " + client.language();
            List<?> values = (List<?>) column.get("values");
            assertEquals(description + ": rows in the batches and values", rows, values.size());
            assertEquals(
                description + ": nulls declared by the stream and found in the values",
                values.stream().filter(Objects::isNull).count(),
                ((Number) column.remove("nullCount")).longValue()
            );

            Map<?, ?> expectedColumn = i < expected.size() ? (Map<?, ?>) expected.get(i) : Map.of();
            for (String detail : OPTIONAL_DETAILS) {
                if (expectedColumn.containsKey(detail) == false) {
                    column.remove(detail);
                }
            }
            columns.add(parseJsonValues(opaqueValues(column, opaque)));
        }
        return columns;
    }

    /** Binary values are decoded as {@code {"base64": "..."}}. */
    private static boolean isNonEmptyBinary(Object value) {
        return value instanceof Map<?, ?> map && map.get("base64") instanceof String base64 && base64.isEmpty() == false;
    }

    /** Values of columns tagged with the {@code arrow.json} extension are JSON text, which is compared as parsed JSON. */
    private static Object parseJsonValues(Object column) {
        Map<?, ?> map = (Map<?, ?>) column;
        if ((map.get("metadata") instanceof Map<?, ?> metadata && "arrow.json".equals(metadata.get("ARROW:extension:name"))) == false) {
            return column;
        }
        Map<Object, Object> copy = new LinkedHashMap<>(map);
        copy.put("values", ((List<?>) map.get("values")).stream().map(v -> v == null ? null : parseJsonUnchecked((String) v)).toList());
        return copy;
    }

    /**
     * Parses a JSON object, or the array of a nested parent, and fails if anything follows it: a client parsing the whole cell would
     * reject that.
     */
    private static Object parseJsonUnchecked(String json) {
        try (XContentParser parser = JsonXContent.jsonXContent.createParser(XContentParserConfiguration.EMPTY, json)) {
            Object result = parser.nextToken() == XContentParser.Token.START_ARRAY ? parser.list() : parser.map();
            assertNull("Unexpected content after the JSON object in " + json, parser.nextToken());
            return result;
        } catch (IOException e) {
            throw new AssertionError("Invalid JSON: " + json, e);
        }
    }

    private static Object opaqueValues(Object column, Set<String> names) {
        Map<?, ?> map = (Map<?, ?>) column;
        if (names.contains(map.get("name")) == false) {
            return column;
        }
        List<?> values = (List<?>) map.get("values");
        List<Object> summary = new ArrayList<>(values.stream().map(ArrowInteropIT::isNonEmptyBinary).toList());
        if (values.stream().filter(Objects::nonNull).distinct().count() != values.stream().filter(Objects::nonNull).count()) {
            summary.add("not distinct");
        }
        Map<Object, Object> copy = new LinkedHashMap<>(map);
        copy.put("values", summary);
        return copy;
    }

    /** Runs the query with the given Arrow client, and returns the JSON it printed. */
    private Map<String, Object> fetch(ArrowInteropContainer client, String query) throws IOException {
        return fetch(client, query, Map.of());
    }

    /** Same, with additional fields in the request body. */
    private Map<String, Object> fetch(ArrowInteropContainer client, String query, Map<String, Object> extraBody) throws IOException {
        return fetch(client, query, extraBody, true);
    }

    /** Same, optionally leaving the {@code format} parameter out so that the format is chosen from the {@code Accept} header only. */
    private Map<String, Object> fetch(ArrowInteropContainer client, String query, Map<String, Object> extraBody, boolean formatParam)
        throws IOException {
        return fetch(client, query, extraBody, formatParam, Map.of(), 0);
    }

    /** Same, with additional request headers, and the number of batches after which the client closes the connection, if not 0. */
    private Map<String, Object> fetch(
        ArrowInteropContainer client,
        String query,
        Map<String, Object> extraBody,
        boolean formatParam,
        Map<String, String> headers,
        int abortAfterBatches
    ) throws IOException {
        String url = "http://" + ArrowInteropContainer.HOST_ADDRESS + ":" + httpPort() + "/_query" + (formatParam ? "?format=arrow" : "");
        String body = Strings.toString(
            JsonXContent.contentBuilder().startObject().field("query", query).mapContents(extraBody).endObject()
        );
        return parseJson(client.fetch(url, body, headers, abortAfterBatches));
    }

    private static int httpPort() {
        String address = cluster.getHttpAddresses().split(",")[0];
        return Integer.parseInt(address.substring(address.lastIndexOf(':') + 1));
    }

    private static Map<String, Object> parseJson(String json) throws IOException {
        return XContentHelper.convertToMap(JsonXContent.jsonXContent, json, false);
    }

    private static String resource(String name) throws IOException {
        try (InputStream in = ArrowInteropIT.class.getResourceAsStream("/arrow-interop/" + name)) {
            assertNotNull("Missing resource " + name, in);
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        }
    }
}
