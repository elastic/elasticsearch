/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.qa.single_node;

import com.carrotsearch.randomizedtesting.annotations.ThreadLeakFilters;

import org.apache.http.entity.ContentType;
import org.apache.http.entity.StringEntity;
import org.apache.http.util.EntityUtils;
import org.elasticsearch.Build;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.RestApiVersion;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.TestClustersThreadFilter;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xpack.esql.CsvTestsDataLoader;
import org.elasticsearch.xpack.esql.EsqlStreamTestUtils;
import org.elasticsearch.xpack.esql.action.EsqlCapabilities;
import org.elasticsearch.xpack.esql.qa.rest.EsqlSpecTestCase;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.IntStream;

import static org.elasticsearch.xpack.esql.EsqlStreamTestUtils.parseNdjson;
import static org.elasticsearch.xpack.esql.EsqlStreamTestUtils.tolerateDefaultLimitWarning;
import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assume.assumeTrue;

@ThreadLeakFilters(filters = TestClustersThreadFilter.class)
public class EsqlStreamQueryIT extends ESRestTestCase {

    @ClassRule
    public static ElasticsearchCluster cluster = Clusters.testCluster(spec -> spec.plugin("inference-service-test"));

    @BeforeClass
    public static void disableForReleaseBuilds() {
        assumeTrue("ES|QL streaming is not available in release builds yet", Build.current().isSnapshot());
    }

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    @Before
    @After
    public void assertRequestBreakerEmpty() throws Exception {
        EsqlSpecTestCase.assertRequestBreakerEmpty();
    }

    private static final Pattern RANDOMIZED_RUNNER_SUFFIX_AT_END = Pattern.compile("(?:\\s+\\{[^}]*\\})+$");

    private String viewNameForTest(String prefix) {
        return prefix + RANDOMIZED_RUNNER_SUFFIX_AT_END.matcher(getTestName()).replaceFirst("").toLowerCase(Locale.ROOT);
    }

    private static final String INDEX = "stream-test";

    @Before
    public void initIndex() throws IOException {
        Request createIndex = new Request("PUT", "/" + INDEX);
        createIndex.setJsonEntity("""
            {
              "mappings": {
                "properties": {
                  "value":        { "type": "integer" },
                  "description":  { "type": "keyword" },
                  "sparse_field": { "type": "keyword" },
                  "noidx_field":  { "type": "keyword", "index": false, "doc_values": false },
                  "agg_field":    { "type": "aggregate_metric_double", "metrics": ["min", "max", "sum", "value_count"] }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex));

        Request bulk = new Request("POST", "/_bulk?index=" + INDEX + "&refresh=true");
        bulk.setJsonEntity("""
            {"index": {"_id": "1"}}
            {"value": 1, "description": "number one", "noidx_field": "a", \
            "agg_field": {"min": 1.0, "max": 3.0, "sum": 10.0, "value_count": 5}}
            {"index": {"_id": "2"}}
            {"value": 2, "description": "number two", "noidx_field": "b", \
            "agg_field": {"min": 2.0, "max": 6.0, "sum": 20.0, "value_count": 6}}
            {"index": {"_id": "3"}}
            {"value": 3, "noidx_field": "c", \
            "agg_field": {"min": 3.0, "max": 9.0, "sum": 30.0, "value_count": 7}}
            {"index": {"_id": "4"}}
            {"value": 4, "description": "number four", "noidx_field": "d", \
            "agg_field": {"min": 4.0, "max": 12.0, "sum": 40.0, "value_count": 8}}
            """);
        assertOK(client().performRequest(bulk));
    }

    public void testFramingAndFooter() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value"}
            """);

        Map<String, Object> columnsLine = streamed.header();
        assertThat(columnsLine, hasKey("columns"));
        assertThat(columnsLine, not(hasKey("values")));
        assertThat(columnsLine, not(hasKey("took")));
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> columns = (List<Map<String, Object>>) columnsLine.get("columns");
        assertThat(columns, hasSize(1));
        assertThat(columns.get(0).get("name"), equalTo("value"));
        assertThat(columns.get(0).get("type"), equalTo("integer"));

        assertThat(
            "every row must be its own line, as a bare array of values",
            streamed.rows(),
            equalTo(List.of(List.of(1), List.of(2), List.of(3), List.of(4)))
        );
        assertThat("expected the columns line, one line per row and the last line", streamed.lines(), hasSize(6));

        Map<String, Object> footer = streamed.footer();
        assertThat(footer, hasKey("took"));
        assertThat(footer.get("took"), instanceOf(Number.class));
        assertThat(footer, hasKey("is_partial"));
        assertThat(footer.get("is_partial"), equalTo(false));
        assertThat("a result that was sent whole is complete", footer.get("complete"), equalTo(true));
        assertThat("a complete result has no rows left to read", footer, not(hasKey("next_offset")));
        assertThat(footer, not(hasKey("columns")));
        assertThat(footer, not(hasKey("values")));
        assertThat(footer, not(hasKey("error")));
        assertThat(footer, not(hasKey("_clusters")));
        assertThat("profile must be absent when not requested", footer, not(hasKey("profile")));
    }

    public void testDropNullColumns() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value, description, sparse_field"}
            """, "drop_null_columns=true");

        Map<String, Object> header = streamed.header();
        assertThat(header, hasKey("all_columns"));
        assertThat(header, hasKey("columns"));
        assertThat(header, not(hasKey("values")));

        List<Map<String, Object>> allColumns = columnList(header, "all_columns");
        List<Map<String, Object>> trimmedColumns = columnList(header, "columns");

        assertThat("all_columns should list all three fields", allColumns, hasSize(3));
        assertThat("sparse_field should be dropped, leaving two columns", trimmedColumns, hasSize(2));
        assertFalse("sparse_field must not appear in trimmed columns", columnNames(header, "columns").contains("sparse_field"));

        assertThat("expected a row per document", streamed.rows(), hasSize(4));
        for (List<Object> row : streamed.rows()) {
            assertThat("row width must match trimmed column count", row.size(), equalTo(trimmedColumns.size()));
        }
    }

    public void testDropNullColumnsNoIndexFields() throws IOException {
        assertNoColumnTrimmed("{\"query\": \"FROM stream-test | STATS c = COUNT(*)\"}", "c");
        assertNoColumnTrimmed("{\"query\": \"ROW x = 1\"}", "x");
    }

    public void testDropNullColumnsViewOverRowKeepsColumn() throws IOException {
        String viewName = viewNameForTest("test-view-row-");
        Request createView = new Request("PUT", "/_query/view/" + viewName);
        createView.setJsonEntity("{\"query\": \"ROW f = 1\"}");
        try {
            client().performRequest(createView);
            assertNoColumnTrimmed(streamBody("FROM " + viewName), "f");
        } finally {
            try {
                client().performRequest(new Request("DELETE", "/_query/view/" + viewName));
            } catch (ResponseException ignore) {}
        }
    }

    public void testDropNullColumnsUnionOfIndexViewAndSubqueryDropsNothing() throws IOException {
        Request createIndex2 = new Request("PUT", "/stream-test-2");
        createIndex2.setJsonEntity("""
            {
              "mappings": {
                "properties": {
                  "value":        { "type": "integer" },
                  "sparse_field": { "type": "keyword" }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex2));
        Request bulk2 = new Request("POST", "/_bulk?index=stream-test-2&refresh=true");
        bulk2.setJsonEntity("""
            {"index": {}}
            {"value": 10}
            """);
        assertOK(client().performRequest(bulk2));

        Request createIndex3 = new Request("PUT", "/stream-test-3");
        createIndex3.setJsonEntity("""
            {
              "mappings": {
                "properties": {
                  "value":        { "type": "integer" }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex3));
        Request bulk3 = new Request("POST", "/_bulk?index=stream-test-3&refresh=true");
        bulk3.setJsonEntity("""
            {"index": {}}
            {"value": 20}
            """);
        assertOK(client().performRequest(bulk3));

        assertUnionDropsNothing("row-view", "ROW f1 = 1", "f1", 1);
        assertUnionDropsNothing("from-eval-view", "FROM stream-test-3 | EVAL f2 = 2", "f2", 2);
    }

    private void assertUnionDropsNothing(String viewSuffix, String viewBody, String viewColumn, Object viewColumnValue) throws IOException {
        String viewName = viewNameForTest("test-union-view-" + viewSuffix + "-");
        Request createView = new Request("PUT", "/_query/view/" + viewName);
        createView.setJsonEntity("{\"query\": \"" + viewBody.replace("\"", "\\\"") + "\"}");
        try {
            client().performRequest(createView);
            String query = "FROM stream-test, (FROM " + viewName + "), (FROM stream-test-2)" + " | KEEP value, sparse_field, " + viewColumn;
            Streamed streamed = stream(streamBody(query), "drop_null_columns=true");
            Map<String, Object> header = streamed.header();
            assertThat("header must contain all_columns", header, hasKey("all_columns"));
            assertThat("header must contain columns", header, hasKey("columns"));
            List<String> allNames = columnNames(header, "all_columns");
            List<String> trimmedNames = columnNames(header, "columns");
            assertTrue(viewColumn + " (view column) must survive in columns", trimmedNames.contains(viewColumn));
            assertTrue(
                "sparse_field must survive: union queries skip the probe entirely, so no dropping occurs",
                trimmedNames.contains("sparse_field")
            );
            assertEquals("columns must equal all_columns: nothing is dropped for union-sourced queries", allNames, trimmedNames);

            List<List<Object>> allRows = streamed.rows();
            int valueIdx = trimmedNames.indexOf("value");
            List<Object> values = allRows.stream().map(row -> row.get(valueIdx)).toList();
            assertThat("rows from the stream-test index branch must reach the stream", values, hasItem(1));
            assertThat("the (FROM stream-test-2) subquery branch must contribute its document", values, hasItem(10));
            int viewColIdx = trimmedNames.indexOf(viewColumn);
            List<Object> viewColValues = allRows.stream().map(row -> row.get(viewColIdx)).toList();
            assertThat("the view branch must contribute its row", viewColValues, hasItem(viewColumnValue));
        } finally {
            try {
                client().performRequest(new Request("DELETE", "/_query/view/" + viewName));
            } catch (ResponseException ignore) {}
        }
    }

    public void testErrorFraming() throws IOException {
        ResponseException re = expectThrows(ResponseException.class, () -> EsqlStreamTestUtils.rawStream(client(), """
            {"query": "FROM stream-test | EVAL x = unknown_function(value)"}
            """));

        String contentType = re.getResponse().getEntity().getContentType().getValue();
        assertThat(contentType, containsString("application/x-ndjson"));

        List<Object> lines = parseNdjson(re.getResponse());
        assertThat("error response should be a single NDJSON line", lines, hasSize(1));

        @SuppressWarnings("unchecked")
        Map<String, Object> errorLine = (Map<String, Object>) lines.get(0);
        assertThat(errorLine, hasKey("error"));
        assertThat(errorLine, hasKey("status"));
        @SuppressWarnings("unchecked")
        Map<String, Object> error = (Map<String, Object>) errorLine.get("error");
        assertThat(error, hasKey("type"));
        assertThat(error.get("type"), equalTo("verification_exception"));
        assertThat(error, hasKey("reason"));
        assertThat(error.get("reason"), notNullValue());
        assertThat(
            "status in error line must match HTTP response status",
            errorLine.get("status"),
            equalTo(re.getResponse().getStatusLine().getStatusCode())
        );

        assertThat("pre-header error line must carry took", errorLine, hasKey("took"));
        assertThat("took must be non-negative", (int) errorLine.get("took"), greaterThan(-1));
        assertThat("pre-header error line must carry warnings", errorLine, hasKey("warnings"));
        assertThat("an error is never complete", errorLine.get("complete"), equalTo(false));
        assertThat("nothing is stored, so there are no rows to read later", errorLine, not(hasKey("next_offset")));
        assertThat("root_cause must be present (standard ES error shape)", error, hasKey("root_cause"));
        assertThat(errorLine, not(hasKey("documents_found")));
        assertThat(errorLine, not(hasKey("values_loaded")));
        assertThat(errorLine, not(hasKey("rows_emitted")));

        Request syncRequest = new Request("POST", "/_query");
        syncRequest.setJsonEntity("{\"query\": \"FROM stream-test | EVAL x = unknown_function(value)\"}");
        ResponseException syncRe = expectThrows(ResponseException.class, () -> client().performRequest(syncRequest));
        @SuppressWarnings("unchecked")
        Map<String, Object> syncBody = (Map<String, Object>) entityAsMap(syncRe.getResponse()).get("error");
        assertThat("streaming error type must match sync", error.get("type"), equalTo(syncBody.get("type")));
        @SuppressWarnings("unchecked")
        Map<String, Object> streamRoot = ((List<Map<String, Object>>) error.get("root_cause")).get(0);
        @SuppressWarnings("unchecked")
        Map<String, Object> syncRoot = ((List<Map<String, Object>>) syncBody.get("root_cause")).get(0);
        assertThat("streaming root_cause type must match sync", streamRoot.get("type"), equalTo(syncRoot.get("type")));
        assertThat("streaming root_cause reason must match sync", streamRoot.get("reason"), equalTo(syncRoot.get("reason")));
    }

    public void testBatchSizeRejected() {
        ResponseException re = expectThrows(
            ResponseException.class,
            containsString("[batch_size]"),
            () -> EsqlStreamTestUtils.rawStream(client(), "{\"query\": \"FROM stream-test | LIMIT 1\"}", "batch_size=10")
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testFormatMustBeNdjson() throws IOException {
        ResponseException re = expectThrows(
            ResponseException.class,
            containsString("ndjson"),
            () -> EsqlStreamTestUtils.rawStream(client(), "{\"query\": \"FROM stream-test | LIMIT 1\"}", "format=csv")
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));

        Response response = EsqlStreamTestUtils.rawStream(client(), "{\"query\": \"FROM stream-test | LIMIT 1\"}", "format=ndjson");
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
    }

    public void testAcceptHeaderMustAllowNdjson() throws IOException {
        Request request = new Request("POST", "/_query/stream");
        request.setJsonEntity("{\"query\": \"FROM stream-test | LIMIT 1\"}");
        tolerateDefaultLimitWarning(request);
        request.setOptions(request.getOptions().toBuilder().addHeader("Accept", "text/csv"));
        ResponseException re = expectThrows(ResponseException.class, () -> client().performRequest(request));
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));

        Request accepted = new Request("POST", "/_query/stream");
        accepted.setJsonEntity("{\"query\": \"FROM stream-test | LIMIT 1\"}");
        tolerateDefaultLimitWarning(accepted);
        accepted.setOptions(accepted.getOptions().toBuilder().addHeader("Accept", "application/x-ndjson"));
        assertThat(client().performRequest(accepted).getStatusLine().getStatusCode(), equalTo(200));
    }

    public void testAcceptRestCompatibleNdjson() throws IOException {
        int major = RestApiVersion.current().major;
        Request request = new Request("POST", "/_query/stream");
        request.setEntity(
            new StringEntity(
                "{\"query\": \"FROM stream-test | LIMIT 1\"}",
                ContentType.parse("application/vnd.elasticsearch+json;compatible-with=" + major)
            )
        );
        tolerateDefaultLimitWarning(request);
        request.setOptions(
            request.getOptions().toBuilder().addHeader("Accept", "application/vnd.elasticsearch+x-ndjson;compatible-with=" + major)
        );
        Response response = client().performRequest(request);
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
        assertThat(response.getEntity().getContentType().getValue(), containsString("ndjson"));
    }

    public void testStreamingParametersRemovedFromQueryEndpoint() {
        Request request = new Request("POST", "/_query?streaming=true&format=ndjson");
        request.setJsonEntity("{\"query\": \"FROM stream-test | LIMIT 1\"}");
        ResponseException re = expectThrows(ResponseException.class, containsString("[streaming]"), () -> client().performRequest(request));
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testColumnarRejected() {
        ResponseException re = expectThrows(
            ResponseException.class,
            containsString("columnar"),
            () -> EsqlStreamTestUtils.rawStream(client(), "{\"query\": \"FROM stream-test | LIMIT 1\", \"columnar\": true}")
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testMaxRowsEndsTheResponse() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value", "max_rows": 2}
            """);

        assertThat(streamed.rows(), equalTo(List.of(List.of(1), List.of(2))));
        Map<String, Object> footer = streamed.footer();
        assertThat("rows were left unsent", footer.get("complete"), equalTo(false));
        assertThat("the rows that were not sent are not stored, so they cannot be read", footer, not(hasKey("next_offset")));
        assertThat(footer.get("status"), equalTo(200));
        assertThat(footer, hasKey("took"));
        assertThat(footer, not(hasKey("error")));
        assertThat("the query did not finish, so there are no statistics", footer, not(hasKey("documents_found")));
    }

    public void testMaxRowsAtLeastTheResultSizeIsComplete() throws IOException {
        for (int maxRows : new int[] { 4, 5, 1000 }) {
            Streamed streamed = stream(
                "{\"query\": \"FROM stream-test | SORT value | LIMIT 100 | KEEP value\", \"max_rows\": " + maxRows + "}"
            );

            assertThat("max_rows " + maxRows, streamed.rows(), hasSize(4));
            assertThat("max_rows " + maxRows, streamed.footer().get("complete"), equalTo(true));
            assertThat("max_rows " + maxRows, streamed.footer(), not(hasKey("next_offset")));
        }
    }

    public void testMaxRowsZeroReturnsOnlyTheColumnsAndTheLastLine() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value", "max_rows": 0}
            """);

        assertThat(streamed.lines(), hasSize(2));
        assertThat(streamed.header(), hasKey("columns"));
        assertThat(streamed.footer().get("complete"), equalTo(false));
        assertThat(streamed.footer(), not(hasKey("next_offset")));
    }

    public void testMaxBytesEndsTheResponseBetweenRows() throws IOException {
        // The columns line alone is larger than 1 byte, but the first row is always written.
        for (String maxBytes : new String[] { "1", "\"1b\"" }) {
            Streamed streamed = stream(
                "{\"query\": \"FROM stream-test | SORT value | LIMIT 100 | KEEP value\", \"max_bytes\": " + maxBytes + "}"
            );

            assertThat("max_bytes " + maxBytes, streamed.rows(), equalTo(List.of(List.of(1))));
            assertThat("max_bytes " + maxBytes, streamed.footer().get("complete"), equalTo(false));
            assertThat("max_bytes " + maxBytes, streamed.footer(), not(hasKey("next_offset")));
        }
    }

    public void testMaxBytesLargerThanTheResultIsComplete() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value", "max_bytes": "1mb"}
            """);

        assertThat(streamed.rows(), hasSize(4));
        assertThat(streamed.footer().get("complete"), equalTo(true));
        assertThat(streamed.footer(), not(hasKey("next_offset")));
    }

    public void testStoreNoneIsAccepted() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value", "store": "none"}
            """);

        assertThat(streamed.rows(), hasSize(4));
        assertThat(streamed.footer().get("complete"), equalTo(true));
        assertThat("nothing is stored, so there is no stream to read later", streamed.header(), not(hasKey("stream_id")));
    }

    public void testUnknownStoreIsRejected() {
        assertStreamRejected(
            "{\"query\": \"FROM stream-test | LIMIT 1\", \"store\": \"bogus\"}",
            "[store] must be one of [none, overflow, all], got [bogus]"
        );
    }

    public void testInvalidLimitsAreRejected() {
        assertStreamRejected(
            "{\"query\": \"FROM stream-test | LIMIT 1\", \"max_rows\": -1}",
            "[max_rows] must be greater than or equal to 0"
        );
        assertStreamRejected("{\"query\": \"FROM stream-test | LIMIT 1\", \"max_bytes\": 0}", "[max_bytes] must be greater than 0");
        assertStreamRejected("{\"query\": \"FROM stream-test | LIMIT 1\", \"max_bytes\": \"-1b\"}", "max_bytes");
    }

    public void testLimitsAreNotAcceptedOnTheQueryEndpoints() throws IOException {
        for (String endpoint : new String[] { "/_query", "/_query/async" }) {
            for (String field : new String[] { "\"max_rows\": 1", "\"max_bytes\": 1", "\"store\": \"none\"" }) {
                Request request = new Request("POST", endpoint);
                request.setJsonEntity("{\"query\": \"FROM stream-test | LIMIT 1\", " + field + "}");
                ResponseException re = expectThrows(ResponseException.class, () -> client().performRequest(request));
                assertThat(endpoint + " " + field, re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
                assertThat(endpoint + " " + field, EntityUtils.toString(re.getResponse().getEntity()), containsString("unknown field"));
            }
        }
    }

    /**
     * Ending a response at a limit must stop the query, not just the response: the connection stays open, so nothing else
     * would. With a small page size the result is many pages, so the query is still producing when the limit is reached.
     */
    public void testQueryStopsWhenTheResponseEndsAtALimit() throws Exception {
        indexManyDocs(5000);

        // 5 rows falls inside the first page of 10 rows; 10 rows fills it exactly and the next page shows there is more.
        for (int maxRows : new int[] { 5, 10 }) {
            Streamed streamed = stream(
                "{\"query\": \"FROM stream-many | KEEP v | LIMIT 5000\", \"max_rows\": "
                    + maxRows
                    + ", \"pragma\": {\"page_size\": 10}, \"accept_pragma_risks\": true}"
            );

            assertThat("max_rows " + maxRows, streamed.rows(), hasSize(maxRows));
            assertThat("max_rows " + maxRows, streamed.footer().get("complete"), equalTo(false));
            assertThat("max_rows " + maxRows, streamed.footer(), not(hasKey("next_offset")));
            assertBusy(() -> assertThat("the streaming query must have been cancelled", runningStreamTasks(), equalTo(0)));
        }
    }

    /**
     * The last line of a response that ended inside a page is built while the page is written to the HTTP channel, so it must
     * still carry the warnings the query raised when it was planned. The query folds a failing conversion while it is planned,
     * which raises a warning. The same warnings are also sent as HTTP warning headers, which the request allows explicitly.
     */
    @SuppressWarnings("unchecked")
    public void testLimitFooterKeepsWarningsWhenTheLimitIsInsideAPage() throws Exception {
        indexManyDocs(100);

        Response response = EsqlStreamTestUtils.rawStream(
            client(),
            "{\"query\": \"FROM stream-many | EVAL x = TO_INT(\\\"a\\\") | KEEP v, x\", \"max_rows\": 5, "
                + "\"pragma\": {\"page_size\": 10}, \"accept_pragma_risks\": true}",
            // The header form of a warning escapes the quotes, so the text is matched loosely.
            warnings -> warnings.stream()
                .anyMatch(w -> w.contains("evaluation of [TO_INT(") == false && w.contains("Cannot parse number [a]") == false)
        );
        Streamed streamed = new Streamed(parseNdjson(response));

        assertThat(streamed.rows(), hasSize(5));
        assertThat(streamed.footer().get("complete"), equalTo(false));
        assertThat(streamed.footer(), not(hasKey("next_offset")));
        assertTrue(
            "the footer must carry the warning raised while planning: " + streamed.footer().get("warnings"),
            ((List<String>) streamed.footer().get("warnings")).stream().anyMatch(w -> w.contains("evaluation of [TO_INT(\"a\")] failed"))
        );
        assertBusy(() -> assertThat("the streaming query must have been cancelled", runningStreamTasks(), equalTo(0)));
    }

    /**
     * With {@code store} {@code none} no page is kept, so the query is not capped to the default limit of 1000 rows: every row of
     * a query with no LIMIT reaches the client, and no default limit warning is raised. The query has no pipeline breaker, so it
     * must still run as a coordinator plan over a data node plan.
     */
    @SuppressWarnings("unchecked")
    public void testStoreNoneReturnsMoreThanTheDefaultLimit() throws Exception {
        indexManyDocs(5000);

        Streamed streamed = stream("{\"query\": \"FROM stream-many | KEEP v\"}");

        assertThat(streamed.rows(), hasSize(5000));
        assertThat(streamed.footer().get("complete"), equalTo(true));
        assertThat((List<String>) streamed.footer().get("warnings"), not(hasItem(EsqlStreamTestUtils.DEFAULT_LIMIT_WARNING)));
    }

    /**
     * With no LIMIT and no KEEP nothing in the data node plan references {@code v}, so the data node must still load it for the
     * output of the query.
     */
    @SuppressWarnings("unchecked")
    public void testStoreNoneReturnsFieldsWithoutKeep() throws Exception {
        indexManyDocs(5000);

        Streamed streamed = stream("{\"query\": \"FROM stream-many | WHERE v >= 2500\"}");

        List<Map<String, Object>> columns = (List<Map<String, Object>>) streamed.header().get("columns");
        assertThat(columns.stream().map(c -> c.get("name")).toList(), hasItem("v"));
        assertThat(streamed.rows(), hasSize(2500));
        assertThat(streamed.footer().get("complete"), equalTo(true));
    }

    public void testStoreNoneRejectsAnUnboundedSort() {
        assertStreamRejected(
            "{\"query\": \"FROM stream-test | SORT value\"}",
            "SORT [SORT value] without a LIMIT is not supported by [_query/stream] with [store] set to [none]: "
                + "add a LIMIT after the SORT, or remove the SORT"
        );
    }

    /**
     * A SORT in the subquery of a LEFT OUTER JOIN is redundant, as the join reads the subquery into a hash table, and
     * {@code PruneRedundantOrderBy} drops it, so the query is accepted as it is by {@code _query}.
     */
    public void testStoreNoneAcceptsASortInAJoinSubquery() throws IOException {
        String esql = "FROM stream-test | LEFT OUTER JOIN (FROM stream-test | EVAL d2 = description | KEEP value, d2 | SORT value) "
            + "ON value";
        Streamed streamed = stream(streamBody(esql));
        assertThat(streamed.rows(), hasSize(4));
        assertThat(streamed.footer().get("complete"), equalTo(true));
        assertStreamAgreesWithQueryIgnoringRowOrder(esql);
    }

    /** A SORT in an IN subquery is not made redundant, so it is rejected as it is by {@code _query}. */
    public void testStoreNoneRejectsAnUnboundedSortInAnInSubquery() {
        assertStreamRejected(
            "{\"query\": \"FROM stream-test | WHERE value IN (FROM stream-test | SORT value | KEEP value)\"}",
            "cannot yet have an unbounded SORT [SORT value]"
        );
    }

    /** A SORT whose input is capped by a LIMIT is bounded by it, so it is accepted as it is by {@code _query}. */
    public void testStoreNoneAcceptsASortBoundedByALimit() throws IOException {
        Streamed streamed = stream("{\"query\": \"FROM stream-test | LIMIT 2 | SORT value | KEEP value\"}");
        List<List<Object>> rows = streamed.rows();
        assertThat(rows, hasSize(2));
        // Which two rows the LIMIT lets through is not defined, but they come out in the order of the SORT.
        assertThat((Integer) rows.get(0).get(0), lessThanOrEqualTo((Integer) rows.get(1).get(0)));
        assertThat(streamed.footer().get("complete"), equalTo(true));
    }

    /** An unresolved column is reported instead of the unbounded SORT, as it is by {@code _query}. */
    public void testStoreNoneReportsAnUnknownColumnInAnUnboundedSort() {
        assertStreamRejected("{\"query\": \"FROM stream-test | SORT nonexistent\"}", "Unknown column [nonexistent]");
    }

    /**
     * RERANK and COMPLETION limit the rows they process to their row limit, which bounds a SORT before them, so the SORT is accepted
     * as it is by {@code _query}.
     */
    public void testStoreNoneAcceptsASortBoundedByAnInferenceCommand() throws IOException {
        List<String> endpoints = List.of("test_reranker", "test_completion");
        CsvTestsDataLoader.createInferenceEndpoints(adminClient(), endpoints);
        try {
            for (String command : List.of(
                "RERANK \\\"number\\\" ON description WITH { \\\"inference_id\\\" : \\\"test_reranker\\\" }",
                "COMPLETION description WITH { \\\"inference_id\\\" : \\\"test_completion\\\" }"
            )) {
                Streamed streamed = stream("{\"query\": \"FROM stream-test | SORT value DESC | " + command + "\"}");
                assertThat(command, streamed.rows(), hasSize(4));
                assertThat(command, streamed.footer().get("complete"), equalTo(true));
            }
        } finally {
            for (String endpoint : endpoints) {
                CsvTestsDataLoader.deleteInferenceEndpoint(adminClient(), endpoint);
            }
        }
    }

    /**
     * With {@code store} {@code none} no implicit LIMIT is added, so a {@code knn} with neither a {@code k} option nor a LIMIT after
     * it has nothing to take its k from. Before {@code store} {@code none} dropped the implicit limit, such a query got k=1000 from it.
     */
    public void testStoreNoneRejectsKnnWithoutKOrLimit() throws IOException {
        initVectorIndex();

        assertStreamRejected(
            "{\"query\": \"FROM stream-knn METADATA _score | WHERE knn(v, [0, 1, 2])\"}",
            "[KNN] function must specify a k option or be used with a LIMIT clause"
        );
    }

    /**
     * Either a {@code k} option or a LIMIT after the {@code knn} gives it a k. {@code knn} is approximate, so the test checks
     * only how many rows come back, not which. The count of the {@code k} case depends on the single shard set up in
     * {@link #initVectorIndex()}, as {@code k} applies per shard.
     */
    public void testStoreNoneAcceptsKnnWithKOrLimit() throws IOException {
        initVectorIndex();

        for (String query : List.of(
            "FROM stream-knn METADATA _score | WHERE knn(v, [0, 1, 2], {\\\"k\\\": 2})",
            "FROM stream-knn METADATA _score | WHERE knn(v, [0, 1, 2]) | LIMIT 2"
        )) {
            Streamed streamed = stream("{\"query\": \"" + query + "\"}");
            assertThat(query, streamed.rows(), hasSize(2));
            assertThat(query, streamed.footer().get("complete"), equalTo(true));
        }
    }

    /**
     * Creates {@code stream-knn}, with an explicit mapping so it does not rely on dynamic mapping, and puts four vectors in it.
     * The index has one shard because the {@code k} of a {@code knn} applies per shard: without a LIMIT, ES|QL does not cap the
     * result to {@code k} across shards, so a build whose default is more than one shard would return more rows.
     */
    private void initVectorIndex() throws IOException {
        Request createIndex = new Request("PUT", "/stream-knn");
        createIndex.setJsonEntity("""
            {
              "settings": { "index": { "number_of_shards": 1 } },
              "mappings": {
                "properties": {
                  "v": { "type": "dense_vector", "dims": 3, "similarity": "l2_norm" }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex));

        Request bulk = new Request("POST", "/_bulk?index=stream-knn&refresh=true");
        bulk.setJsonEntity("""
            {"index": {}}
            {"v": [0, 1, 2]}
            {"index": {}}
            {"v": [1, 2, 3]}
            {"index": {}}
            {"v": [5, 5, 5]}
            {"index": {}}
            {"v": [9, 9, 9]}
            """);
        assertOK(client().performRequest(bulk));
    }

    /** Puts {@code count} documents with a single integer field {@code v} into the index {@code stream-many}. */
    private void indexManyDocs(int count) throws IOException {
        bulkIndexManyDocs(count);
    }

    /**
     * Creates {@code stream-many} with {@code shards} shards and an explicit mapping, then puts {@code count} documents into it.
     * Pin the shard count when a test depends on how rows split into pages: the last page of each shard is shorter than the page
     * size, and the pages of different shards interleave.
     */
    private void indexManyDocs(int count, int shards) throws IOException {
        Request createIndex = new Request("PUT", "/stream-many");
        createIndex.setJsonEntity(Strings.format("""
            {
              "settings": { "index": { "number_of_shards": %d } },
              "mappings": {
                "properties": {
                  "v": { "type": "integer" }
                }
              }
            }
            """, shards));
        assertOK(client().performRequest(createIndex));
        bulkIndexManyDocs(count);
    }

    private void bulkIndexManyDocs(int count) throws IOException {
        Request bulk = new Request("POST", "/_bulk?index=stream-many&refresh=true");
        StringBuilder docs = new StringBuilder();
        for (int i = 0; i < count; i++) {
            docs.append("{\"index\": {}}\n{\"v\": ").append(i).append("}\n");
        }
        bulk.setJsonEntity(docs.toString());
        assertOK(client().performRequest(bulk));
    }

    @SuppressWarnings("unchecked")
    private int runningStreamTasks() throws IOException {
        Request listTasks = new Request("GET", "/_tasks?actions=indices:data/read/esql/stream");
        Map<String, Object> response = entityAsMap(client().performRequest(listTasks));
        int tasks = 0;
        for (Object node : ((Map<String, Object>) response.get("nodes")).values()) {
            tasks += ((Map<String, Object>) ((Map<String, Object>) node).get("tasks")).size();
        }
        return tasks;
    }

    private void assertStreamRejected(String body, String expectedMessage) {
        ResponseException re = expectThrows(
            ResponseException.class,
            containsString(expectedMessage),
            () -> EsqlStreamTestUtils.rawStream(client(), body)
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    @SuppressWarnings("unchecked")
    public void testProfile() throws IOException {
        Streamed streamed = stream("{\"query\": \"FROM stream-test | LIMIT 10\", \"profile\": true}");

        Map<String, Object> footer = streamed.footer();
        assertThat(footer.get("status"), equalTo(200));
        assertThat("profile must be present when requested", footer, hasKey("profile"));

        Map<String, Object> profile = (Map<String, Object>) footer.get("profile");
        assertThat("profile must contain drivers", profile, hasKey("drivers"));
        assertThat("profile must contain plans", profile, hasKey("plans"));
        assertThat("profile must contain minimumTransportVersion", profile, hasKey("minimumTransportVersion"));
        assertThat("profile must contain field_caps_calls", profile, hasKey("field_caps_calls"));

        List<Map<String, Object>> drivers = (List<Map<String, Object>>) profile.get("drivers");
        assertThat("drivers list must be non-empty", drivers, not(empty()));

        // At least one driver must contain a StreamingPageOperator in its operators list.
        boolean foundStreamingOp = false;
        for (Map<String, Object> driver : drivers) {
            List<Map<String, Object>> operators = (List<Map<String, Object>>) driver.get("operators");
            if (operators != null) {
                for (Map<String, Object> op : operators) {
                    String opName = (String) op.get("operator");
                    if (opName != null && opName.startsWith("StreamingPageOperator")) {
                        foundStreamingOp = true;
                        break;
                    }
                }
            }
            if (foundStreamingOp) {
                break;
            }
        }
        assertTrue("at least one driver must contain a StreamingPageOperator", foundStreamingOp);
    }

    public void testIncludeCcsMetadataLocalOnlyQueryNoClustersMeta() throws IOException {
        Streamed streamed = stream("{\"query\": \"FROM stream-test | LIMIT 1\", \"include_ccs_metadata\": true}");
        Map<String, Object> footer = streamed.footer();
        assertThat(footer, hasKey("took"));
        assertThat(footer, not(hasKey("_clusters")));
    }

    @SuppressWarnings("unchecked")
    public void testIncludeExecutionMetadataAddsClustersMeta() throws IOException {
        Streamed streamed = stream("{\"query\": \"FROM stream-test | LIMIT 1\", \"include_execution_metadata\": true}");
        Map<String, Object> footer = streamed.footer();
        assertThat(footer, hasKey("took"));
        assertThat("_clusters must be present with include_execution_metadata=true", footer, hasKey("_clusters"));
        Map<String, Object> clusters = (Map<String, Object>) footer.get("_clusters");
        assertThat(clusters.get("total"), equalTo(1));
        assertThat(clusters.get("successful"), equalTo(1));
        assertThat(clusters.get("running"), equalTo(0));
        assertThat(clusters.get("skipped"), equalTo(0));
        assertThat(clusters.get("partial"), equalTo(0));
        assertThat(clusters.get("failed"), equalTo(0));
        assertThat("details must be present", clusters, hasKey("details"));
        Map<String, Object> details = (Map<String, Object>) clusters.get("details");
        assertThat("local cluster entry must be present", details, hasKey("(local)"));
        Map<String, Object> local = (Map<String, Object>) details.get("(local)");
        assertThat(local.get("status"), equalTo("successful"));
    }

    public void testBothIncludeMetadataFlagsRejected() {
        ResponseException re = expectThrows(
            ResponseException.class,
            allOf(containsString("include_execution_metadata"), containsString("include_ccs_metadata")),
            () -> EsqlStreamTestUtils.rawStream(
                client(),
                "{\"query\": \"FROM stream-test | LIMIT 1\", \"include_ccs_metadata\": true, \"include_execution_metadata\": true}"
            )
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testUnmappedFieldsLoadAllRejected() {
        ResponseException re = expectThrows(
            ResponseException.class,
            allOf(containsString("LOAD_ALL"), containsString("POST /_query/stream")),
            () -> EsqlStreamTestUtils.rawStream(
                client(),
                "{\"query\": \"SET unmapped_fields=\\\"LOAD_ALL\\\"; FROM stream-test | LIMIT 1\"}"
            )
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testUnmappedFieldsLoadStillWorks() throws IOException {
        Streamed streamed = stream("{\"query\": \"SET unmapped_fields=\\\"LOAD\\\"; FROM stream-test | LIMIT 1\"}");
        assertThat("must have at least a header and a footer", streamed.lines().size(), greaterThan(1));
    }

    public void testDelimiterRejected() {
        ResponseException re = expectThrows(
            ResponseException.class,
            containsString("delimiter"),
            () -> EsqlStreamTestUtils.rawStream(client(), "{\"query\": \"FROM stream-test | LIMIT 1\"}", "delimiter=,")
        );
        assertThat(re.getResponse().getStatusLine().getStatusCode(), equalTo(400));
    }

    public void testHeaderAcceptedInertly() throws IOException {
        Response response = EsqlStreamTestUtils.rawStream(client(), "{\"query\": \"FROM stream-test | LIMIT 1\"}", "header=present");
        assertThat(response.getStatusLine().getStatusCode(), equalTo(200));
    }

    public void testWarningsInFooter() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | EVAL n = to_int(description) | SORT value | KEEP value, n | LIMIT 100"}
            """);

        Map<String, Object> footer = streamed.footer();
        assertThat("footer should be present", footer, hasKey("took"));
        assertThat("footer must contain warnings from failed conversions", footer, hasKey("warnings"));
        @SuppressWarnings("unchecked")
        List<String> warnings = (List<String>) footer.get("warnings");
        assertFalse("warnings list must not be empty", warnings.isEmpty());
        assertThat(warnings, everyItem(not(startsWith("299 Elasticsearch-"))));
        assertThat("no warning entry should be wrapped in quotes", warnings, everyItem(not(startsWith("\""))));
        assertTrue(
            "at least one warning must be the to_int conversion message with a Line position prefix",
            warnings.stream().anyMatch(w -> w.startsWith("Line 1:") && w.contains("evaluation of [to_int(description)] failed"))
        );
    }

    public void testDropNullColumnsDoesNotDropSourceOnlyField() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value, noidx_field, sparse_field"}
            """, "drop_null_columns=true");

        Map<String, Object> header = streamed.header();
        assertThat(header, hasKey("all_columns"));
        assertThat(header, hasKey("columns"));
        assertThat("all_columns must list all three requested fields", columnList(header, "all_columns"), hasSize(3));

        List<String> trimmedNames = columnNames(header, "columns");
        assertTrue("noidx_field is populated and must not be dropped", trimmedNames.contains("noidx_field"));
        assertFalse("sparse_field is empty and must be dropped", trimmedNames.contains("sparse_field"));

        assertColumnPopulatedInEveryRow(streamed, trimmedNames.indexOf("noidx_field"), "noidx_field");
    }

    public void testDropNullColumnsAgreesWithQueryEndpoint() throws IOException {
        assertStreamAgreesWithQuery("FROM stream-test | SORT value | LIMIT 100 | RENAME sparse_field AS s | KEEP value, s");
        assertStreamAgreesWithQuery("FROM stream-test | SORT value | LIMIT 100 | EVAL s = sparse_field | KEEP value, s");
        assertStreamAgreesWithQueryIgnoringRowOrder("FROM stream-test | STATS c = COUNT(*) BY s = sparse_field");
        assertStreamAgreesWithQuery("FROM stream-test | SORT value | LIMIT 100 | EVAL s = sparse_field | EVAL t = s | KEEP value, t");
        assertStreamAgreesWithQueryIgnoringRowOrder("FROM stream-test | STATS c = COUNT(*) BY sparse_field");
        assertStreamAgreesWithQuery("FROM stream-test | SORT value | LIMIT 100 | KEEP value, description");
        assertStreamAgreesWithQuery("FROM stream-test | SORT value | LIMIT 100 | KEEP value, noidx_field, sparse_field");
    }

    public void testDropNullColumnsIsIndexWideNotResultWide() throws IOException {
        Map<String, Object> queryResponse = query("FROM stream-test | WHERE value == 3 | KEEP value, description");
        List<String> queryColumnNames = columnNames(queryResponse, "columns");
        assertFalse("/_query must drop description when WHERE excludes the only doc with it", queryColumnNames.contains("description"));

        Streamed streamed = stream(streamBody("FROM stream-test | WHERE value == 3 | KEEP value, description"), "drop_null_columns=true");
        List<String> streamColumnNames = columnNames(streamed.header(), "columns");
        assertTrue("/_query/stream must keep description because it is populated index-wide", streamColumnNames.contains("description"));
    }

    public void testDropNullColumnsAliasOfPopulatedFieldIsKept() throws IOException {
        Streamed streamed = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | EVAL d = description | KEEP value, d"}
            """, "drop_null_columns=true");

        assertTrue("alias of a populated field must not be dropped", columnNames(streamed.header(), "columns").contains("d"));
    }

    public void testDropNullColumnsAcrossCommaSeparatedIndices() throws IOException {
        Request createIndex2 = new Request("PUT", "/stream-test-2");
        createIndex2.setJsonEntity("""
            {
              "mappings": {
                "properties": {
                  "value":        { "type": "integer" },
                  "description":  { "type": "keyword" },
                  "sparse_field": { "type": "keyword" }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex2));

        Request bulk2 = new Request("POST", "/_bulk?index=stream-test-2&refresh=true");
        bulk2.setJsonEntity("""
            {"index": {"_id": "5"}}
            {"value": 5, "description": "number five"}
            {"index": {"_id": "6"}}
            {"value": 6, "description": "number six"}
            """);
        assertOK(client().performRequest(bulk2));

        String query = "FROM stream-test,stream-test-2 | SORT value | LIMIT 10 | KEEP value, description, sparse_field";
        Streamed streamed = stream(streamBody(query), "drop_null_columns=true");

        Map<String, Object> header = streamed.header();
        assertThat("header must contain all_columns", header, hasKey("all_columns"));
        assertThat("header must contain columns", header, hasKey("columns"));

        assertThat("all_columns must list all three fields", columnList(header, "all_columns"), hasSize(3));

        List<String> trimmedNames = columnNames(header, "columns");
        assertTrue("value must survive: it is populated in both indices", trimmedNames.contains("value"));
        assertTrue("description must survive: it is populated in both indices", trimmedNames.contains("description"));
        assertFalse("sparse_field must be dropped: it is empty in both indices", trimmedNames.contains("sparse_field"));

        assertStreamAgreesWithQuery(query);
    }

    public void testDropNullColumnsAggregateMetricDoubleIsKept() throws IOException {
        String query = "FROM stream-test | SORT value | LIMIT 100 | KEEP value, agg_field, sparse_field";
        Streamed streamed = stream(streamBody(query), "drop_null_columns=true");

        List<String> trimmedNames = columnNames(streamed.header(), "columns");
        assertTrue("a populated aggregate_metric_double must not be dropped", trimmedNames.contains("agg_field"));
        assertFalse("sparse_field is empty and must still be dropped", trimmedNames.contains("sparse_field"));

        assertColumnPopulatedInEveryRow(streamed, trimmedNames.indexOf("agg_field"), "agg_field");
        assertStreamAgreesWithQuery(query);
    }

    public void testDropNullColumnsKeepsUnmappedLoadedField() throws IOException {
        Request createIndex = new Request("PUT", "/stream-test-unmapped");
        createIndex.setJsonEntity("""
            {
              "mappings": {
                "dynamic": false,
                "properties": {
                  "value":        { "type": "integer" },
                  "sparse_field": { "type": "keyword" }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex));

        Request bulk = new Request("POST", "/_bulk?index=stream-test-unmapped&refresh=true");
        bulk.setJsonEntity("""
            {"index": {"_id": "1"}}
            {"value": 1, "unmapped_message": "one"}
            {"index": {"_id": "2"}}
            {"value": 2, "unmapped_message": "two"}
            {"index": {"_id": "3"}}
            {"value": 3, "unmapped_message": "three"}
            {"index": {"_id": "4"}}
            {"value": 4, "unmapped_message": "four"}
            """);
        assertOK(client().performRequest(bulk));

        String query = "SET unmapped_fields=\"LOAD\"; FROM stream-test-unmapped | SORT value | LIMIT 100 "
            + "| KEEP value, unmapped_message, sparse_field";
        Streamed streamed = stream(streamBody(query), "drop_null_columns=true");

        Map<String, Object> header = streamed.header();
        assertThat("all_columns must list all three requested fields", columnList(header, "all_columns"), hasSize(3));

        List<String> trimmedNames = columnNames(header, "columns");
        assertTrue(
            "unmapped_message is loaded from _source, invisible to field_caps, and must not be dropped",
            trimmedNames.contains("unmapped_message")
        );
        assertFalse("sparse_field is empty and must still be dropped", trimmedNames.contains("sparse_field"));

        assertColumnPopulatedInEveryRow(streamed, trimmedNames.indexOf("unmapped_message"), "unmapped_message");
        assertStreamAgreesWithQuery(query);
    }

    /**
     * Field caps never reports the key of a {@code flattened} field, so the emptiness probe flags it. Only the lookup of the
     * mappings that follows keeps it, so this fails if that lookup is not made or its result is not used.
     */
    public void testDropNullColumnsKeepsFlattenedKey() throws IOException {
        assumeTrue(
            "a name under a flattened field is a field",
            hasCapabilities(adminClient(), List.of(EsqlCapabilities.Cap.FLATTENED_KEYS.capabilityName()))
        );
        Request createIndex = new Request("PUT", "/stream-test-flattened");
        createIndex.setJsonEntity("""
            {
              "mappings": {
                "properties": {
                  "value":        { "type": "integer" },
                  "attributes":   { "type": "flattened" },
                  "sparse_field": { "type": "keyword" }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex));

        Request bulk = new Request("POST", "/_bulk?index=stream-test-flattened&refresh=true");
        bulk.setJsonEntity("""
            {"index": {"_id": "1"}}
            {"value": 1, "attributes": {"host": {"name": "host-1"}}}
            {"index": {"_id": "2"}}
            {"value": 2, "attributes": {"host": {"name": "host-2"}}}
            {"index": {"_id": "3"}}
            {"value": 3, "attributes": {"host": {"name": "host-3"}}}
            {"index": {"_id": "4"}}
            {"value": 4, "attributes": {"host": {"name": "host-4"}}}
            """);
        assertOK(client().performRequest(bulk));

        Streamed streamed = stream(
            streamBody("FROM stream-test-flattened | SORT value | LIMIT 100 | KEEP attributes.host.name, sparse_field"),
            "drop_null_columns=true"
        );

        Map<String, Object> header = streamed.header();
        assertThat(
            "all_columns must list both requested fields",
            columnNames(header, "all_columns"),
            equalTo(List.of("attributes.host.name", "sparse_field"))
        );
        assertThat(
            "the flattened key has values and must be kept, while the empty field is still dropped",
            columnNames(header, "columns"),
            equalTo(List.of("attributes.host.name"))
        );
        assertThat(columnList(header, "columns").get(0).get("type"), equalTo("keyword"));
        assertThat(
            "the key must carry its value in every row",
            streamed.rows(),
            equalTo(List.of(List.of("host-1"), List.of("host-2"), List.of("host-3"), List.of("host-4")))
        );
    }

    public void testInlineStats() throws IOException {
        String esql = "FROM stream-test | INLINE STATS avg_val = AVG(value) | SORT value | LIMIT 10";
        assertStreamAgreesWithQueryIgnoringRowOrder(esql);

        Streamed streamed = stream(streamBody(esql), "drop_null_columns=true");
        assertEquals("stream must emit exactly one columns header frame for an INLINE STATS query", 1L, streamed.headerFrameCount());
    }

    public void testSubqueryIn() throws IOException {
        String esql = "FROM stream-test | WHERE value IN (FROM stream-test | KEEP value | WHERE value > 2) | SORT value | LIMIT 100";
        assertStreamAgreesWithQuery(esql);

        Streamed streamed = stream(streamBody(esql), "drop_null_columns=true");
        assertEquals("stream must emit exactly one columns header frame for an IN-subquery query", 1L, streamed.headerFrameCount());
    }

    public void testExplain() throws IOException {
        assumeTrue("EXPLAIN is snapshot only", Build.current().isSnapshot());
        String esql = "EXPLAIN (FROM stream-test | SORT value | LIMIT 10 | KEEP value)";

        Streamed streamed = stream(streamBody(esql));
        assertEquals("EXPLAIN stream must emit exactly one columns header frame", 1L, streamed.headerFrameCount());
        List<String> explainColumnNames = columnNames(streamed.header(), "columns");
        assertEquals(
            "EXPLAIN columns must be cluster, node, role, type, plan, plan_json",
            List.of("cluster", "node", "role", "type", "plan", "plan_json"),
            explainColumnNames
        );
    }

    public void testBucketColumnMetadataAgreesWithQueryEndpoint() throws IOException {
        initBucketIndex();
        String esql =
            "SET column_metadata=true; FROM stream-bucket-test | STATS c = COUNT(*) BY b = BUCKET(date, 1 month) | SORT b | LIMIT 100";

        // Guard: confirm /_query actually emits _meta for the BUCKET column before comparing with the stream
        Map<String, Object> queryResponse = query(esql);
        List<Map<String, Object>> queryColumns = columnList(queryResponse, "columns");
        Map<String, Object> bColumn = queryColumns.stream()
            .filter(col -> "b".equals(col.get("name")))
            .findFirst()
            .orElseThrow(() -> new AssertionError("column 'b' not found in /_query response"));
        assertNotNull("/_query must emit _meta.bucket for BUCKET column 'b'", bColumn.get("_meta"));

        assertStreamAgreesWithQuery(esql, true);
    }

    public void testApproximationExtraColumnsAgreeWithQueryEndpoint() throws IOException {
        initBucketIndex();
        String esql = "SET approximation=true; FROM stream-bucket-test | STATS count = COUNT(*)";

        Map<String, Object> queryResponse = query(esql);
        List<Map<String, Object>> queryColumns = columnList(queryResponse, "columns");
        assertEquals("/_query with approximation=true must return 3 columns", 3, queryColumns.size());
        assertEquals("second column must be the CI column", "_approximation_confidence_interval(count)", queryColumns.get(1).get("name"));
        assertEquals("third column must be the certified column", "_approximation_certified(count)", queryColumns.get(2).get("name"));
        assertNotNull("CI column must carry _meta.approximation from /_query", queryColumns.get(1).get("_meta"));
        assertNotNull("certified column must carry _meta.approximation from /_query", queryColumns.get(2).get("_meta"));

        assertStreamAgreesWithQuery(esql, true);
    }

    public void testTimeZoneAgreesWithQueryEndpoint() throws IOException {
        initTimeZoneIndex();
        assertStreamAgreesWithQuery("SET time_zone=\"Europe/Paris\"; FROM stream-tz-test | SORT date | LIMIT 100 | KEEP date, date_ns");
    }

    private void initTimeZoneIndex() throws IOException {
        Request createIndex = new Request("PUT", "/stream-tz-test");
        createIndex.setJsonEntity("""
            {
              "mappings": {
                "properties": {
                  "date":    { "type": "date" },
                  "date_ns": { "type": "date_nanos" }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex));

        Request bulk = new Request("POST", "/_bulk?index=stream-tz-test&refresh=true");
        bulk.setJsonEntity("""
            {"index": {}}
            {"date": "2025-05-31T01:00:00Z", "date_ns": "2025-05-31T01:00:00.000000000Z"}
            {"index": {}}
            {"date": "2025-05-31T23:00:00Z", "date_ns": "2025-05-31T23:00:00.000000000Z"}
            """);
        assertOK(client().performRequest(bulk));
    }

    public void testUnavailableRemoteOnlyQueryReturnsEmptyStream() throws IOException {
        // A hostname under the reserved .invalid TLD (RFC 2606) can never resolve, so the remote is
        // unreachable by construction rather than by assuming nothing is listening on a given port.
        String unavailableHost = randomIdentifier() + ".invalid";
        Request settingsRequest = new Request("PUT", "/_cluster/settings");
        settingsRequest.setJsonEntity(Strings.format("""
            {"persistent": {
                "cluster.remote.unavailable_remote.seeds": ["%s:9300"],
                "cluster.remote.unavailable_remote.skip_unavailable": true
            }}
            """, unavailableHost));
        assertOK(client().performRequest(settingsRequest));
        try {
            Streamed streamed = stream(streamBody("FROM unavailable_remote:logs-* | STATS sum(value)"));

            assertThat("expected columns line + footer, got " + streamed.lines().size() + " records", streamed.lines(), hasSize(2));

            Map<String, Object> columnsLine = streamed.header();
            assertThat(columnsLine, hasKey("columns"));
            @SuppressWarnings("unchecked")
            List<Map<String, Object>> columns = (List<Map<String, Object>>) columnsLine.get("columns");
            assertThat(columns, hasSize(1));
            assertThat(columns.get(0).get("name"), equalTo("<no-fields>"));
            assertThat(columns.get(0).get("type"), equalTo("null"));

            Map<String, Object> footer = streamed.footer();
            assertThat(footer, hasKey("took"));
            assertThat("footer must have status 200 for a successful empty CCS result", footer.get("status"), equalTo(200));
            assertThat("is_partial must be true because the remote was skipped", footer.get("is_partial"), equalTo(true));
            @SuppressWarnings("unchecked")
            List<?> warnings = (List<?>) footer.get("warnings");
            assertThat(warnings, empty());
            assertThat("_clusters must be present for partial CCS result even without include_ccs_metadata", footer, hasKey("_clusters"));
            @SuppressWarnings("unchecked")
            Map<String, Object> clusters = (Map<String, Object>) footer.get("_clusters");
            @SuppressWarnings("unchecked")
            Map<String, Object> details = (Map<String, Object>) clusters.get("details");
            assertThat("skipped remote must appear under details", details, hasKey("unavailable_remote"));
        } finally {
            Request cleanup = new Request("PUT", "/_cluster/settings");
            cleanup.setJsonEntity("""
                {"persistent": {
                    "cluster.remote.unavailable_remote.seeds": null,
                    "cluster.remote.unavailable_remote.skip_unavailable": null
                }}
                """);
            client().performRequest(cleanup);
        }
    }

    @SuppressWarnings("unchecked")
    public void testUnavailableRemoteWithIncludeCcsMetadata() throws IOException {
        String unavailableHost = randomIdentifier() + ".invalid";
        Request settingsRequest = new Request("PUT", "/_cluster/settings");
        settingsRequest.setJsonEntity(Strings.format("""
            {"persistent": {
                "cluster.remote.ccs_unavailable_remote.seeds": ["%s:9300"],
                "cluster.remote.ccs_unavailable_remote.skip_unavailable": true
            }}
            """, unavailableHost));
        assertOK(client().performRequest(settingsRequest));
        try {
            Streamed streamed = stream(
                "{\"query\": \"FROM ccs_unavailable_remote:logs-* | STATS sum(value)\", \"include_ccs_metadata\": true}"
            );

            assertThat("expected columns line + footer, got " + streamed.lines().size() + " records", streamed.lines(), hasSize(2));

            Map<String, Object> footer = streamed.footer();
            assertThat(footer, hasKey("took"));
            assertThat("is_partial must be true because the remote was skipped", footer.get("is_partial"), equalTo(true));
            assertThat("_clusters must be present with include_ccs_metadata=true", footer, hasKey("_clusters"));

            Map<String, Object> clusters = (Map<String, Object>) footer.get("_clusters");
            assertThat(clusters.get("skipped"), equalTo(1));
            assertThat(clusters, hasKey("details"));
            Map<String, Object> details = (Map<String, Object>) clusters.get("details");
            assertThat("skipped remote must appear in details", details, hasKey("ccs_unavailable_remote"));
            Map<String, Object> remoteDetails = (Map<String, Object>) details.get("ccs_unavailable_remote");
            assertThat(remoteDetails.get("status"), equalTo("skipped"));
        } finally {
            Request cleanup = new Request("PUT", "/_cluster/settings");
            cleanup.setJsonEntity("""
                {"persistent": {
                    "cluster.remote.ccs_unavailable_remote.seeds": null,
                    "cluster.remote.ccs_unavailable_remote.skip_unavailable": null
                }}
                """);
            client().performRequest(cleanup);
        }
    }

    public void testStoredStreamCanBeReadWithGet() throws Exception {
        Streamed posted = storeQueryResult();
        Streamed read = getStoredStream(posted.streamId());
        assertThat("the first line is the one of the POST", read.header(), equalTo(posted.header()));
        assertThat(read.rows(), equalTo(posted.rows()));
        assertThat(read.footer().get("complete"), equalTo(true));
        assertThat(read.footer(), not(hasKey("next_offset")));
        assertThat(read.footer().get("is_partial"), equalTo(false));
        assertThat(read.footer(), not(hasKey("error")));
    }

    public void testStoredStreamCanBeReadFromAnOffsetAndInParts() throws Exception {
        String streamId = storeQueryResult().streamId();
        Streamed first = getStoredStream(streamId, "offset=1", "max_rows=2");
        assertThat(first.rows(), equalTo(List.of(List.of(2), List.of(3))));
        assertThat("the limit ended the response before the end of the result", first.footer().get("complete"), equalTo(false));
        assertThat(first.footer().get("next_offset"), equalTo(3));
        Streamed rest = getStoredStream(streamId, "offset=3");
        assertThat(rest.rows(), equalTo(List.of(List.of(4))));
        assertThat(rest.footer().get("complete"), equalTo(true));
        assertThat(rest.footer(), not(hasKey("next_offset")));
    }

    public void testOverflowIsReadWithGetFromWhereThePostEnded() throws Exception {
        enableBatchIndexing();
        Streamed posted = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value", "store": "overflow", "max_rows": 2}
            """);
        assertThat(posted.rows(), equalTo(List.of(List.of(1), List.of(2))));
        assertThat(posted.footer().get("complete"), equalTo(false));
        assertThat(posted.footer().get("next_offset"), equalTo(2));
        assertThat("a stored stream has an id", posted.streamId(), notNullValue());
        awaitStreamReadable(posted.streamId(), 2);

        Streamed rest = getStoredStream(posted.streamId(), "offset=2");
        assertThat("the first line is the one of the POST", rest.header(), equalTo(posted.header()));
        assertThat(rest.rows(), equalTo(List.of(List.of(3), List.of(4))));
        assertThat(rest.footer().get("complete"), equalTo(true));
        assertThat(rest.footer(), not(hasKey("next_offset")));
    }

    public void testGetBelowTheStoredOverflowIsRejected() throws Exception {
        enableBatchIndexing();
        // one shard, so that every page before the limit has page_size rows and the page holding the limit starts at row 20
        indexManyDocs(100, 1);

        Streamed posted = stream("""
            {"query": "FROM stream-many | KEEP v | LIMIT 100", "store": "overflow", "max_rows": 25,
             "pragma": {"page_size": 10}, "accept_pragma_risks": true}
            """);
        assertThat(posted.rows(), hasSize(25));
        assertThat(posted.footer().get("next_offset"), equalTo(25));
        awaitStreamReadable(posted.streamId(), 25);

        ResponseException e = expectThrows(ResponseException.class, () -> getStoredStream(posted.streamId(), "offset=0"));
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(e.getMessage(), containsString("the rows from [0] to [20] of the stream are not stored"));
        List<Object> lines = parseNdjson(e.getResponse());
        assertThat(lines, hasSize(1));
        @SuppressWarnings("unchecked")
        Map<String, Object> errorLine = (Map<String, Object>) lines.get(0);
        assertThat("the same offset is rejected again", errorLine, not(hasKey("next_offset")));

        // the rows after the ones of the POST can still be read, each of them once
        List<List<Object>> all = new ArrayList<>(posted.rows());
        Streamed rest = getStoredStream(posted.streamId(), "offset=25");
        all.addAll(rest.rows());
        assertThat(rest.footer().get("complete"), equalTo(true));
        assertThat(all, hasSize(100));
        assertThat(all.stream().map(row -> (Integer) row.get(0)).sorted().toList(), equalTo(IntStream.range(0, 100).boxed().toList()));
    }

    public void testGetOfAnUnknownStreamIsNotFound() {
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> client().performRequest(new Request("GET", "/_query/stream/an-id-that-is-not-a-stream"))
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(404));
    }

    public void testStoredStreamCanBeDeleted() throws Exception {
        String streamId = storeQueryResult().streamId();

        Response deleted = client().performRequest(new Request("DELETE", "/_query/stream/" + streamId));
        assertOK(deleted);
        assertThat(entityAsMap(deleted).get("acknowledged"), equalTo(true));

        ResponseException read = expectThrows(ResponseException.class, () -> getStoredStream(streamId));
        assertThat(read.getResponse().getStatusLine().getStatusCode(), equalTo(404));
        ResponseException again = expectThrows(
            ResponseException.class,
            () -> client().performRequest(new Request("DELETE", "/_query/stream/" + streamId))
        );
        assertThat(again.getResponse().getStatusLine().getStatusCode(), equalTo(404));
    }

    public void testDeleteOfAnUnknownStreamIsNotFound() throws IOException {
        // an id that cannot be decoded, and a well-formed id of a node of the cluster under which nothing is stored
        String nodeId = randomFrom(getNodesInfo(adminClient()).keySet());
        String notStored = StreamId.newStreamId(new TaskId(nodeId, randomNonNegativeLong())).encoded();
        for (String id : List.of("an-id-that-is-not-a-stream", notStored)) {
            ResponseException e = expectThrows(
                ResponseException.class,
                () -> client().performRequest(new Request("DELETE", "/_query/stream/" + id))
            );
            assertThat(id, e.getResponse().getStatusLine().getStatusCode(), equalTo(404));
        }
    }

    private void initBucketIndex() throws IOException {
        Request createIndex = new Request("PUT", "/stream-bucket-test");
        createIndex.setJsonEntity("""
            {
              "mappings": {
                "properties": {
                  "date":  { "type": "date" },
                  "value": { "type": "integer" }
                }
              }
            }
            """);
        assertOK(client().performRequest(createIndex));

        Request bulk = new Request("POST", "/_bulk?index=stream-bucket-test&refresh=true");
        bulk.setJsonEntity("""
            {"index": {}}
            {"date": "1985-01-15", "value": 10}
            {"index": {}}
            {"date": "1985-01-20", "value": 20}
            {"index": {}}
            {"date": "1985-02-10", "value": 30}
            {"index": {}}
            {"date": "1985-02-25", "value": 40}
            {"index": {}}
            {"date": "1985-03-05", "value": 50}
            {"index": {}}
            {"date": "1985-03-15", "value": 60}
            {"index": {}}
            {"date": "1985-04-01", "value": 70}
            {"index": {}}
            {"date": "1985-04-20", "value": 80}
            """);
        assertOK(client().performRequest(bulk));
    }

    private void assertStreamAgreesWithQuery(String esql) throws IOException {
        assertStreamAgreesWithQuery(esql, true);
    }

    private void assertStreamAgreesWithQueryIgnoringRowOrder(String esql) throws IOException {
        assertStreamAgreesWithQuery(esql, false);
    }

    private void assertStreamAgreesWithQuery(String esql, boolean orderedRows) throws IOException {
        Map<String, Object> queryResponse = query(esql);
        List<Map<String, Object>> queryAllColumns = columnList(queryResponse, "all_columns");
        List<Map<String, Object>> queryColumns = columnList(queryResponse, "columns");

        Streamed streamed = stream(streamBody(esql), "drop_null_columns=true");
        Map<String, Object> streamHeader = streamed.header();
        List<Map<String, Object>> streamAllColumns = columnList(streamHeader, "all_columns");
        List<Map<String, Object>> streamColumns = columnList(streamHeader, "columns");

        assertEquals(
            "all_columns count must agree between /_query and streaming for:" + esql,
            queryAllColumns.size(),
            streamAllColumns.size()
        );
        assertEquals("all_columns must agree between /_query and streaming for:" + esql, queryAllColumns, streamAllColumns);
        assertEquals("columns count must agree between /_query and streaming for:" + esql, queryColumns.size(), streamColumns.size());
        assertEquals("columns must agree between /_query and streaming for:" + esql, queryColumns, streamColumns);

        List<List<Object>> queryRows = rows(queryResponse);
        List<List<Object>> streamRows = streamed.rows();

        assertThat("query returned no rows, so the data comparison would be vacuous: " + esql, queryRows, not(empty()));
        for (List<Object> row : streamRows) {
            assertThat("stream row width must match the trimmed column count for: " + esql, row.size(), equalTo(streamColumns.size()));
        }
        if (orderedRows) {
            assertEquals("values must agree between /_query and streaming for:" + esql, queryRows, streamRows);
        } else {
            assertEquals(
                "values must agree (ignoring row order) between /_query and streaming for:" + esql,
                canonicalRows(queryRows),
                canonicalRows(streamRows)
            );
        }
    }

    private static List<String> canonicalRows(List<List<Object>> rows) {
        return rows.stream().map(String::valueOf).sorted().toList();
    }

    private void assertNoColumnTrimmed(String queryBody, String expectedColumnName) throws IOException {
        Streamed streamed = stream(queryBody, "drop_null_columns=true");
        Map<String, Object> header = streamed.header();
        assertThat(header, hasKey("all_columns"));
        assertThat(header, hasKey("columns"));
        assertThat(columnNames(header, "all_columns"), hasSize(1));
        assertThat(columnNames(header, "columns"), hasSize(1));
        assertThat(columnNames(header, "all_columns").get(0), equalTo(expectedColumnName));
        assertThat(columnNames(header, "columns").get(0), equalTo(expectedColumnName));
    }

    private void assertColumnPopulatedInEveryRow(Streamed streamed, int position, String fieldName) {
        assertThat("the stream must carry rows, or the check would be vacuous", streamed.rows(), not(empty()));
        for (List<Object> row : streamed.rows()) {
            assertThat(fieldName + " must carry a non-null value in every row", row.get(position), notNullValue());
        }
    }

    @SuppressWarnings("unchecked")
    private static List<String> columnNames(Map<String, Object> line, String key) {
        return ((List<Map<String, Object>>) line.get(key)).stream().map(c -> (String) c.get("name")).toList();
    }

    @SuppressWarnings("unchecked")
    private static List<Map<String, Object>> columnList(Map<String, Object> line, String key) {
        return (List<Map<String, Object>>) line.get(key);
    }

    @SuppressWarnings("unchecked")
    private static List<List<Object>> rows(Map<String, Object> line) {
        return (List<List<Object>>) line.get("values");
    }

    private Map<String, Object> query(String esql) throws IOException {
        Request request = new Request("POST", "/_query?drop_null_columns=true");
        request.setJsonEntity("{\"query\":\"" + esql.replace("\"", "\\\"") + "\"}");
        tolerateDefaultLimitWarning(request);
        return XContentHelper.convertToMap(XContentType.JSON.xContent(), client().performRequest(request).getEntity().getContent(), false);
    }

    private static String streamBody(String esql) {
        return "{\"query\":\"" + esql.replace("\"", "\\\"") + "\"}";
    }

    /**
     * What a client reads from the streaming route: a columns line, one line per row (a bare array of values) and a last line.
     */
    private record Streamed(List<Object> lines) {
        @SuppressWarnings("unchecked")
        Map<String, Object> header() {
            return (Map<String, Object>) lines.get(0);
        }

        /** The id of the stored stream, or {@code null} if the stream is not stored. */
        String streamId() {
            return (String) header().get("stream_id");
        }

        @SuppressWarnings("unchecked")
        Map<String, Object> footer() {
            return (Map<String, Object>) lines.get(lines.size() - 1);
        }

        /** Every line between the columns line and the last line. Fails if one of them is not a row. */
        @SuppressWarnings("unchecked")
        List<List<Object>> rows() {
            List<List<Object>> rows = new ArrayList<>();
            for (Object line : lines.subList(1, lines.size() - 1)) {
                rows.add((List<Object>) line);
            }
            return rows;
        }

        long headerFrameCount() {
            return lines.stream().filter(line -> line instanceof Map<?, ?> object && object.containsKey("columns")).count();
        }
    }

    /**
     * A stream is stored with batch indexing, and test clusters randomly start with {@code indices.batch_indexing} off. The setting is
     * dynamic and is reset after each test, with the rest of the cluster settings.
     */
    private static void enableBatchIndexing() throws IOException {
        updateClusterSettings(Settings.builder().put("indices.batch_indexing", true).build());
    }

    /** Stores the result of a query with {@code POST /_query/stream} and waits until the stream can be read.*/
    private Streamed storeQueryResult() throws Exception {
        enableBatchIndexing();
        Streamed posted = stream("""
            {"query": "FROM stream-test | SORT value | LIMIT 100 | KEEP value", "store": "all"}
            """);
        assertThat("a stored stream has an id", posted.streamId(), notNullValue());
        awaitStreamReadable(posted.streamId(), 0);
        return posted;
    }

    /**
     * Waits until the stream is complete, which a status only read ({@code max_rows=0}) reports, and then until a read from
     * {@code offset} returns a row, without refreshing the index: the stream must become readable by itself. Until then a read finds no
     * rows or fails:
     * <ul>
     *   <li>no rows, because the pages are visible to a read only after the refresh that is made with the final status;</li>
     *   <li>404, because the first stream that is stored creates the stream index, and the stream is not found until its metadata is
     *       stored;</li>
     *   <li>503, until the shard of that index has started.</li>
     * </ul>
     * <p>
     * TODO: once https://github.com/elastic/elasticsearch/pull/169234 is merged, pages are visible as soon as the status is complete.
     *  Then drop the second wait and assert that the rows are returned right after the status is complete, so that a page that is not
     *  visible after completion fails the test. The 404 and 503 cases above remain.
     */
    private void awaitStreamReadable(String streamId, int offset) throws Exception {
        assertBusy(() -> {
            try {
                assertThat(
                    "the stream is not complete yet",
                    getStoredStream(streamId, "max_rows=0").footer().get("complete"),
                    equalTo(true)
                );
            } catch (ResponseException e) {
                throw new AssertionError("the stream is not readable yet", e);
            }
        });
        assertBusy(() -> {
            try {
                assertThat(getStoredStream(streamId, "offset=" + offset, "max_rows=1").rows(), hasSize(1));
            } catch (ResponseException e) {
                throw new AssertionError("the stream is not readable yet", e);
            }
        });
    }

    /** Reads a stored stream with {@code GET /_query/stream/{id}}. */
    private Streamed getStoredStream(String streamId, String... queryParams) throws IOException {
        String path = "/_query/stream/" + streamId;
        if (queryParams.length > 0) {
            path += "?" + String.join("&", queryParams);
        }
        return streamed(client().performRequest(new Request("GET", path)));
    }

    private Streamed stream(String bodyJson, String... queryParams) throws IOException {
        return streamed(EsqlStreamTestUtils.rawStream(client(), bodyJson, queryParams));
    }

    private static Streamed streamed(Response response) throws IOException {
        assertThat(
            "/_query/stream must respond with application/x-ndjson",
            response.getEntity().getContentType().getValue(),
            containsString("application/x-ndjson")
        );
        return new Streamed(parseNdjson(response));
    }
}
