/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.logsdb.qa;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.CheckedSupplier;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.search.builder.SearchSourceBuilder;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.hamcrest.Matchers.equalTo;

/**
 * Asserts that an exact FLS rule on a field named {@code a*b} grants or hides only that field, identically on standard and logsdb indices.
 * The siblings {@code axb} and {@code ab} are what an unescaped rule would also match; the randomized FLS test never targets such names.
 */
public class StandardVersusLogsdbFieldLevelSecurityWildcardFieldNameRestIT extends AbstractChallengeRestTest {

    private static final String WILDCARD_FIELD = "a*b";
    /** The wildcard field's name escaped as an FLS pattern, so that it matches only itself. */
    private static final String WILDCARD_FIELD_PATTERN = "a\\*b";

    // The default distribution is required: FLS (security) and logsdb index mode both ship only in x-pack.
    @ClassRule()
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .module("data-streams")
        .module("x-pack-stack")
        .user("test_admin", "x-pack-test-password")
        .setting("xpack.security.enabled", "true")
        .setting("xpack.security.autoconfiguration.enabled", "false")
        .setting("xpack.security.http.ssl.enabled", "false")
        .setting("xpack.security.transport.ssl.enabled", "false")
        .setting("xpack.license.self_generated.type", "trial")
        .setting("cluster.logsdb.enabled", "true")
        .setting("xpack.ml.enabled", "false")
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddresses();
    }

    public StandardVersusLogsdbFieldLevelSecurityWildcardFieldNameRestIT() {
        super("standard-fls-wildcard-baseline", "logs-fls-wildcard-contender", "fls-wildcard-baseline", "fls-wildcard-contender", 101, 101);
    }

    @Override
    public void beforeStart() throws Exception {
        // The contender template must outrank the built-in logs template, which is installed asynchronously.
        assertBusy(() -> {
            try {
                assertOK(client().performRequest(new Request("GET", "_index_template/logs")));
            } catch (ResponseException e) {
                fail(e.getMessage());
            }
        });
    }

    @Override
    public void baselineMappings(XContentBuilder builder) throws IOException {
        writeMappings(builder);
    }

    @Override
    public void contenderMappings(XContentBuilder builder) throws IOException {
        writeMappings(builder);
    }

    private static void writeMappings(XContentBuilder builder) throws IOException {
        builder.startObject().startObject("properties");
        builder.startObject("@timestamp").field("type", "date").endObject();
        for (String field : List.of(WILDCARD_FIELD, "axb", "ab")) {
            builder.startObject(field).field("type", "keyword").endObject();
        }
        builder.endObject().endObject();
    }

    @Override
    public void baselineSettings(Settings.Builder builder) {}

    @Override
    public void contenderSettings(Settings.Builder builder) {
        builder.put("index.mode", "logsdb");
    }

    @Override
    public void indexDocuments(
        CheckedSupplier<List<XContentBuilder>, IOException> baselineSupplier,
        CheckedSupplier<List<XContentBuilder>, IOException> contenderSupplier
    ) throws IOException {
        throw new UnsupportedOperationException("documents are indexed directly by the tests");
    }

    public void testExactRuleOnWildcardFieldNameGrantOnly() throws IOException {
        // Only the wildcard field is kept, not the siblings that an unescaped a*b would also match.
        assertSourcesUnderFls(new String[] { "@timestamp", WILDCARD_FIELD_PATTERN }, new String[] {}, Set.of("@timestamp", WILDCARD_FIELD));
    }

    public void testExactRuleOnWildcardFieldNameExcept() throws IOException {
        // Only the wildcard field is dropped, not the siblings that an unescaped a*b would also match.
        assertSourcesUnderFls(new String[] { "*" }, new String[] { WILDCARD_FIELD_PATTERN }, Set.of("@timestamp", "axb", "ab"));
    }

    private void assertSourcesUnderFls(String[] grant, String[] except, Set<String> expectedFields) throws IOException {
        indexDocument(getBaselineDataStreamName());
        indexDocument(getContenderDataStreamName());

        final String encoded = createFieldLevelSecurityApiKey(grant, except);
        final List<Map<String, Object>> baseline = querySourcesAsApiKey(getBaselineDataStreamName(), encoded);
        final List<Map<String, Object>> contender = querySourcesAsApiKey(getContenderDataStreamName(), encoded);

        assertThat(baseline.size(), equalTo(1));
        assertThat(baseline.get(0).keySet(), equalTo(expectedFields));
        assertThat(contender, equalTo(baseline));
    }

    private void indexDocument(String dataStream) throws IOException {
        final Request request = new Request("POST", "/" + dataStream + "/_doc");
        request.addParameter("refresh", "true");
        request.setJsonEntity("""
            {"@timestamp": "2024-01-01T10:00:00.000Z", "a*b": "star", "axb": "x", "ab": "empty"}""");
        assertOK(performRequestLogged(request, "index into " + dataStream));
    }

    private String createFieldLevelSecurityApiKey(String[] grant, String[] except) throws IOException {
        final XContentBuilder body = XContentBuilder.builder(XContentType.JSON.xContent())
            .startObject()
            .field("name", "fls-wildcard")
            .startObject("role_descriptors")
            .startObject("role")
            .startArray("indices")
            .startObject()
            .array("names", getBaselineDataStreamName(), getContenderDataStreamName())
            .array("privileges", "read")
            .startObject("field_security")
            .array("grant", grant)
            .array("except", except)
            .endObject()
            .endObject()
            .endArray()
            .endObject()
            .endObject()
            .endObject();
        final Request request = new Request("POST", "/_security/api_key");
        request.setJsonEntity(Strings.toString(body));
        final Response response = client.performRequest(request);
        assertOK(response);
        return (String) entityAsMap(response).get("encoded");
    }

    @SuppressWarnings("unchecked")
    private List<Map<String, Object>> querySourcesAsApiKey(String dataStream, String encoded) throws IOException {
        final Request request = new Request("GET", "/" + dataStream + "/_search");
        request.setJsonEntity(Strings.toString(new SearchSourceBuilder().size(10)));
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", "ApiKey " + encoded));
        final Response response = client.performRequest(request);
        assertOK(response);
        final Map<String, Object> map = XContentHelper.convertToMap(XContentType.JSON.xContent(), response.getEntity().getContent(), true);
        final List<Map<String, Object>> hits = (List<Map<String, Object>>) ((Map<String, Object>) map.get("hits")).get("hits");
        return hits.stream()
            .sorted(Comparator.comparing(hit -> (String) hit.get("_id")))
            .map(hit -> (Map<String, Object>) hit.get("_source"))
            .toList();
    }
}
