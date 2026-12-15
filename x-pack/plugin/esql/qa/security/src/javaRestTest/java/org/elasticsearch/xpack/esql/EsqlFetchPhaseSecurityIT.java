/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql;

import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;

/**
 * The fetch phase with document and field level security, end to end, on a cluster where the fetch crosses the network. The
 * REST client talks to a coordinating only node, and the indices live on the {@link #DATA} node. So every fetch request goes
 * through the transport authorization of the data node, with the roles of the user. {@code EsqlSecurityIT} checks the same on
 * one node, where the fetch goes through the local transport.
 * <p>
 * Each test runs its query with the {@code fetch_phase} pragma on and off. Both must return the same rows, and only the first
 * fetches, with one request to the data node. Each test runs on indices with stored {@code _source} and on indices with
 * synthetic {@code _source}. The fetch loads {@code message}, a {@code text} field, from the {@code _source} of each.
 * <p>
 * DLS applies when the query phase selects the documents. The fetch reads the selected documents by id, like the fetch phase
 * of {@code _search}. FLS applies again at the fetch.
 * <p>
 * The {@code LOAD_ALL} tests run the same on indices that map only {@code value} and {@code org}, so {@code message} and
 * {@code secret} are in the {@code _source} only and come back in the {@code _unmapped_fields} column, and check that FLS and DLS
 * apply to that column too.
 */
public class EsqlFetchPhaseSecurityIT extends ESRestTestCase {
    private static final String COORDINATOR = "coordinator";
    private static final String DATA = "data";

    private static final String PASSWORD = "x-pack-test-password";
    private static final String ADMIN = "fetch_admin";
    /** The user of the queries. Each test gives {@link #ROLE} the privileges it needs. */
    private static final String USER = "fetch_user";
    private static final String ROLE = "fetch_role";

    private static final String INDEX_A = "fetch-a";
    private static final List<List<Object>> DOCS_OF_A = List.of(
        List.of(10, "sales"),
        List.of(20, "engineering"),
        List.of(30, "sales"),
        List.of(40, "engineering")
    );
    /** With values between those of {@link #INDEX_A}, so the top rows come from both indices. */
    private static final String INDEX_B = "fetch-b";
    private static final List<List<Object>> DOCS_OF_B = List.of(List.of(15, "sales"), List.of(25, "engineering"), List.of(35, "sales"));

    private static final String QUERY = "FROM " + INDEX_A + "," + INDEX_B + " | SORT value DESC | LIMIT 3 | KEEP value, org, message";

    /** Reads {@code message} and {@code secret} from the {@code _source}: the columns are {@code org}, {@code value}, {@code _unmapped_fields}. */
    private static final String LOAD_ALL_QUERY = "SET unmapped_fields=\"LOAD_ALL\"; FROM "
        + INDEX_A
        + ","
        + INDEX_B
        + " | SORT value DESC | LIMIT 4";

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .withNode(node -> node.name(COORDINATOR).setting("node.roles", "[]"))
        .withNode(node -> node.name(DATA).setting("node.roles", "[master, data]"))
        // synthetic _source needs a license that allows it
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.security.enabled", "true")
        .user(ADMIN, PASSWORD, "superuser", false)
        .user(USER, PASSWORD, ROLE, false)
        .build();

    @Override
    protected String getTestRestCluster() {
        return cluster.getHttpAddress(0);
    }

    @Override
    protected Settings restClientSettings() {
        return Settings.builder().put(ThreadContext.PREFIX + ".Authorization", basicAuth(ADMIN)).build();
    }

    @Before
    public void checkTheFetchPhaseIsAvailable() throws IOException {
        assumeTrue("the cluster runs the fetch phase", hasCapabilities(adminClient(), List.of("fetch_phase")));
    }

    @After
    public void checkNoContextIsLeft() throws Exception {
        assertBusy(() -> assertThat("open contexts on " + DATA, openContexts(), equalTo(0)));
    }

    public void testDlsSelectsTheFetchedRowsWithStoredSource() throws IOException {
        assertDlsSelectsTheFetchedRows("stored");
    }

    public void testDlsSelectsTheFetchedRowsWithSyntheticSource() throws IOException {
        assertDlsSelectsTheFetchedRows("synthetic");
    }

    public void testFlsHidesAFetchedFieldWithStoredSource() throws IOException {
        assertFlsHidesAFetchedField("stored");
    }

    public void testFlsHidesAFetchedFieldWithSyntheticSource() throws IOException {
        assertFlsHidesAFetchedField("synthetic");
    }

    /**
     * DLS that keeps the {@code sales} documents selects the rows in the query phase. The fetch loads the rows the query phase
     * selected, so no hidden document comes back.
     */
    private void assertDlsSelectsTheFetchedRows(String sourceMode) throws IOException {
        putRole(indexPrivileges(List.of(INDEX_A, INDEX_B), null, "{\"term\": {\"org\": \"sales\"}}"));
        createIndices(sourceMode);
        assertRowsWithAndWithoutTheFetch(
            List.of(List.of(35, "sales", "sales 35"), List.of(30, "sales", "sales 30"), List.of(15, "sales", "sales 15"))
        );
    }

    /**
     * FLS that grants {@code message} on {@link #INDEX_A} and not on {@link #INDEX_B} hides it in the rows fetched from
     * {@link #INDEX_B} only.
     */
    private void assertFlsHidesAFetchedField(String sourceMode) throws IOException {
        putRole(
            indexPrivileges(List.of(INDEX_A), List.of("value", "org", "message"), null),
            indexPrivileges(List.of(INDEX_B), List.of("value", "org"), null)
        );
        createIndices(sourceMode);
        assertRowsWithAndWithoutTheFetch(
            List.of(List.of(40, "engineering", "engineering 40"), Arrays.asList(35, "sales", null), List.of(30, "sales", "sales 30"))
        );
    }

    public void testLoadAllFlsHidesUnmappedFieldsWithStoredSource() throws IOException {
        assertLoadAllFlsHidesUnmappedFields("stored");
    }

    public void testLoadAllFlsHidesUnmappedFieldsWithSyntheticSource() throws IOException {
        assertLoadAllFlsHidesUnmappedFields("synthetic");
    }

    public void testLoadAllDlsSelectsTheRowsWithStoredSource() throws IOException {
        assertLoadAllDlsSelectsTheRows("stored");
    }

    public void testLoadAllDlsSelectsTheRowsWithSyntheticSource() throws IOException {
        assertLoadAllDlsSelectsTheRows("synthetic");
    }

    public void testLoadAllFlsAndDlsWithStoredSource() throws IOException {
        assertLoadAllFlsAndDls("stored");
    }

    public void testLoadAllFlsAndDlsWithSyntheticSource() throws IOException {
        assertLoadAllFlsAndDls("synthetic");
    }

    /**
     * FLS that grants {@code message} on {@link #INDEX_A} and not on {@link #INDEX_B}, and neither role grants {@code secret}. The
     * {@code _unmapped_fields} of a row holds only what the role may see: {@code message} on the rows of {@link #INDEX_A}, nothing
     * on those of {@link #INDEX_B}, and {@code secret} on none.
     */
    private void assertLoadAllFlsHidesUnmappedFields(String sourceMode) throws IOException {
        putRole(
            indexPrivileges(List.of(INDEX_A), List.of("value", "org", "message"), null),
            indexPrivileges(List.of(INDEX_B), List.of("value", "org"), null)
        );
        createUnmappedIndices(sourceMode);
        assertRowsWithAndWithoutTheFetch(
            LOAD_ALL_QUERY,
            List.of(
                List.of("engineering", 40, Map.of("message", "engineering 40")),
                Arrays.asList("sales", 35, null),
                List.of("sales", 30, Map.of("message", "sales 30")),
                Arrays.asList("engineering", 25, null)
            )
        );
    }

    /** DLS that keeps the {@code sales} documents: no row of another {@code org} comes back, and its fields are not read. */
    private void assertLoadAllDlsSelectsTheRows(String sourceMode) throws IOException {
        putRole(indexPrivileges(List.of(INDEX_A, INDEX_B), null, "{\"term\": {\"org\": \"sales\"}}"));
        createUnmappedIndices(sourceMode);
        assertRowsWithAndWithoutTheFetch(
            LOAD_ALL_QUERY,
            List.of(
                List.of("sales", 35, Map.of("message", "sales 35", "secret", "secret of 35")),
                List.of("sales", 30, Map.of("message", "sales 30", "secret", "secret of 30")),
                List.of("sales", 15, Map.of("message", "sales 15", "secret", "secret of 15")),
                List.of("sales", 10, Map.of("message", "sales 10", "secret", "secret of 10"))
            )
        );
    }

    /** Both: the rows are the {@code sales} ones, and {@code _unmapped_fields} holds what FLS grants for each index. */
    private void assertLoadAllFlsAndDls(String sourceMode) throws IOException {
        String sales = "{\"term\": {\"org\": \"sales\"}}";
        putRole(
            indexPrivileges(List.of(INDEX_A), List.of("value", "org", "message"), sales),
            indexPrivileges(List.of(INDEX_B), List.of("value", "org"), sales)
        );
        createUnmappedIndices(sourceMode);
        assertRowsWithAndWithoutTheFetch(
            LOAD_ALL_QUERY,
            List.of(
                Arrays.asList("sales", 35, null),
                List.of("sales", 30, Map.of("message", "sales 30")),
                Arrays.asList("sales", 15, null),
                List.of("sales", 10, Map.of("message", "sales 10"))
            )
        );
    }

    private void createUnmappedIndices(String sourceMode) throws IOException {
        createUnmappedIndex(INDEX_A, sourceMode, DOCS_OF_A);
        createUnmappedIndex(INDEX_B, sourceMode, DOCS_OF_B);
    }

    /**
     * Like {@link #createIndex}, but only {@code value} and {@code org} are mapped ({@code dynamic: false}), so {@code message} and
     * {@code secret} are in the {@code _source} only.
     */
    private void createUnmappedIndex(String index, String sourceMode, List<List<Object>> docs) throws IOException {
        Request create = new Request("PUT", "/" + index);
        create.setJsonEntity(Strings.format("""
            {
              "settings": {"number_of_shards": 1, "number_of_replicas": 0, "index.mapping.source.mode": "%s"},
              "mappings": {"dynamic": false, "properties": {"value": {"type": "long"}, "org": {"type": "keyword"}}}
            }""", sourceMode));
        client().performRequest(create);
        StringBuilder bulk = new StringBuilder();
        for (List<Object> doc : docs) {
            bulk.append("{\"index\":{}}\n");
            bulk.append(
                Strings.format(
                    "{\"value\": %s, \"org\": \"%s\", \"message\": \"%s %s\", \"secret\": \"secret of %s\"}\n",
                    doc.get(0),
                    doc.get(1),
                    doc.get(1),
                    doc.get(0),
                    doc.get(0)
                )
            );
        }
        Request request = new Request("POST", "/" + index + "/_bulk");
        request.addParameter("refresh", "true");
        request.setJsonEntity(bulk.toString());
        assertThat(ObjectPath.createFromResponse(client().performRequest(request)).evaluate("errors"), equalTo(false));
    }

    private void createIndices(String sourceMode) throws IOException {
        createIndex(INDEX_A, sourceMode, DOCS_OF_A);
        createIndex(INDEX_B, sourceMode, DOCS_OF_B);
    }

    /**
     * One shard, with a document for each {@code value} and {@code org} of {@code docs}, and a {@code message} made of both.
     */
    private void createIndex(String index, String sourceMode, List<List<Object>> docs) throws IOException {
        Request create = new Request("PUT", "/" + index);
        create.setJsonEntity(Strings.format("""
            {
              "settings": {"number_of_shards": 1, "number_of_replicas": 0, "index.mapping.source.mode": "%s"},
              "mappings": {"properties": {"value": {"type": "long"}, "org": {"type": "keyword"}, "message": {"type": "text"}}}
            }""", sourceMode));
        client().performRequest(create);
        StringBuilder bulk = new StringBuilder();
        for (List<Object> doc : docs) {
            bulk.append("{\"index\":{}}\n");
            bulk.append(
                Strings.format("{\"value\": %s, \"org\": \"%s\", \"message\": \"%s %s\"}\n", doc.get(0), doc.get(1), doc.get(1), doc.get(0))
            );
        }
        Request request = new Request("POST", "/" + index + "/_bulk");
        request.addParameter("refresh", "true");
        request.setJsonEntity(bulk.toString());
        assertThat(ObjectPath.createFromResponse(client().performRequest(request)).evaluate("errors"), equalTo(false));
    }

    private void putRole(String... indexPrivileges) throws IOException {
        Request request = new Request("PUT", "/_security/role/" + ROLE);
        request.setJsonEntity("{\"indices\": [" + String.join(", ", indexPrivileges) + "]}");
        client().performRequest(request);
    }

    /**
     * Read on {@code names}, with FLS that grants {@code grantedFields} and DLS {@code query} when they aren't {@code null}.
     */
    private static String indexPrivileges(List<String> names, @Nullable List<String> grantedFields, @Nullable String query) {
        StringBuilder privileges = new StringBuilder("{\"names\": [");
        privileges.append(String.join(", ", names.stream().map(name -> "\"" + name + "\"").toList()));
        privileges.append("], \"privileges\": [\"read\"]");
        if (grantedFields != null) {
            privileges.append(", \"field_security\": {\"grant\": [");
            privileges.append(String.join(", ", grantedFields.stream().map(field -> "\"" + field + "\"").toList()));
            privileges.append("]}");
        }
        if (query != null) {
            privileges.append(", \"query\": ").append(query);
        }
        return privileges.append("}").toString();
    }

    /**
     * Runs {@link #QUERY} as {@link #USER} with and without the fetch, and checks that both return {@code expected}. Only the
     * first fetches, with one request to the data node.
     */
    private void assertRowsWithAndWithoutTheFetch(List<List<Object>> expected) throws IOException {
        assertRowsWithAndWithoutTheFetch(QUERY, expected);
    }

    private void assertRowsWithAndWithoutTheFetch(String query, List<List<Object>> expected) throws IOException {
        Map<String, Object> withTheFetch = query(query, true);
        assertThat(rows(withTheFetch), equalTo(expected));
        assertThat(fetchedFrom(withTheFetch), equalTo(List.of(DATA)));
        Map<String, Object> withoutTheFetch = query(query, false);
        assertThat(rows(withoutTheFetch), equalTo(expected));
        assertThat(fetchedFrom(withoutTheFetch), empty());
    }

    /**
     * Runs {@link #QUERY} as {@link #USER}, profiled, with the {@code fetch_phase} pragma set to {@code fetchPhase}.
     */
    private Map<String, Object> query(String query, boolean fetchPhase) throws IOException {
        XContentBuilder json = JsonXContent.contentBuilder().startObject();
        json.field("query", query);
        json.field("profile", true);
        json.field("accept_pragma_risks", true);
        json.startObject("pragma").field("fetch_phase", fetchPhase).endObject();
        Request request = new Request("POST", "/_query");
        request.setJsonEntity(Strings.toString(json.endObject()));
        request.setOptions(RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", basicAuth(USER)));
        return entityAsMap(client().performRequest(request));
    }

    @SuppressWarnings("unchecked")
    private static List<List<Object>> rows(Map<String, Object> response) {
        return (List<List<Object>>) response.get("values");
    }

    /**
     * The node of each fetch request that answered, from the status of the fetch operators in the profile.
     */
    private static List<String> fetchedFrom(Map<String, Object> response) {
        List<String> nodes = new ArrayList<>();
        for (Object driver : (List<?>) ((Map<?, ?>) response.get("profile")).get("drivers")) {
            for (Object operator : (List<?>) ((Map<?, ?>) driver).get("operators")) {
                if (String.valueOf(((Map<?, ?>) operator).get("operator")).startsWith("FetchOperator")) {
                    Map<?, ?> status = (Map<?, ?>) ((Map<?, ?>) operator).get("status");
                    for (Object node : (List<?>) status.get("nodes")) {
                        nodes.add((String) ((Map<?, ?>) node).get("node"));
                    }
                }
            }
        }
        return nodes;
    }

    private int openContexts() throws IOException {
        Response response = client().performRequest(new Request("GET", "/_nodes/" + DATA + "/stats/indices/search"));
        Map<String, Object> nodes = ObjectPath.createFromResponse(response).evaluate("nodes");
        int open = 0;
        for (Object stats : nodes.values()) {
            open += (Integer) ObjectPath.evaluate(stats, "indices.search.open_contexts");
        }
        return open;
    }

    private static String basicAuth(String user) {
        return basicAuthHeaderValue(user, new SecureString(PASSWORD.toCharArray()));
    }
}
