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
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.settings.SecureString;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.cluster.ElasticsearchCluster;
import org.elasticsearch.test.cluster.LogType;
import org.elasticsearch.test.cluster.local.distribution.DistributionType;
import org.elasticsearch.test.rest.ESRestTestCase;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.junit.After;
import org.junit.Before;
import org.junit.ClassRule;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.elasticsearch.xpack.esql.qa.rest.RestEsqlTestCase.hasCapabilities;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;

/**
 * The fetch phase with security, on a cluster where the fetch crosses the network. The REST client talks to a coordinating
 * only node, and the indices live on the two other nodes. Every query runs with the {@code fetch_phase} pragma and the
 * profile on. A query that fetches checks in its profile that the coordinator sent one fetch request, to the {@link #DATA}
 * node. So the fetch went through the transport authorization of that node. Every query allows partial results, so a
 * query that fails here fails even then.
 * <p>
 * The fetch request carries the index expressions of the query. The data node authorizes it like an index read, with the
 * roles of the user at fetch time, and security replaces the expressions with what the user may read then. The node
 * refuses a shard outside the indices they resolve to. FLS applies again at the fetch. DLS applies when the query phase
 * selects the documents. The fetch reads the selected documents by id and doesn't check DLS again, like the fetch phase of
 * {@code _search}.
 * <p>
 * The data node frees a context itself with the last fetch that reads it. The coordinator frees the other contexts with
 * the free action of {@code _search}, one request per context, as the user who ran the query.
 * <p>
 * The tests that change a role between the phases stall the query phase of {@link #SLOW_INDEX} on the {@link #SLOW} node
 * with {@code error_query}. The data node holds the contexts of its winners meanwhile, and the coordinator fetches once the
 * stalled shard answers.
 */
public class EsqlFetchPhaseSecurityIT extends ESRestTestCase {
    private static final String COORDINATOR = "coordinator";
    private static final String DATA = "data";
    private static final String SLOW = "slow";
    /** The index of a node for {@code cluster.getNodeLog}, in the order the cluster declares them. */
    private static final int DATA_NODE_INDEX = 1;
    private static final int SLOW_NODE_INDEX = 2;

    private static final String PASSWORD = "x-pack-test-password";
    private static final String ADMIN = "fetch_admin";
    /** The user of the queries. Each test gives {@link #ROLE} the privileges it needs. */
    private static final String USER = "fetch_user";
    private static final String ROLE = "fetch_role";

    /** On {@link #DATA}. */
    private static final String INDEX_A = "fetch-a";
    private static final List<List<Object>> DOCS_OF_A = List.of(
        List.of(10, "sales"),
        List.of(20, "engineering"),
        List.of(30, "sales"),
        List.of(40, "engineering")
    );
    /** On {@link #DATA}, with values between those of {@link #INDEX_A}. */
    private static final String INDEX_B = "fetch-b";
    private static final List<List<Object>> DOCS_OF_B = List.of(List.of(15, "sales"), List.of(25, "engineering"), List.of(35, "sales"));
    /** On {@link #SLOW}, with values below all others, so its rows lose the cut. */
    private static final String SLOW_INDEX = "fetch-slow";
    private static final List<List<Object>> DOCS_OF_SLOW = List.of(List.of(1, "sales"), List.of(2, "engineering"));
    /** An alias over {@link #INDEX_A} and {@link #INDEX_B} that keeps the {@code sales} documents. */
    private static final String SALES_ALIAS = "fetch-sales";
    /** Long enough to change a role, short enough for a test. */
    private static final int STALL_SECONDS = 5;

    private static final String FETCH_ACTION = "indices:data/read/esql/fetch";
    /** The free action of {@code _search}, which frees the contexts of the fetch phase too. */
    private static final String FREE_ACTION = "indices:data/read/search[free_context/scroll]";

    private static final String A_AND_B = "FROM " + INDEX_A + "," + INDEX_B + " | SORT value DESC | LIMIT 3 | KEEP value, org";
    private static final String A_AND_SLOW = "FROM " + INDEX_A + "," + SLOW_INDEX + " | SORT value DESC | LIMIT 2 | KEEP value, org";
    private static final String ALL_FETCH_INDICES = "FROM fetch-* | SORT value DESC | LIMIT 2 | KEEP value, org";
    private static final List<List<Object>> SALES_OF_A_AND_B = List.of(List.of(35, "sales"), List.of(30, "sales"), List.of(15, "sales"));

    @ClassRule
    public static ElasticsearchCluster cluster = ElasticsearchCluster.local()
        .distribution(DistributionType.DEFAULT)
        .withNode(node -> node.name(COORDINATOR).setting("node.roles", "[]"))
        .withNode(node -> node.name(DATA).setting("node.roles", "[master, data]"))
        .withNode(node -> node.name(SLOW).setting("node.roles", "[data]"))
        .module("test-error-query")
        .setting("xpack.license.self_generated.type", "trial")
        .setting("xpack.security.enabled", "true")
        .setting("xpack.security.audit.enabled", "true")
        .setting("xpack.security.audit.logfile.events.include", "[\"access_granted\", \"access_denied\"]")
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
        assertBusy(() -> {
            assertThat("open contexts on " + DATA, openContexts(DATA), equalTo(0));
            assertThat("open contexts on " + SLOW, openContexts(SLOW), equalTo(0));
        });
    }

    /**
     * DLS on a column that only the fetch loads selects the rows in the query phase. The fetch loads the rows the query phase
     * selected, so no hidden document comes back.
     */
    public void testDlsOfTheQueryPhaseSelectsTheFetchedRows() throws IOException {
        putRole(indexPrivileges(List.of(INDEX_A, INDEX_B), null, "{\"term\": {\"org\": \"sales\"}}"));
        createIndicesAAndB();
        assertRowsWithAndWithoutTheFetch(userOptions(), A_AND_B, SALES_OF_A_AND_B);
    }

    /**
     * FLS that hides {@code org} on one index hides it in the rows the fetch loads from that index, and only there.
     */
    public void testFlsHidesAFetchedColumnOnTheIndexItCovers() throws IOException {
        putRole(
            indexPrivileges(List.of(INDEX_A), List.of("value", "org"), null),
            indexPrivileges(List.of(INDEX_B), List.of("value"), null)
        );
        createIndicesAAndB();
        assertRowsWithAndWithoutTheFetch(
            userOptions(),
            A_AND_B,
            List.of(List.of(40, "engineering"), Arrays.asList(35, null), List.of(30, "sales"))
        );
    }

    /**
     * A user who runs as {@link #USER} fetches with the roles of {@link #USER}, not with its own.
     */
    public void testRunAsFetchesWithTheRolesOfTheRunAsUser() throws IOException {
        putRole(indexPrivileges(List.of(INDEX_A, INDEX_B), null, "{\"term\": {\"org\": \"sales\"}}"));
        createIndicesAAndB();
        RequestOptions runAs = RequestOptions.DEFAULT.toBuilder().addHeader("es-security-runas-user", USER).build();
        assertRowsWithAndWithoutTheFetch(runAs, A_AND_B, SALES_OF_A_AND_B);
    }

    /**
     * An API key fetches with the role descriptors of the key, which hide {@code org} on {@link #INDEX_B} for an owner who may
     * see everything.
     */
    public void testApiKeyFetchesWithTheRolesOfTheKey() throws IOException {
        createIndicesAAndB();
        Request createKey = new Request("POST", "/_security/api_key");
        createKey.setJsonEntity(
            Strings.format(
                """
                    {"name": "fetch_key", "role_descriptors": {"fetch_key_role": {"indices": [%s, %s]}}}""",
                indexPrivileges(List.of(INDEX_A), List.of("value", "org"), null),
                indexPrivileges(List.of(INDEX_B), List.of("value"), null)
            )
        );
        String encoded = ObjectPath.createFromResponse(client().performRequest(createKey)).evaluate("encoded");
        RequestOptions apiKey = RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", "ApiKey " + encoded).build();
        assertRowsWithAndWithoutTheFetch(
            apiKey,
            A_AND_B,
            List.of(List.of(40, "engineering"), Arrays.asList(35, null), List.of(30, "sales"))
        );
    }

    /**
     * A pattern that matches an index the user may not read resolves without it, in the query phase and again at the fetch.
     * So the fetch only loads the rows of the other index.
     */
    public void testAPatternSkipsTheIndexTheUserMayNotRead() throws IOException {
        putRole(indexPrivileges(List.of(INDEX_A), null, null));
        createIndicesAAndB();
        assertRowsWithAndWithoutTheFetch(userOptions(), ALL_FETCH_INDICES, List.of(List.of(40, "engineering"), List.of(30, "sales")));
    }

    /**
     * Naming an index the user may not read fails before the query phase, with the same 403 as a query without the fetch.
     * The query allows partial results, so the failed resolution of that index doesn't stop it, and security denies the
     * request for the shards of that index.
     */
    public void testNamingAnIndexTheUserMayNotReadFailsLikeWithoutTheFetch() throws IOException {
        putRole(indexPrivileges(List.of(INDEX_A), null, null));
        createIndicesAAndB();
        ResponseException withTheFetch = expectThrows(ResponseException.class, () -> query(userOptions(), A_AND_B, true));
        ResponseException withoutTheFetch = expectThrows(ResponseException.class, () -> query(userOptions(), A_AND_B, false));
        assertThat(withTheFetch.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(withoutTheFetch.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(errorType(withTheFetch), equalTo("security_exception"));
        assertThat(errorType(withoutTheFetch), equalTo("security_exception"));
        assertThat(withTheFetch.getMessage(), containsString("on indices [" + INDEX_B + "]"));
        assertThat(withTheFetch.getMessage(), not(containsString(FETCH_ACTION)));
    }

    /**
     * A role that reads {@link #INDEX_A} and {@link #INDEX_B} only through {@link #SALES_ALIAS} fetches from the data node.
     * The fetch request names the alias, like the query, and the data node authorizes the alias. The role grants nothing on
     * the indices behind it, so a request that named them would be denied. The filter of the alias selects the rows in the
     * query phase.
     */
    public void testAnAliasOnlyRoleFetchesThroughTheAlias() throws Exception {
        putRole(indexPrivileges(List.of(SALES_ALIAS), null, null));
        createIndicesAAndB();
        Request aliases = new Request("POST", "/_aliases");
        aliases.setJsonEntity(Strings.format("""
            {
              "actions": [
                {"add": {"indices": ["%s", "%s"], "alias": "%s", "filter": {"term": {"org": "sales"}}}}
              ]
            }""", INDEX_A, INDEX_B, SALES_ALIAS));
        client().performRequest(aliases);

        String opaqueId = randomAlphaOfLength(10);
        RequestOptions options = userOptions().toBuilder().addHeader("X-Opaque-Id", opaqueId).build();
        String query = "FROM " + SALES_ALIAS + " | SORT value DESC | LIMIT 3 | KEEP value, org";
        assertRowsWithAndWithoutTheFetch(options, query, SALES_OF_A_AND_B);
        assertBusy(() -> assertThat(grantedIndicesOf(DATA_NODE_INDEX, FETCH_ACTION, opaqueId), equalTo(List.of(SALES_ALIAS))));
    }

    /**
     * FLS that starts hiding {@code org} between the phases hides it in the fetched rows: the fetch reads with the roles of
     * the user at fetch time.
     */
    public void testFlsThatChangesBetweenThePhasesHidesTheFetchedColumn() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, null));
        Map<String, Object> response = queryWhileTheRoleChanges(
            userOptions(),
            A_AND_SLOW,
            indexPrivileges(List.of(INDEX_A, SLOW_INDEX), List.of("value"), null)
        );
        assertThat(rows(response), equalTo(List.of(Arrays.asList(40, null), Arrays.asList(30, null))));
        assertThat(fetchedFrom(response), equalTo(List.of(DATA)));
    }

    /**
     * DLS that starts hiding the {@code engineering} documents between the phases doesn't hide the winners the query phase
     * selected: the fetch reads the documents by id and doesn't check DLS again, like the fetch phase of {@code _search}.
     */
    public void testDlsThatChangesBetweenThePhasesKeepsTheRowsOfTheQueryPhase() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, null));
        Map<String, Object> response = queryWhileTheRoleChanges(
            userOptions(),
            A_AND_SLOW,
            indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, "{\"term\": {\"org\": \"sales\"}}")
        );
        assertThat(rows(response), equalTo(List.of(List.of(40, "engineering"), List.of(30, "sales"))));
        assertThat(fetchedFrom(response), equalTo(List.of(DATA)));
    }

    /**
     * A user who loses read on the index of the winners between the phases fails the query, even with
     * {@code allow_partial_results}. The query names that index, and an index named in a request that doesn't ignore
     * unavailable indices stays in it. So the data node denies the fetch with 403 when it authorizes the request. The
     * coordinator still frees the context of the winners with the free action of {@code _search}, so it doesn't wait for
     * its keep-alive.
     */
    public void testReadRevokedOnANamedIndexBetweenThePhasesDeniesTheFetch() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, null));
        String opaqueId = randomAlphaOfLength(10);
        RequestOptions options = userOptions().toBuilder().addHeader("X-Opaque-Id", opaqueId).build();
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> queryWhileTheRoleChanges(options, A_AND_SLOW, indexPrivileges(List.of(SLOW_INDEX), null, null))
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(errorType(e), equalTo("security_exception"));
        assertThat(e.getMessage(), containsString(FETCH_ACTION));
        assertThat(e.getMessage(), containsString(INDEX_A));
        assertBusy(() -> {
            assertThat(indicesOf(auditEventsOf(DATA_NODE_INDEX, "access_denied", FETCH_ACTION, opaqueId)), hasItem(INDEX_A));
            assertThat("the coordinator freed it", grantedEventsOf(DATA_NODE_INDEX, FREE_ACTION, opaqueId), not(empty()));
            assertThat(openContexts(DATA), equalTo(0));
        });
    }

    /**
     * A user who loses read on the index of the winners between the phases fails the query, also when a pattern matched that
     * index. Security resolves the pattern of the fetch request to the indices the user may read at fetch time, without the
     * index of the winners. The data node grants that request, then refuses the shard outside those indices with 400. Its
     * message names a moved alias as the likely cause, because an alias that moves between the phases fails the same way.
     * The coordinator still frees the context of the winners with the free action of {@code _search}.
     */
    public void testReadRevokedOnAPatternBetweenThePhasesRefusesTheShard() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, null));
        String opaqueId = randomAlphaOfLength(10);
        RequestOptions options = userOptions().toBuilder().addHeader("X-Opaque-Id", opaqueId).build();
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> queryWhileTheRoleChanges(options, ALL_FETCH_INDICES, indexPrivileges(List.of(SLOW_INDEX), null, null))
        );
        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(400));
        assertThat(errorType(e), equalTo("illegal_argument_exception"));
        assertThat(e.getMessage(), containsString("isn't in the indices [" + SLOW_INDEX + "] of the fetch request"));
        assertBusy(() -> {
            assertThat(grantedIndicesOf(DATA_NODE_INDEX, FETCH_ACTION, opaqueId), equalTo(List.of(SLOW_INDEX)));
            assertThat("the coordinator freed it", grantedEventsOf(DATA_NODE_INDEX, FREE_ACTION, opaqueId), not(empty()));
            assertThat(openContexts(DATA), equalTo(0));
        });
    }

    /**
     * The data node audits the fetch of the winners as an index read of the user. It frees their context itself, once it
     * answered the fetch, so no free request reaches it. The node of the losers audits the free of their contexts as the
     * free action of {@code _search}, granted to the user.
     */
    public void testTheFetchAndTheFreeAreAuditedAsTheUser() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, null));
        createIndicesAAndSlow();
        String opaqueId = randomAlphaOfLength(10);
        Map<String, Object> response = query(userOptions().toBuilder().addHeader("X-Opaque-Id", opaqueId).build(), A_AND_SLOW, true);
        assertThat(fetchedFrom(response), equalTo(List.of(DATA)));
        assertBusy(() -> {
            assertThat(grantedIndicesOf(DATA_NODE_INDEX, FETCH_ACTION, opaqueId), hasItem(INDEX_A));
            assertThat(grantedEventsOf(SLOW_NODE_INDEX, FREE_ACTION, opaqueId), not(empty()));
            assertThat(openContexts(DATA), equalTo(0));
        });
        assertThat(grantedEventsOf(DATA_NODE_INDEX, FREE_ACTION, opaqueId), empty());
    }

    /**
     * Creates {@link #INDEX_A} and {@link #SLOW_INDEX}, starts {@code query} with the query phase of {@link #SLOW_INDEX}
     * stalled, changes {@link #ROLE} to {@code indexPrivilegesAfter} once the data node holds the contexts of the winners,
     * and returns the response.
     */
    private Map<String, Object> queryWhileTheRoleChanges(RequestOptions options, String query, String indexPrivilegesAfter)
        throws Exception {
        createIndicesAAndSlow();
        long startNanos = System.nanoTime();
        String id = startAsyncQueryWithStall(options, query);
        assertBusy(() -> assertThat(openContexts(DATA), greaterThan(0)));
        putRole(indexPrivilegesAfter);
        // the stall starts after the query does, so the fetch can't have started yet
        assertThat(
            "the role changed before the stall ended",
            System.nanoTime() - startNanos,
            lessThan(TimeUnit.SECONDS.toNanos(STALL_SECONDS))
        );
        return awaitAsyncQuery(options, id);
    }

    private void createIndicesAAndB() throws IOException {
        createIndex(INDEX_A, DATA, DOCS_OF_A);
        createIndex(INDEX_B, DATA, DOCS_OF_B);
    }

    private void createIndicesAAndSlow() throws IOException {
        createIndex(INDEX_A, DATA, DOCS_OF_A);
        createIndex(SLOW_INDEX, SLOW, DOCS_OF_SLOW);
    }

    /**
     * One shard on {@code node}, with a document for each {@code value} and {@code org} of {@code docs}.
     */
    private void createIndex(String index, String node, List<List<Object>> docs) throws IOException {
        Request create = new Request("PUT", "/" + index);
        create.setJsonEntity(Strings.format("""
            {
              "settings": {"number_of_shards": 1, "number_of_replicas": 0, "index.routing.allocation.require._name": "%s"},
              "mappings": {"properties": {"value": {"type": "long"}, "org": {"type": "keyword"}}}
            }""", node));
        client().performRequest(create);
        StringBuilder bulk = new StringBuilder();
        for (List<Object> doc : docs) {
            bulk.append("{\"index\":{}}\n");
            bulk.append(Strings.format("{\"value\": %s, \"org\": \"%s\"}\n", doc.get(0), doc.get(1)));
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
     * Runs {@code query} with and without the fetch, and checks that both return {@code expected}. Only the first fetches,
     * with one request to the data node.
     */
    private void assertRowsWithAndWithoutTheFetch(RequestOptions options, String query, List<List<Object>> expected) throws IOException {
        Map<String, Object> withTheFetch = query(options, query, true);
        assertThat(rows(withTheFetch), equalTo(expected));
        assertThat(fetchedFrom(withTheFetch), equalTo(List.of(DATA)));
        Map<String, Object> withoutTheFetch = query(options, query, false);
        assertThat(rows(withoutTheFetch), equalTo(expected));
        assertThat(fetchedFrom(withoutTheFetch), empty());
    }

    private Map<String, Object> query(RequestOptions options, String query, boolean fetchPhase) throws IOException {
        Request request = new Request("POST", "/_query");
        request.addParameter("allow_partial_results", "true");
        request.setJsonEntity(body(query, fetchPhase, false));
        request.setOptions(options);
        return entityAsMap(client().performRequest(request));
    }

    private String startAsyncQueryWithStall(RequestOptions options, String query) throws IOException {
        Request request = new Request("POST", "/_query/async");
        request.addParameter("allow_partial_results", "true");
        request.setJsonEntity(body(query, true, true));
        request.setOptions(options);
        Map<String, Object> response = entityAsMap(client().performRequest(request));
        assertThat("the stall keeps the query running", response.get("is_running"), equalTo(true));
        return (String) response.get("id");
    }

    private Map<String, Object> awaitAsyncQuery(RequestOptions options, String id) throws IOException {
        Request request = new Request("GET", "/_query/async/" + id);
        request.addParameter("wait_for_completion_timeout", (STALL_SECONDS * 6) + "s");
        request.setOptions(options);
        Map<String, Object> response = entityAsMap(client().performRequest(request));
        assertThat(response.get("is_running"), equalTo(false));
        return response;
    }

    /**
     * The body of a query with the {@code fetch_phase} pragma set to {@code fetchPhase} and the profile on. A stalled query
     * runs asynchronously and stalls the query phase of {@link #SLOW_INDEX} for {@link #STALL_SECONDS}.
     */
    private static String body(String query, boolean fetchPhase, boolean stall) throws IOException {
        XContentBuilder json = JsonXContent.contentBuilder().startObject();
        json.field("query", query);
        json.field("profile", true);
        json.field("accept_pragma_risks", true);
        json.startObject("pragma").field("fetch_phase", fetchPhase).endObject();
        if (stall) {
            json.field("wait_for_completion_timeout", "0s");
            json.field("keep_on_completion", false);
            json.startObject("filter").startObject("error_query").startArray("indices");
            json.startObject().field("name", SLOW_INDEX).field("error_type", "none").field("stall_time_seconds", STALL_SECONDS).endObject();
            json.endArray().endObject().endObject();
        }
        return Strings.toString(json.endObject());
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

    private static String errorType(ResponseException e) throws IOException {
        return ObjectPath.createFromResponse(e.getResponse()).evaluate("error.type");
    }

    private int openContexts(String node) throws IOException {
        Response response = client().performRequest(new Request("GET", "/_nodes/" + node + "/stats/indices/search"));
        Map<String, Object> nodes = ObjectPath.createFromResponse(response).evaluate("nodes");
        int open = 0;
        for (Object stats : nodes.values()) {
            open += (Integer) ObjectPath.evaluate(stats, "indices.search.open_contexts");
        }
        return open;
    }

    /**
     * The indices of every {@code access_granted} event for {@code action} of {@link #USER} in the audit log of the node at
     * {@code nodeIndex}, for the requests of the query with {@code opaqueId}.
     */
    private static List<String> grantedIndicesOf(int nodeIndex, String action, String opaqueId) throws IOException {
        return indicesOf(grantedEventsOf(nodeIndex, action, opaqueId));
    }

    private static List<String> indicesOf(List<Map<String, Object>> events) {
        List<String> indices = new ArrayList<>();
        for (Map<String, Object> event : events) {
            for (Object index : (List<?>) event.get("indices")) {
                indices.add((String) index);
            }
        }
        return indices;
    }

    /**
     * Every {@code access_granted} event for {@code action} of {@link #USER} in the audit log of the node at
     * {@code nodeIndex}, for the requests of the query with {@code opaqueId}. The free action names no index.
     */
    private static List<Map<String, Object>> grantedEventsOf(int nodeIndex, String action, String opaqueId) throws IOException {
        return auditEventsOf(nodeIndex, "access_granted", action, opaqueId);
    }

    /**
     * Every {@code eventAction} event for {@code action} of {@link #USER} in the audit log of the node at {@code nodeIndex},
     * for the requests of the query with {@code opaqueId}.
     */
    private static List<Map<String, Object>> auditEventsOf(int nodeIndex, String eventAction, String action, String opaqueId)
        throws IOException {
        List<Map<String, Object>> events = new ArrayList<>();
        try (InputStream log = cluster.getNodeLog(nodeIndex, LogType.AUDIT)) {
            for (String line : Streams.readAllLines(log)) {
                // the node may still be writing the last line
                if (line.startsWith("{") == false || line.endsWith("}") == false) {
                    continue;
                }
                Map<String, Object> event = XContentHelper.convertToMap(XContentType.JSON.xContent(), line, false);
                if (eventAction.equals(event.get("event.action"))
                    && action.equals(event.get("action"))
                    && USER.equals(event.get("user.name"))
                    && opaqueId.equals(event.get("opaque_id"))) {
                    events.add(event);
                }
            }
        }
        return events;
    }

    private static RequestOptions userOptions() {
        return RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", basicAuth(USER)).build();
    }

    private static String basicAuth(String user) {
        return basicAuthHeaderValue(user, new SecureString(PASSWORD.toCharArray()));
    }
}
