/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.remotecluster;

import org.elasticsearch.Build;
import org.elasticsearch.client.Request;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.Response;
import org.elasticsearch.client.ResponseException;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.io.Streams;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.test.cluster.LogType;
import org.elasticsearch.test.cluster.local.LocalClusterConfigProvider;
import org.elasticsearch.test.rest.ObjectPath;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.elasticsearch.xcontent.json.JsonXContent;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.not;

/**
 * The ES|QL fetch phase over a remote cluster with security, under one of the two security models of remote clusters.
 * <p>
 * The coordinator of the querying cluster reaches the fulfilling cluster through {@link #GATEWAY_NODE}, which holds no index. So
 * every fetch goes through that node to the node that holds the documents. The gateway authorizes the forwarded request by its
 * action. The data node authorizes it like an index read of the query, with the roles the user has on the fulfilling cluster at
 * that time. The fetch reads the readers of the query's snapshot, which are open on the fulfilling cluster from the start.
 * <p>
 * The tests that change a role between the phases stall the query phase of {@link #SLOW_INDEX} on the querying cluster with
 * {@code error_query}. The remote query phase ran meanwhile, and the coordinator fetches once the stalled shard answers. Like
 * a query over the local cluster, FLS follows the role at fetch time, DLS keeps the documents of the query phase, and losing
 * read fails the query.
 */
public abstract class AbstractRemoteClusterSecurityEsqlFetchIT extends AbstractRemoteClusterSecurityTestCase {
    /** The index of each node of the fulfilling cluster, in the order the cluster declares them. */
    protected static final int GATEWAY_NODE_INDEX = 0;
    protected static final int DATA_NODE_INDEX = 1;
    protected static final String FULFILLING_CLUSTER_NAME = "fulfilling-cluster";
    private static final String GATEWAY_NODE = FULFILLING_CLUSTER_NAME + "-" + GATEWAY_NODE_INDEX;
    private static final String DATA_NODE = FULFILLING_CLUSTER_NAME + "-" + DATA_NODE_INDEX;

    /** The user of the queries. Each test gives {@link #ROLE} the privileges it needs. */
    protected static final String FETCH_USER = "fetch_user";
    protected static final String ROLE = "fetch_role";

    /** On {@link #DATA_NODE}. */
    private static final String INDEX_A = "fetch-a";
    private static final List<List<Object>> DOCS_OF_A = List.of(
        List.of(10, "sales"),
        List.of(20, "engineering"),
        List.of(30, "sales"),
        List.of(40, "engineering")
    );
    /** On {@link #DATA_NODE}, with values between those of {@link #INDEX_A}. */
    private static final String INDEX_B = "fetch-b";
    private static final List<List<Object>> DOCS_OF_B = List.of(List.of(15, "sales"), List.of(25, "engineering"), List.of(35, "sales"));
    /** On the querying cluster, with values below all others, so its rows lose the cut. */
    protected static final String SLOW_INDEX = "fetch-slow";
    private static final List<List<Object>> DOCS_OF_SLOW = List.of(List.of(1, "sales"), List.of(2, "engineering"));
    /**
     * Long enough to change a role on a slow machine before the fetch starts. The tests wait half of it at most for the remote query
     * phase, so the other half is left for the change.
     */
    private static final int STALL_SECONDS = 60;

    private static final String QUERY_PHASE_ACTION = "indices:data/read/esql/data";
    private static final String FETCH_ACTION = "indices:data/read/esql/fetch";
    private static final String PROXY_ACTION_PREFIX = "internal:transport/proxy/";

    private static final String A_AND_B = "FROM "
        + REMOTE_CLUSTER_ALIAS
        + ":"
        + INDEX_A
        + ","
        + REMOTE_CLUSTER_ALIAS
        + ":"
        + INDEX_B
        + " | SORT value DESC | LIMIT 3 | KEEP value, org";
    private static final String FORK_OF_A_AND_B = "FROM "
        + REMOTE_CLUSTER_ALIAS
        + ":"
        + INDEX_A
        + ","
        + REMOTE_CLUSTER_ALIAS
        + ":"
        + INDEX_B
        + " | FORK (WHERE value > 10 | SORT value DESC | LIMIT 5) (WHERE value < 35 | SORT value DESC | LIMIT 5)"
        + " | SORT value DESC, _fork | LIMIT 3 | KEEP value, org, _fork";
    private static final String A_AND_SLOW = "FROM "
        + REMOTE_CLUSTER_ALIAS
        + ":"
        + INDEX_A
        + ","
        + SLOW_INDEX
        + " | SORT value DESC | LIMIT 2 | KEEP value, org";

    /**
     * Adds {@code error_query} to a cluster. A node of a release build doesn't start with a test module, and every test here is
     * skipped in one.
     */
    protected static final LocalClusterConfigProvider errorQueryInSnapshotBuilds = cluster -> {
        if (Build.current().isSnapshot()) {
            cluster.module("test-error-query");
        }
    };

    /**
     * Connects the querying cluster to the fulfilling cluster through {@link #GATEWAY_NODE}, with {@code skip_unavailable} on. So a
     * test that expects a failure shows that the query doesn't skip the cluster instead.
     */
    protected abstract void configureRemoteClusterThroughTheGateway() throws Exception;

    /**
     * Gives {@link #FETCH_USER} the index privileges {@code indexPrivileges} on the indices of the fulfilling cluster, where
     * the security model of the subclass reads them from, and the same ones on the querying cluster. So a query that reads
     * {@link #SLOW_INDEX} needs them to name it.
     */
    protected abstract void putRole(String... indexPrivileges) throws IOException;

    @Before
    public void connectAndCreateTheUser() throws Exception {
        assumeTrue("the fetch across clusters reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        assumeTrue("the fetch_phase pragma needs a snapshot build", Build.current().isSnapshot());
        configureRemoteClusterThroughTheGateway();
        Request putUser = new Request("PUT", "/_security/user/" + FETCH_USER);
        putUser.setJsonEntity(Strings.format("""
            {"password": "%s", "roles": ["%s"]}""", PASS, ROLE));
        assertOK(adminClient().performRequest(putUser));
    }

    @After
    public void checkNoContextIsLeftAndDeleteIndices() throws Exception {
        // checks before the delete, which closes the contexts of the deleted indices
        try {
            assertBusy(() -> {
                assertThat("open contexts on " + DATA_NODE, openContexts(DATA_NODE), equalTo(0));
                Response local = adminClient().performRequest(new Request("GET", "/_nodes/stats/indices/search"));
                Map<String, Object> nodes = ObjectPath.createFromResponse(local).evaluate("nodes");
                for (Object stats : nodes.values()) {
                    assertThat(
                        "open contexts on the querying cluster",
                        ObjectPath.evaluate(stats, "indices.search.open_contexts"),
                        equalTo(0)
                    );
                }
            });
        } finally {
            Request delete = new Request("DELETE", "/fetch-*");
            delete.addParameter("ignore_unavailable", "true");
            assertOK(performRequestAgainstFulfillingCluster(delete));
            Request deleteSlow = new Request("DELETE", "/" + SLOW_INDEX);
            deleteSlow.addParameter("ignore_unavailable", "true");
            assertOK(adminClient().performRequest(deleteSlow));
        }
    }

    /**
     * The gateway node forwards the fetch of the winners to the data node, which loads them as an index read of the user.
     */
    public void testTheGatewayForwardsTheFetchOfTheWinners() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, INDEX_B), null, null));
        createIndicesAAndB();
        String opaqueId = randomAlphaOfLength(10);
        RequestOptions options = userOptions().toBuilder().addHeader("X-Opaque-Id", opaqueId).build();

        assertRowsWithAndWithoutTheFetch(options, A_AND_B, List.of(List.of(40, "engineering"), List.of(35, "sales"), List.of(30, "sales")));

        assertBusy(() -> {
            assertThat(grantedActionsOf(GATEWAY_NODE_INDEX, opaqueId), hasItem(PROXY_ACTION_PREFIX + FETCH_ACTION));
            assertThat(grantedIndicesOf(DATA_NODE_INDEX, FETCH_ACTION, opaqueId), hasItem(INDEX_A));
            assertThat("the gateway holds no index", grantedIndicesOf(GATEWAY_NODE_INDEX, FETCH_ACTION, opaqueId), empty());
        });
    }

    /**
     * DLS of the remote role on a column that only the fetch loads selects the rows in the query phase, and the fetch loads
     * the rows the query phase selected.
     */
    public void testDlsOfTheRemoteRoleSelectsTheFetchedRows() throws IOException {
        putRole(indexPrivileges(List.of(INDEX_A, INDEX_B), null, "{\"term\": {\"org\": \"sales\"}}"));
        createIndicesAAndB();

        assertRowsWithAndWithoutTheFetch(userOptions(), A_AND_B, List.of(List.of(35, "sales"), List.of(30, "sales"), List.of(15, "sales")));
    }

    /**
     * FLS of the remote role that hides {@code org} on one index hides it in the rows the fetch loads from that index only.
     */
    public void testFlsOfTheRemoteRoleHidesAFetchedColumnOnTheIndexItCovers() throws IOException {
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
     * The branches of a {@code FORK} and the fetch after their merge read the remote cluster as the user. DLS selects the rows of
     * each branch, and FLS hides {@code org} in the rows of the index it covers.
     */
    public void testAForkFetchesWhatTheRemoteRoleGrants() throws IOException {
        String salesOnly = "{\"term\": {\"org\": \"sales\"}}";
        putRole(
            indexPrivileges(List.of(INDEX_A), List.of("value", "org"), salesOnly),
            indexPrivileges(List.of(INDEX_B), List.of("value"), salesOnly)
        );
        createIndicesAAndB();

        assertRowsWithAndWithoutTheFetch(
            userOptions(),
            FORK_OF_A_AND_B,
            List.of(Arrays.asList(35, null, "fork1"), List.of(30, "sales", "fork1"), List.of(30, "sales", "fork2"))
        );
    }

    /**
     * FLS that starts hiding {@code org} between the phases hides it in the fetched rows: the remote data node reads with the
     * roles of the user at fetch time.
     */
    public void testFlsThatChangesBetweenThePhasesHidesTheFetchedColumn() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, null));

        Map<String, Object> response = queryWhileTheRoleChanges(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), List.of("value"), null));

        assertThat(rows(response), equalTo(List.of(Arrays.asList(40, null), Arrays.asList(30, null))));
        assertThat(fetchedFrom(response), equalTo(List.of(DATA_NODE)));
    }

    /**
     * DLS that starts hiding the {@code engineering} documents between the phases doesn't hide the winners the query phase
     * selected: the remote data node reads the documents by id, like the fetch phase of {@code _search}.
     */
    public void testDlsThatChangesBetweenThePhasesKeepsTheRowsOfTheQueryPhase() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, null));

        Map<String, Object> response = queryWhileTheRoleChanges(
            indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, "{\"term\": {\"org\": \"sales\"}}")
        );

        assertThat(rows(response), equalTo(List.of(List.of(40, "engineering"), List.of(30, "sales"))));
        assertThat(fetchedFrom(response), equalTo(List.of(DATA_NODE)));
    }

    /**
     * A user who loses read on the index of the winners between the phases fails the query. Neither
     * {@code allow_partial_results} nor {@code skip_unavailable}, both on here, hides that the remote data node denied the fetch.
     */
    public void testReadRevokedBetweenThePhasesFailsTheQuery() throws Exception {
        putRole(indexPrivileges(List.of(INDEX_A, SLOW_INDEX), null, null));
        ResponseException e = expectThrows(
            ResponseException.class,
            () -> queryWhileTheRoleChanges(indexPrivileges(List.of(SLOW_INDEX), null, null))
        );

        assertThat(e.getResponse().getStatusLine().getStatusCode(), equalTo(403));
        assertThat(e.getMessage(), containsString(FETCH_ACTION));
    }

    /**
     * Read on {@code names}, with FLS that grants {@code grantedFields} and DLS {@code query} when they aren't {@code null}.
     */
    protected static String indexPrivileges(List<String> names, @Nullable List<String> grantedFields, @Nullable String query) {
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
     * Creates {@link #INDEX_A} and {@link #SLOW_INDEX}, starts {@link #A_AND_SLOW} with the query phase of {@link #SLOW_INDEX}
     * stalled, changes {@link #ROLE} to {@code indexPrivilegesAfter} once the remote data node authorized its query phase, and
     * returns the response. The readers of the snapshot don't tell when that happened, since they are open before it.
     */
    private Map<String, Object> queryWhileTheRoleChanges(String indexPrivilegesAfter) throws Exception {
        createIndicesAAndSlow();
        String opaqueId = randomAlphaOfLength(10);
        RequestOptions options = userOptions().toBuilder().addHeader("X-Opaque-Id", opaqueId).build();
        String id = startAsyncQueryWithStall(options, A_AND_SLOW);
        try {
            assertBusy(
                () -> assertThat(grantedIndicesOf(DATA_NODE_INDEX, QUERY_PHASE_ACTION, opaqueId), hasItem(INDEX_A)),
                STALL_SECONDS / 2,
                TimeUnit.SECONDS
            );
            assertThat("the fetch waits for the stall", grantedActionsOf(DATA_NODE_INDEX, opaqueId), not(hasItem(FETCH_ACTION)));
            putRole(indexPrivilegesAfter);
        } catch (Exception | AssertionError e) {
            // a cancel doesn't end the stall, and the query holds its readers until then, which the check after the test would report
            try {
                awaitAsyncQuery(options, id);
            } catch (Exception | AssertionError suppressed) {
                e.addSuppressed(suppressed);
            }
            throw e;
        }
        return awaitAsyncQuery(options, id);
    }

    private void createIndicesAAndB() throws IOException {
        createIndex(INDEX_A, DATA_NODE, DOCS_OF_A);
        createIndex(INDEX_B, DATA_NODE, DOCS_OF_B);
    }

    private void createIndicesAAndSlow() throws IOException {
        createIndex(INDEX_A, DATA_NODE, DOCS_OF_A);
        createSlowIndex();
    }

    /**
     * {@link #SLOW_INDEX} on the querying cluster, one shard.
     */
    private void createSlowIndex() throws IOException {
        Request create = new Request("PUT", "/" + SLOW_INDEX);
        create.setJsonEntity("""
            {
              "settings": {"number_of_shards": 1, "number_of_replicas": 0},
              "mappings": {"properties": {"value": {"type": "long"}, "org": {"type": "keyword"}}}
            }""");
        assertOK(adminClient().performRequest(create));
        StringBuilder bulk = new StringBuilder();
        for (List<Object> doc : DOCS_OF_SLOW) {
            bulk.append("{\"index\":{}}\n");
            bulk.append(Strings.format("{\"value\": %s, \"org\": \"%s\"}\n", doc.get(0), doc.get(1)));
        }
        Request request = new Request("POST", "/" + SLOW_INDEX + "/_bulk");
        request.addParameter("refresh", "true");
        request.setJsonEntity(bulk.toString());
        assertThat(ObjectPath.createFromResponse(adminClient().performRequest(request)).evaluate("errors"), equalTo(false));
    }

    /**
     * One shard on {@code node} of the fulfilling cluster, with a document for each {@code value} and {@code org} of
     * {@code docs}.
     */
    private static void createIndex(String index, String node, List<List<Object>> docs) throws IOException {
        Request create = new Request("PUT", "/" + index);
        create.setJsonEntity(Strings.format("""
            {
              "settings": {"number_of_shards": 1, "number_of_replicas": 0, "index.routing.allocation.require._name": "%s"},
              "mappings": {"properties": {"value": {"type": "long"}, "org": {"type": "keyword"}}}
            }""", node));
        assertOK(performRequestAgainstFulfillingCluster(create));
        StringBuilder bulk = new StringBuilder();
        for (List<Object> doc : docs) {
            bulk.append("{\"index\":{}}\n");
            bulk.append(Strings.format("{\"value\": %s, \"org\": \"%s\"}\n", doc.get(0), doc.get(1)));
        }
        Request request = new Request("POST", "/" + index + "/_bulk");
        request.addParameter("refresh", "true");
        request.setJsonEntity(bulk.toString());
        Response response = performRequestAgainstFulfillingCluster(request);
        assertThat(ObjectPath.createFromResponse(response).evaluate("errors"), equalTo(false));
    }

    /**
     * Runs {@code query} with and without the fetch, and checks that both return {@code expected} and that only the first
     * fetched, from the data node of the fulfilling cluster.
     */
    private void assertRowsWithAndWithoutTheFetch(RequestOptions options, String query, List<List<Object>> expected) throws IOException {
        Map<String, Object> withTheFetch = query(options, query, true);
        assertThat(rows(withTheFetch), equalTo(expected));
        assertThat(fetchedFrom(withTheFetch), equalTo(List.of(DATA_NODE)));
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

    private Map<String, Object> awaitAsyncQuery(RequestOptions options, String id) throws Exception {
        Request request = new Request("GET", "/_query/async/" + id);
        // asks several times, since the client gives up on a response that takes as long as the stall
        request.addParameter("wait_for_completion_timeout", "10s");
        request.setOptions(options);
        AtomicReference<Map<String, Object>> completed = new AtomicReference<>();
        assertBusy(() -> {
            Map<String, Object> response = entityAsMap(client().performRequest(request));
            assertThat(response.get("is_running"), equalTo(false));
            completed.set(response);
        }, STALL_SECONDS * 3, TimeUnit.SECONDS);
        return completed.get();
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
     * The nodes the coordinator sent a fetch to, from the profile.
     */
    private static List<String> fetchedFrom(Map<String, Object> response) {
        List<String> nodes = new ArrayList<>();
        for (Object driver : (List<?>) ((Map<?, ?>) response.get("profile")).get("drivers")) {
            for (Object operator : (List<?>) ((Map<?, ?>) driver).get("operators")) {
                if (String.valueOf(((Map<?, ?>) operator).get("operator")).startsWith("FetchOperator")) {
                    for (Object node : (List<?>) ((Map<?, ?>) ((Map<?, ?>) operator).get("status")).get("nodes")) {
                        nodes.add((String) ((Map<?, ?>) node).get("node"));
                    }
                }
            }
        }
        return nodes;
    }

    private static int openContexts(String node) throws IOException {
        Response response = performRequestAgainstFulfillingCluster(new Request("GET", "/_nodes/" + node + "/stats/indices/search"));
        Map<String, Object> nodes = ObjectPath.createFromResponse(response).evaluate("nodes");
        assertThat("the node " + node + " is in the fulfilling cluster", nodes.size(), not(equalTo(0)));
        int open = 0;
        for (Object stats : nodes.values()) {
            open += (Integer) ObjectPath.evaluate(stats, "indices.search.open_contexts");
        }
        return open;
    }

    /**
     * The actions of every {@code access_granted} event of {@link #FETCH_USER} in the audit log of the node of the fulfilling
     * cluster at {@code nodeIndex}, for the requests of the query with {@code opaqueId}.
     */
    private static List<String> grantedActionsOf(int nodeIndex, String opaqueId) throws IOException {
        List<String> actions = new ArrayList<>();
        for (Map<String, Object> event : grantedEventsOf(nodeIndex, opaqueId)) {
            actions.add((String) event.get("action"));
        }
        return actions;
    }

    /**
     * The indices of every {@code access_granted} event for {@code action} of {@link #FETCH_USER} in the audit log of the node
     * of the fulfilling cluster at {@code nodeIndex}, for the requests of the query with {@code opaqueId}.
     */
    private static List<String> grantedIndicesOf(int nodeIndex, String action, String opaqueId) throws IOException {
        List<String> indices = new ArrayList<>();
        for (Map<String, Object> event : grantedEventsOf(nodeIndex, opaqueId)) {
            if (action.equals(event.get("action")) && event.get("indices") != null) {
                for (Object index : (List<?>) event.get("indices")) {
                    indices.add((String) index);
                }
            }
        }
        return indices;
    }

    private static List<Map<String, Object>> grantedEventsOf(int nodeIndex, String opaqueId) throws IOException {
        List<Map<String, Object>> events = new ArrayList<>();
        try (InputStream log = fulfillingCluster.getNodeLog(nodeIndex, LogType.AUDIT)) {
            for (String line : Streams.readAllLines(log)) {
                Map<String, Object> event = XContentHelper.convertToMap(XContentType.JSON.xContent(), line, false);
                if ("access_granted".equals(event.get("event.action"))
                    && FETCH_USER.equals(querierOf(event))
                    && opaqueId.equals(event.get("opaque_id"))) {
                    events.add(event);
                }
            }
        }
        return events;
    }

    /**
     * The user of the querying cluster behind an audit event. Under the API key model the fulfilling cluster authenticates
     * the cross-cluster API key and records that user inside the {@code cross_cluster_access} field.
     */
    private static String querierOf(Map<String, Object> event) {
        if (event.get("cross_cluster_access") instanceof Map<?, ?> crossClusterAccess) {
            return (String) crossClusterAccess.get("user.name");
        }
        return (String) event.get("user.name");
    }

    private static RequestOptions userOptions() {
        return RequestOptions.DEFAULT.toBuilder().addHeader("Authorization", basicAuthHeaderValue(FETCH_USER, PASS)).build();
    }
}
