/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.action;

import org.elasticsearch.ElasticsearchException;
import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.admin.cluster.remote.RemoteInfoRequest;
import org.elasticsearch.action.admin.cluster.remote.TransportRemoteInfoAction;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.search.TransportOpenPointInTimeAction;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.metadata.View;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.compute.operator.DriverProfile;
import org.elasticsearch.compute.operator.OperatorStatus;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.RemoteConnectionInfo;
import org.elasticsearch.transport.TransportActionProxy;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.EsqlTestUtils;
import org.elasticsearch.xpack.esql.fetch.FetchOperator;
import org.elasticsearch.xpack.esql.fetch.FetchService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.elasticsearch.xpack.esql.view.DeleteViewAction;
import org.elasticsearch.xpack.esql.view.PutViewAction;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.not;

/**
 * The fetch phase over remote clusters. The query opens its snapshot on every cluster it reads, the coordinator of the
 * querying cluster cuts the rows of all of them, and then loads the other columns of the winners straight from the data nodes
 * that hold them, from the readers of the snapshot. Every query returns the rows the same query returns without the fetch
 * phase, and leaves no reader open on any cluster.
 * <p>
 * The documents of the clusters interleave by {@code ts}, so the cut of every query keeps rows of every cluster it reads.
 */
public class CrossClusterFetchPhaseIT extends AbstractCrossClusterTestCase {
    private static final String INDEX = "fetch_ccs";
    private static final int DOCS_PER_CLUSTER = 30;
    private static final List<String> CLUSTERS = List.of(LOCAL_CLUSTER, REMOTE_CLUSTER_1, REMOTE_CLUSTER_2);
    private static final String LOCAL_AND_REMOTE = "FROM " + INDEX + "," + REMOTE_CLUSTER_1 + ":" + INDEX;

    /**
     * The fetch requests the nodes of each cluster served, and the ones a gateway node of each cluster forwarded.
     */
    private final Map<String, AtomicInteger> served = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> forwarded = new ConcurrentHashMap<>();

    @Override
    protected Map<String, Boolean> skipUnavailableForRemoteClusters() {
        return Map.of(REMOTE_CLUSTER_1, false, REMOTE_CLUSTER_2, true);
    }

    @Before
    public void createIndicesAndCountFetches() {
        assumeTrue("the fetch across clusters reads the query snapshot", EsqlFlags.QUERY_SNAPSHOT_FEATURE_FLAG.isEnabled());
        assumeTrue("the fetch_phase pragma needs a snapshot build", AbstractEsqlIntegTestCase.canUseQueryPragmas());
        for (int c = 0; c < CLUSTERS.size(); c++) {
            String cluster = CLUSTERS.get(c);
            served.put(cluster, new AtomicInteger());
            forwarded.put(cluster, new AtomicInteger());
            cluster(cluster).getInstances(TransportService.class).forEach(service -> countFetches(cluster, service));
            createIndex(cluster, c);
        }
    }

    private void createIndex(String cluster, int position) {
        Client client = client(cluster);
        assertAcked(
            client.admin()
                .indices()
                .prepareCreate(INDEX)
                // a shard that moves leaves its reader of the snapshot behind, which fails the query
                .setSettings(indexSettings(between(1, 4), 0).put("index.routing.rebalance.enable", "none"))
                .setMapping("ts", "type=long", "a", "type=keyword", "t", "type=text")
        );
        BulkRequestBuilder bulk = client.prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < DOCS_PER_CLUSTER; i++) {
            String a = prefix(cluster) + i;
            bulk.add(client.prepareIndex(INDEX).setSource("ts", i * CLUSTERS.size() + position, "a", a, "t", "text of " + a));
        }
        assertFalse(bulk.get().hasFailures());
    }

    @After
    public void deleteIndicesAndCheckNoReaderIsLeft() throws Exception {
        for (String cluster : CLUSTERS) {
            for (TransportService service : cluster(cluster).getInstances(TransportService.class)) {
                ((MockTransportService) service).clearAllRules();
            }
            assertBusy(() -> {
                for (SearchService service : cluster(cluster).getInstances(SearchService.class)) {
                    assertThat("readers left on [" + cluster + "]", service.getActiveContexts(), equalTo(0));
                }
            });
            // a test that was skipped created no index
            assertAcked(client(cluster).admin().indices().prepareDelete(INDEX + "*").setIndicesOptions(IndicesOptions.lenientExpandOpen()));
        }
    }

    /**
     * A cut over the local cluster and a remote one fetches the rows of each from its own data nodes.
     */
    public void testFetchesTheWinnersOfTheLocalAndARemoteCluster() {
        List<List<Object>> rows = assertSameRowsAsTheEagerQuery(LOCAL_AND_REMOTE + " | SORT ts DESC | LIMIT 12 | KEEP ts, a, t", 12);

        assertThat(rowsOf(rows, LOCAL_CLUSTER), greaterThan(0));
        assertThat(rowsOf(rows, REMOTE_CLUSTER_1), greaterThan(0));
        assertThat(served.get(LOCAL_CLUSTER).get(), greaterThan(0));
        assertThat(served.get(REMOTE_CLUSTER_1).get(), greaterThan(0));
        assertThat("a cluster the query doesn't read", served.get(REMOTE_CLUSTER_2).get(), equalTo(0));
    }

    /**
     * A wildcard names the remote clusters and their indices. The fetch loads {@code _source} from each cluster it matches.
     */
    public void testFetchesTheSourceThroughAClusterWildcard() {
        String from = "FROM " + INDEX + "*,*:" + INDEX + "* METADATA _source";
        assertSameRowsAsTheEagerQuery(from + " | SORT ts DESC | LIMIT 12 | KEEP _source", 12);

        for (String cluster : CLUSTERS) {
            assertThat(cluster, served.get(cluster).get(), greaterThan(0));
        }
    }

    /**
     * The query names only a view and a subquery. The remote cluster is in them, so the query still asks for the names its snapshot
     * opens on.
     */
    public void testFetchesThroughAViewAndASubqueryOverARemoteCluster() {
        String view = "remote_fetch_ccs";
        assertAcked(
            client(LOCAL_CLUSTER).execute(
                PutViewAction.INSTANCE,
                new PutViewAction.Request(
                    TEST_REQUEST_TIMEOUT,
                    TEST_REQUEST_TIMEOUT,
                    new View(view, "FROM " + REMOTE_CLUSTER_1 + ":" + INDEX)
                )
            )
        );
        try {
            for (String source : List.of(view, "(FROM " + REMOTE_CLUSTER_1 + ":" + INDEX + " | WHERE ts >= 0)")) {
                int before = served.get(REMOTE_CLUSTER_1).get();
                assertSameRowsAsTheEagerQuery("FROM " + source + " | SORT ts DESC | LIMIT 8 | KEEP ts, a, t", 8);
                assertThat(source, served.get(REMOTE_CLUSTER_1).get(), greaterThan(before));
            }
        } finally {
            assertAcked(
                client(LOCAL_CLUSTER).execute(
                    DeleteViewAction.INSTANCE,
                    new DeleteViewAction.Request(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, new String[] { view })
                )
            );
        }
    }

    /**
     * A query that reads remote clusters only has no local data nodes, and fetches from the remote ones alone.
     */
    public void testAQueryOfRemoteClustersOnlyFetchesFromThem() {
        String query = "FROM " + REMOTE_CLUSTER_1 + ":" + INDEX + "," + REMOTE_CLUSTER_2 + ":" + INDEX;

        List<List<Object>> rows = assertSameRowsAsTheEagerQuery(query + " | SORT ts DESC | LIMIT 8 | KEEP ts, a", 8);

        assertThat(rowsOf(rows, REMOTE_CLUSTER_1), greaterThan(0));
        assertThat(rowsOf(rows, REMOTE_CLUSTER_2), greaterThan(0));
        assertThat(served.get(LOCAL_CLUSTER).get(), equalTo(0));
        assertThat(served.get(REMOTE_CLUSTER_1).get(), greaterThan(0));
        assertThat(served.get(REMOTE_CLUSTER_2).get(), greaterThan(0));
    }

    /**
     * The {@code _index} of a remote document names its cluster, also when the fetch loads it.
     */
    public void testFetchesTheMetadataOfRemoteDocuments() {
        String query = LOCAL_AND_REMOTE + " METADATA _index, _id, _source | SORT ts DESC | LIMIT 12 | KEEP _index, a, _id, _source";

        List<List<Object>> rows = assertSameRowsAsTheEagerQuery(query, 12);

        for (List<Object> row : rows) {
            boolean remote = ((String) row.get(1)).startsWith(prefix(REMOTE_CLUSTER_1));
            assertThat(row.getFirst(), equalTo(remote ? REMOTE_CLUSTER_1 + ":" + INDEX : INDEX));
        }
    }

    /**
     * One fetch after the merge loads the rows of every branch from both clusters.
     */
    public void testAForkFetchesTheRowsOfEveryBranchAndCluster() {
        List<List<Object>> rows = assertSameRowsAsTheEagerQuery(
            LOCAL_AND_REMOTE
                + " | FORK (WHERE ts % 2 == 0 | SORT ts DESC | LIMIT 6) (WHERE ts % 5 == 0 | SORT ts DESC | LIMIT 6)"
                + " | SORT ts DESC, _fork | LIMIT 8 | KEEP ts, a, _fork, t"
        );

        assertThat(rowsOf(rows, LOCAL_CLUSTER), greaterThan(0));
        assertThat(rowsOf(rows, REMOTE_CLUSTER_1), greaterThan(0));
        assertThat(served.get(REMOTE_CLUSTER_1).get(), greaterThan(0));
    }

    /**
     * {@code FUSE} groups by {@code _id} and {@code _index}, and the {@code _index} of a remote document names its cluster. So
     * the documents of two clusters never share a group.
     */
    public void testAFuseFetchesTheFinalWinnersOfEveryCluster() {
        List<List<Object>> rows = assertSameRowsAsTheEagerQuery(
            LOCAL_AND_REMOTE
                + " METADATA _id, _index, _score"
                + " | FORK (WHERE ts % 2 == 0 | SORT ts DESC | LIMIT 10) (WHERE ts % 3 == 0 | SORT ts DESC | LIMIT 10)"
                + " | FUSE | SORT _score DESC, ts DESC | LIMIT 6 | KEEP ts, a, t"
        );

        assertThat(rowsOf(rows, LOCAL_CLUSTER), greaterThan(0));
        assertThat(rowsOf(rows, REMOTE_CLUSTER_1), greaterThan(0));
        assertThat(served.get(REMOTE_CLUSTER_1).get(), greaterThan(0));
    }

    /**
     * In proxy mode the coordinator knows one address of the remote cluster, and no node by its id. The node behind that address
     * forwards every fetch, also the ones it serves itself.
     */
    public void testAGatewayForwardsTheFetches() throws Exception {
        TransportService gateway = cluster(REMOTE_CLUSTER_1).getInstance(TransportService.class);
        connectThroughProxy(REMOTE_CLUSTER_1, gateway.boundAddress().publishAddress().toString());
        try {
            assertSameRowsAsTheEagerQuery(LOCAL_AND_REMOTE + " | SORT ts DESC | LIMIT 12 | KEEP ts, a, t", 12);

            assertThat(served.get(REMOTE_CLUSTER_1).get(), greaterThan(0));
            assertThat("every remote fetch", forwarded.get(REMOTE_CLUSTER_1).get(), equalTo(served.get(REMOTE_CLUSTER_1).get()));
        } finally {
            // the other tests reuse the clusters
            configureRemoteCluster(REMOTE_CLUSTER_1, List.of(cluster(REMOTE_CLUSTER_1).getNodeNames()));
        }
    }

    /**
     * A query that fetches from a remote cluster takes a snapshot, though it runs once. The same query without the fetch, and
     * a fetch from the local cluster alone, take none.
     */
    public void testOnlyAFetchAcrossClustersTakesASnapshot() {
        AtomicInteger snapshots = countSnapshotReaders();
        String cut = " | SORT ts DESC | LIMIT 12 | KEEP ts, a, t";

        run(LOCAL_AND_REMOTE + cut, false).close();
        run("FROM " + INDEX + cut, true).close();
        assertThat(snapshots.get(), equalTo(0));

        run(LOCAL_AND_REMOTE + cut, true).close();
        assertThat(snapshots.get(), greaterThan(0));
    }

    /**
     * Without the pragma, a query across clusters fetches the {@code _source} of its rows if it can return 1000 of them, which is
     * the default limit. It returns the rows the eager query returns.
     */
    public void testByDefaultFetchesTheSourceOfManyRows() {
        String query = randomFrom(LOCAL_AND_REMOTE + " METADATA _source", "FROM (" + LOCAL_AND_REMOTE + " METADATA _source)")
            + " | SORT ts DESC"
            + randomFrom("", " | LIMIT 1000")
            + " | KEEP ts, a, _source";
        List<List<Object>> eager;
        try (EsqlQueryResponse response = run(query, false)) {
            eager = EsqlTestUtils.getValuesList(response);
        }
        assertThat(eager, hasSize(2 * DOCS_PER_CLUSTER));
        try (EsqlQueryResponse response = runByDefault(query)) {
            assertThat(EsqlTestUtils.getValuesList(response), equalTo(eager));
            assertThat(fetchedDocuments(response), equalTo((long) eager.size()));
        }
        assertThat(served.get(REMOTE_CLUSTER_1).get(), greaterThan(0));
    }

    /**
     * Without the pragma, a query across clusters loads its columns eagerly if it returns fewer rows or no {@code _source}. Then it
     * takes no snapshot either.
     */
    public void testByDefaultLoadsFewRowsAndOtherColumnsEagerly() {
        AtomicInteger snapshots = countSnapshotReaders();
        for (String query : List.of(
            LOCAL_AND_REMOTE + " METADATA _source | SORT ts DESC | LIMIT 999 | KEEP ts, a, _source",
            LOCAL_AND_REMOTE + " | SORT ts DESC | LIMIT 1000 | KEEP ts, a, t"
        )) {
            try (EsqlQueryResponse response = runByDefault(query)) {
                assertThat(query, fetchedDocuments(response), equalTo(0L));
            }
        }
        assertThat(snapshots.get(), equalTo(0));
    }

    /**
     * Counts the readers that the snapshots of the queries open on the local cluster.
     */
    private AtomicInteger countSnapshotReaders() {
        AtomicInteger readers = new AtomicInteger();
        for (TransportService service : cluster(LOCAL_CLUSTER).getInstances(TransportService.class)) {
            ((MockTransportService) service).addRequestHandlingBehavior(
                TransportOpenPointInTimeAction.OPEN_SHARD_READER_CONTEXT_NAME,
                (handler, request, channel, task) -> {
                    readers.incrementAndGet();
                    handler.messageReceived(request, channel, task);
                }
            );
        }
        return readers;
    }

    private EsqlQueryResponse runByDefault(String query) {
        return runQuery(EsqlQueryRequest.syncEsqlQueryRequest(query).profile(true).allowPartialResults(false));
    }

    /**
     * A fetch that fails on a cluster the query needs fails the query, also when it allows partial results.
     */
    public void testAFailedFetchOfAClusterTheQueryNeedsFailsIt() {
        refuseFetches(REMOTE_CLUSTER_1, new ElasticsearchException("fetch refused"));
        Exception e = expectThrows(
            Exception.class,
            () -> run(LOCAL_AND_REMOTE + " | SORT ts DESC | LIMIT 12 | KEEP ts, a", true, randomBoolean()).close()
        );
        assertThat(ExceptionsHelper.stackTrace(e), containsString("fetch refused"));
    }

    /**
     * A fetch that fails on a cluster the query may skip drops the rows of that cluster. The others come back in the order of
     * the sort, and the response reports the cluster as skipped.
     */
    public void testAFailedFetchOfASkippableClusterDropsItsRows() {
        String cut = randomFrom(
            " | SORT ts DESC | LIMIT 12 | KEEP ts, a, t",
            " | FORK (WHERE ts % 2 == 0 | SORT ts DESC | LIMIT 8) (WHERE ts % 5 == 0 | SORT ts DESC | LIMIT 8)"
                + " | SORT ts DESC, _fork | LIMIT 12 | KEEP ts, a, _fork, t"
        );
        assertOnlyTheRowsOfTheSkippedClusterAreMissing("FROM " + INDEX + "," + REMOTE_CLUSTER_2 + ":" + INDEX + cut, () -> {
            if (randomBoolean()) {
                refuseFetches(REMOTE_CLUSTER_2, new ElasticsearchException("fetch refused"));
            } else {
                loseTheConnectionOnFetch(REMOTE_CLUSTER_2);
            }
        });
    }

    /**
     * One node that fails is enough: the rows of the other nodes of its cluster go too, so the result never holds a part of a
     * skipped cluster.
     */
    public void testOneFailedNodeDropsTheRowsOfItsWholeCluster() throws Exception {
        String extra = cluster(REMOTE_CLUSTER_2).startDataOnlyNode();
        try {
            TransportService extraService = cluster(REMOTE_CLUSTER_2).getInstance(TransportService.class, extra);
            countFetches(REMOTE_CLUSTER_2, extraService);
            assertAcked(
                client(REMOTE_CLUSTER_2).admin()
                    .indices()
                    .prepareCreate(INDEX + "_extra")
                    .setSettings(indexSettings(1, 0).put("index.routing.allocation.require._name", extra))
                    .setMapping("ts", "type=long", "a", "type=keyword", "t", "type=text")
            );
            client(REMOTE_CLUSTER_2).prepareIndex(INDEX + "_extra")
                .setSource("ts", 1_000, "a", prefix(REMOTE_CLUSTER_2) + "extra", "t", "text")
                .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE)
                .get();
            String query = "FROM " + INDEX + "," + REMOTE_CLUSTER_2 + ":" + INDEX + "* | SORT ts DESC | LIMIT 12 | KEEP ts, a, t";
            assertOnlyTheRowsOfTheSkippedClusterAreMissing(
                query,
                () -> refuseFetches(List.of(extraService), new ElasticsearchException("fetch refused"))
            );
            assertThat("another node of the cluster answered", served.get(REMOTE_CLUSTER_2).get(), greaterThan(0));
        } finally {
            // the clusters serve every test of the class
            client(REMOTE_CLUSTER_2).admin().indices().prepareDelete(INDEX + "_extra").get();
            cluster(REMOTE_CLUSTER_2).stopNode(extra);
        }
    }

    /**
     * A query of the skipped cluster alone returns no rows, like one whose only cluster was unavailable from the start.
     */
    public void testAQueryOfASkippedClusterAloneReturnsNoRows() {
        refuseFetches(REMOTE_CLUSTER_2, new ElasticsearchException("fetch refused"));
        try (
            EsqlQueryResponse response = run("FROM " + REMOTE_CLUSTER_2 + ":" + INDEX + " | SORT ts | LIMIT 5 | KEEP ts, a", true, false)
        ) {
            assertThat(EsqlTestUtils.getValuesList(response), empty());
            assertSkipped(response, "fetch refused");
        }
    }

    /**
     * A user who may no longer read the documents learns it, whether the cluster may be skipped or not.
     */
    public void testADeniedFetchFailsTheQuery() {
        refuseFetches(REMOTE_CLUSTER_2, new ElasticsearchSecurityException("fetch denied", RestStatus.FORBIDDEN));
        String query = "FROM " + INDEX + "," + REMOTE_CLUSTER_2 + ":" + INDEX + " | SORT ts DESC | LIMIT 12 | KEEP ts, a";
        Exception e = expectThrows(Exception.class, () -> run(query, true, randomBoolean()).close());
        assertThat(ExceptionsHelper.stackTrace(e), containsString("fetch denied"));
    }

    private void assertOnlyTheRowsOfTheSkippedClusterAreMissing(String query, Runnable breakTheFetch) {
        List<List<Object>> every = assertSameRowsAsTheEagerQuery(query);
        assertThat(rowsOf(every, REMOTE_CLUSTER_2), greaterThan(0));
        served.get(REMOTE_CLUSTER_2).set(0);
        breakTheFetch.run();
        try (EsqlQueryResponse response = run(query, true, randomBoolean())) {
            List<List<Object>> kept = every.stream().filter(row -> ((String) row.get(1)).startsWith(prefix(LOCAL_CLUSTER))).toList();
            assertThat(kept, not(empty()));
            // first why the cluster was skipped: one that was skipped before the fetch leaves other rows
            assertSkipped(response, "fetch refused");
            assertThat(EsqlTestUtils.getValuesList(response), equalTo(kept));
            assertThat(
                response.getExecutionInfo().getCluster(LOCAL_CLUSTER).getStatus(),
                equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL)
            );
        }
    }

    private void assertSkipped(EsqlQueryResponse response, String failure) {
        assertTrue(response.isPartial());
        EsqlExecutionInfo.Cluster skipped = response.getExecutionInfo().getCluster(REMOTE_CLUSTER_2);
        assertClusterInfoSkipped(skipped);
        assertThat(skipped.getFailures(), hasSize(1));
        assertThat(skipped.getFailures().getFirst().getCause().getMessage(), containsString(failure));
    }

    private void refuseFetches(String cluster, Exception failure) {
        List<TransportService> services = new ArrayList<>();
        cluster(cluster).getInstances(TransportService.class).forEach(services::add);
        refuseFetches(services, failure);
    }

    /**
     * Every node of the local cluster loses its connection to {@code cluster} when it sends a fetch, directly or to a gateway.
     */
    private void loseTheConnectionOnFetch(String cluster) {
        Set<String> fetches = Set.of(FetchService.FETCH_ACTION_NAME, TransportActionProxy.getProxyAction(FetchService.FETCH_ACTION_NAME));
        for (TransportService local : cluster(LOCAL_CLUSTER).getInstances(TransportService.class)) {
            for (TransportService remote : cluster(cluster).getInstances(TransportService.class)) {
                ((MockTransportService) local).addSendBehavior(remote, (connection, requestId, action, request, options) -> {
                    if (fetches.contains(action)) {
                        throw new ConnectTransportException(connection.getNode(), "fetch refused, the cluster went away");
                    }
                    connection.sendRequest(requestId, action, request, options);
                });
            }
        }
    }

    private static void refuseFetches(List<TransportService> services, Exception failure) {
        for (TransportService service : services) {
            ((MockTransportService) service).<TransportRequest>addRequestHandlingBehavior(
                FetchService.FETCH_ACTION_NAME,
                (handler, request, channel, task) -> channel.sendResponse(failure)
            );
        }
    }

    private List<List<Object>> assertSameRowsAsTheEagerQuery(String query, long winners) {
        try (EsqlQueryResponse response = run(query, true)) {
            assertThat("documents the coordinator fetched", fetchedDocuments(response), equalTo(winners));
        }
        return assertSameRowsAsTheEagerQuery(query);
    }

    /**
     * Runs {@code query} without and with the fetch phase, checks that both return the same rows and that the second one
     * fetched, and that every cluster succeeded.
     */
    private List<List<Object>> assertSameRowsAsTheEagerQuery(String query) {
        List<List<Object>> eager;
        try (EsqlQueryResponse response = run(query, false)) {
            assertThat("the eager query fetches nothing", fetchedDocuments(response), equalTo(0L));
            eager = EsqlTestUtils.getValuesList(response);
        }
        try (EsqlQueryResponse response = run(query, true)) {
            assertThat(fetchedDocuments(response), greaterThan(0L));
            for (String cluster : response.getExecutionInfo().clusterAliases()) {
                EsqlExecutionInfo.Cluster info = response.getExecutionInfo().getCluster(cluster);
                assertThat(
                    "[" + cluster + "] failed with " + info.getFailures(),
                    info.getStatus(),
                    equalTo(EsqlExecutionInfo.Cluster.Status.SUCCESSFUL)
                );
            }
            List<List<Object>> fetched = EsqlTestUtils.getValuesList(response);
            assertThat(fetched, equalTo(eager));
            return fetched;
        }
    }

    private EsqlQueryResponse run(String query, boolean fetchPhase) {
        return run(query, fetchPhase, false);
    }

    private EsqlQueryResponse run(String query, boolean fetchPhase, boolean allowPartialResults) {
        EsqlQueryRequest request = EsqlQueryRequest.syncEsqlQueryRequest(query)
            .acceptedPragmaRisks(true)
            .pragmas(new QueryPragmas(Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), fetchPhase).build()))
            .profile(true)
            .allowPartialResults(allowPartialResults);
        request.includeCCSMetadata(true);
        return runQuery(request);
    }

    /**
     * The documents the fetch operator of the coordinator asked for.
     */
    private static long fetchedDocuments(EsqlQueryResponse response) {
        List<DriverProfile> drivers = response.profile().drivers();
        return drivers.stream()
            .flatMap(driver -> driver.operators().stream())
            .map(OperatorStatus::status)
            .filter(FetchOperator.Status.class::isInstance)
            .mapToLong(status -> ((FetchOperator.Status) status).documents())
            .sum();
    }

    private void countFetches(String cluster, TransportService service) {
        ((MockTransportService) service).<TransportRequest>addRequestHandlingBehavior(
            FetchService.FETCH_ACTION_NAME,
            (handler, request, channel, task) -> {
                served.get(cluster).incrementAndGet();
                handler.messageReceived(request, channel, task);
            }
        );
        ((MockTransportService) service).<TransportRequest>addRequestHandlingBehavior(
            TransportActionProxy.getProxyAction(FetchService.FETCH_ACTION_NAME),
            (handler, request, channel, task) -> {
                forwarded.get(cluster).incrementAndGet();
                handler.messageReceived(request, channel, task);
            }
        );
    }

    /**
     * Connects to the remote cluster through {@code address} alone, and waits until it is connected.
     */
    private void connectThroughProxy(String cluster, String address) throws Exception {
        String remote = "cluster.remote." + cluster + ".";
        assertAcked(
            client(LOCAL_CLUSTER).admin()
                .cluster()
                .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
                .setPersistentSettings(
                    Settings.builder()
                        .putNull(remote + "seeds")
                        .putNull(remote + "node_connections")
                        .put(remote + "mode", "proxy")
                        .put(remote + "proxy_address", address)
                )
        );
        assertBusy(() -> {
            List<RemoteConnectionInfo> connected = client(LOCAL_CLUSTER).execute(TransportRemoteInfoAction.TYPE, new RemoteInfoRequest())
                .actionGet()
                .getInfos()
                .stream()
                .filter(info -> info.getClusterAlias().equals(cluster) && info.isConnected())
                .filter(info -> info.getModeInfo().modeName().equals("proxy"))
                .toList();
            assertThat(connected, hasSize(1));
        });
    }

    private static String prefix(String cluster) {
        return (cluster.isEmpty() ? "local" : cluster) + "-";
    }

    /**
     * The rows of {@code cluster} among {@code rows}, whose second column is {@code a}.
     */
    private static int rowsOf(List<List<Object>> rows, String cluster) {
        return (int) rows.stream().filter(row -> ((String) row.get(1)).startsWith(prefix(cluster))).count();
    }
}
