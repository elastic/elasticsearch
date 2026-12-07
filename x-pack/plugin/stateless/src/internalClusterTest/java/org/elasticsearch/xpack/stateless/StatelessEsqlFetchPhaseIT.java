/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.elasticsearch.Build;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.WriteRequest;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.search.SearchService;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.Transport;
import org.elasticsearch.transport.TransportMessageListener;
import org.elasticsearch.transport.TransportRequest;
import org.elasticsearch.transport.TransportRequestOptions;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.encryption.EncryptionPlugin;
import org.elasticsearch.xpack.esql.action.EsqlQueryAction;
import org.elasticsearch.xpack.esql.action.EsqlQueryRequest;
import org.elasticsearch.xpack.esql.action.EsqlQueryResponse;
import org.elasticsearch.xpack.esql.fetch.FetchRequest;
import org.elasticsearch.xpack.esql.fetch.FetchService;
import org.elasticsearch.xpack.esql.plugin.ComputeService;
import org.elasticsearch.xpack.esql.plugin.EsqlFlags;
import org.elasticsearch.xpack.esql.plugin.EsqlPlugin;
import org.elasticsearch.xpack.esql.plugin.QueryPragmas;
import org.junit.Before;

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.LongStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.elasticsearch.xpack.esql.action.EsqlQueryRequest.syncEsqlQueryRequest;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

/**
 * The fetch phase of ES|QL on a stateless cluster, where the search nodes run the query phase. Each search node keeps a
 * reader context for each shard with winners. After the cut, the coordinator sends each of them one fetch request, which
 * reads the documents of the winners through those contexts.
 * <p>
 * Each test indexes {@link #STEADY} and {@link #DISRUPTED}, whose rows alternate in the order of the sort, so both have
 * winners. The search shard of each index is on its own search node. The index node coordinates the queries and holds no
 * search shard. Between the query phase and the fetch, a test disrupts the search shard of {@link #DISRUPTED}.
 */
public class StatelessEsqlFetchPhaseIT extends AbstractStatelessPluginIntegTestCase {
    /** Documents with even {@code ts}, whose search shard stays where it is. */
    private static final String STEADY = "fetch_steady";
    /** Documents with odd {@code ts}, whose search shard a test disrupts. */
    private static final String DISRUPTED = "fetch_disrupted";
    private static final int DOCS_PER_INDEX = 20;
    private static final int LIMIT = 10;
    private static final String QUERY = "FROM " + STEADY + "," + DISRUPTED + " | SORT ts DESC | LIMIT " + LIMIT + " | KEEP ts, payload";

    private record Nodes(String coordinator, String steadySearchNode, String disruptedSearchNode) {}

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        List<Class<? extends Plugin>> plugins = new ArrayList<>(super.nodePlugins());
        // ES|QL reads the encryption service as it creates its components, so the plugin that provides it comes first
        plugins.add(EncryptionPlugin.class);
        plugins.add(EsqlPlugin.class);
        return plugins;
    }

    @Before
    public void checkTheFetchPhaseIsAvailable() {
        assumeTrue("the fetch phase needs its feature flag", EsqlFlags.FETCH_PHASE_FEATURE_FLAG.isEnabled());
        assumeTrue("the fetch_phase pragma needs a snapshot build", Build.current().isSnapshot());
    }

    /**
     * A search node that leaves after it answered the query phase, before it receives its fetch, fails the query. The query
     * picks {@code allow_partial_results} at random, and fails either way, since a failed fetch fails the query also when it
     * allows partial results. The search node of {@link #STEADY} still frees its context.
     */
    public void testASearchNodeThatLeavesBetweenThePhasesFailsTheQuery() throws Exception {
        Nodes nodes = startNodesAndCreateIndices();
        CountDownLatch queryPhaseAnswered = queryPhaseAnswered(nodes.coordinator(), nodes.disruptedSearchNode());
        CountDownLatch fetchSent = new CountDownLatch(1);
        CountDownLatch nodeStopped = new CountDownLatch(1);
        holdTheFetchTo(nodes.coordinator(), nodes.disruptedSearchNode(), fetchSent, nodeStopped);
        ActionFuture<EsqlQueryResponse> query = client(nodes.coordinator()).execute(EsqlQueryAction.INSTANCE, request(randomBoolean()));
        try {
            safeAwait(queryPhaseAnswered);
            // the coordinator cut the rows and sends a fetch, so the query runs the fetch phase
            safeAwait(fetchSent);
            internalCluster().stopNode(nodes.disruptedSearchNode());
        } finally {
            nodeStopped.countDown();
        }
        Exception e = expectThrows(Exception.class, () -> query.actionGet(30, TimeUnit.SECONDS).close());
        assertNotNull(e.toString(), ExceptionsHelper.unwrap(e, ConnectTransportException.class));
        assertNoContextLeftOn(nodes.steadySearchNode());
    }

    /**
     * A search shard that relocates after the query phase, before its fetch, leaves its reader context on the node it left.
     * That node still serves the fetch from the context, so the query returns every winner. The documents are rewritten
     * after the relocation, and the fetch still returns the values of the commit the query phase read. Every context is
     * freed afterwards, also the one on the node the shard left.
     */
    public void testASearchShardThatRelocatesBetweenThePhasesStillFetches() throws Exception {
        Nodes nodes = startNodesAndCreateIndices();
        String target = startSearchNode();
        FetchTraffic fetches = new FetchTraffic();
        mockTransport(nodes.coordinator()).addMessageListener(fetches);
        CountDownLatch queryPhaseAnswered = queryPhaseAnswered(nodes.coordinator(), nodes.disruptedSearchNode());
        CountDownLatch fetchSent = new CountDownLatch(1);
        CountDownLatch relocated = new CountDownLatch(1);
        holdTheFetchTo(nodes.coordinator(), nodes.disruptedSearchNode(), fetchSent, relocated);
        ActionFuture<EsqlQueryResponse> query = client(nodes.coordinator()).execute(EsqlQueryAction.INSTANCE, request(randomBoolean()));
        try {
            safeAwait(queryPhaseAnswered);
            safeAwait(fetchSent);
            updateIndexSettings(onlyOn(nodes.coordinator(), target), DISRUPTED);
            assertBusy(() -> assertThat(searchNodeOf(DISRUPTED), equalTo(target)));
            ensureGreen(DISRUPTED);
            indexDocuments(DISRUPTED, 1, "rewritten-");
            flush(DISRUPTED);
        } finally {
            relocated.countDown();
        }
        try (EsqlQueryResponse response = query.actionGet(30, TimeUnit.SECONDS)) {
            assertThat(rows(response), equalTo(winners()));
            assertFalse(response.isPartial());
        }
        // each search node served the fetch of its own winners, the node the shard left included
        Map<String, Integer> winnersByNode = Map.of(nodes.steadySearchNode(), LIMIT / 2, nodes.disruptedSearchNode(), LIMIT / 2);
        assertThat(fetches.answeredBy, equalTo(winnersByNode.keySet()));
        // the transport reports a sent request once its write completed, which can be after the answer arrived
        assertBusy(() -> assertThat(fetches.documentsSent, equalTo(winnersByNode)));
        assertNoContextLeftOn(nodes.steadySearchNode(), nodes.disruptedSearchNode(), target);
    }

    /**
     * The query freed the contexts it opened on {@code searchNodes}, also on a node its shard left.
     */
    private static void assertNoContextLeftOn(String... searchNodes) throws Exception {
        for (String node : searchNodes) {
            SearchService searchService = internalCluster().getInstance(SearchService.class, node);
            assertBusy(() -> assertThat("open contexts on " + node, searchService.getActiveContexts(), equalTo(0)));
        }
    }

    /**
     * Starts the index node, which coordinates, and a search node for each index, and indexes them.
     */
    private Nodes startNodesAndCreateIndices() {
        String coordinator = startMasterAndIndexNode();
        String steadySearchNode = startSearchNode();
        String disruptedSearchNode = startSearchNode();
        createIndex(STEADY, onlyOn(coordinator, steadySearchNode), 0);
        createIndex(DISRUPTED, onlyOn(coordinator, disruptedSearchNode), 1);
        ensureGreen(STEADY, DISRUPTED);
        assertThat(searchNodeOf(STEADY), equalTo(steadySearchNode));
        assertThat(searchNodeOf(DISRUPTED), equalTo(disruptedSearchNode));
        return new Nodes(coordinator, steadySearchNode, disruptedSearchNode);
    }

    /**
     * Keeps the shard of an index on {@code indexNode} and its search shard on {@code searchNode}, also once more search
     * nodes join.
     */
    private static Settings.Builder onlyOn(String indexNode, String searchNode) {
        return Settings.builder().put("index.routing.allocation.include._name", indexNode + "," + searchNode);
    }

    /**
     * One shard and one search shard, with {@link #DOCS_PER_INDEX} documents whose {@code ts} start at {@code firstTs} and
     * grow by two.
     */
    private void createIndex(String index, Settings.Builder allocation, long firstTs) {
        assertAcked(
            prepareCreate(index).setSettings(indexSettings(1, 1).put(allocation.build()))
                .setMapping("ts", "type=long", "payload", "type=keyword")
        );
        indexDocuments(index, firstTs, "payload-");
    }

    /**
     * Indexes or rewrites the {@link #DOCS_PER_INDEX} documents of {@code index}, whose ids are their {@code ts}.
     */
    private void indexDocuments(String index, long firstTs, String payloadPrefix) {
        BulkRequestBuilder bulk = client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE);
        for (int i = 0; i < DOCS_PER_INDEX; i++) {
            long ts = firstTs + 2L * i;
            bulk.add(prepareIndex(index).setId(Long.toString(ts)).setSource("ts", ts, "payload", payloadPrefix + ts));
        }
        assertFalse(bulk.get().hasFailures());
    }

    /**
     * Holds the fetch that {@code coordinator} sends to {@code searchNode} until {@code release} counts down.
     */
    private static void holdTheFetchTo(String coordinator, String searchNode, CountDownLatch fetchSent, CountDownLatch release) {
        mockTransport(coordinator).addSendBehavior(
            internalCluster().getInstance(TransportService.class, searchNode),
            (connection, requestId, action, request, options) -> {
                if (action.equals(FetchService.FETCH_ACTION_NAME)) {
                    fetchSent.countDown();
                    safeAwait(release);
                }
                connection.sendRequest(requestId, action, request, options);
            }
        );
    }

    /**
     * Counts down once {@code coordinator} receives the answer of {@code searchNode} to the query phase. A data node answers
     * once the coordinator fetched all its pages.
     */
    private static CountDownLatch queryPhaseAnswered(String coordinator, String searchNode) {
        CountDownLatch answered = new CountDownLatch(1);
        mockTransport(coordinator).addMessageListener(new TransportMessageListener() {
            @Override
            @SuppressWarnings("rawtypes")
            public void onResponseReceived(long requestId, Transport.ResponseContext context, int networkMessageSize) {
                if (context != null
                    && context.action().equals(ComputeService.DATA_ACTION_NAME)
                    && context.connection().getNode().getName().equals(searchNode)) {
                    answered.countDown();
                }
            }
        });
        return answered;
    }

    /**
     * The fetches that a coordinator sends over the network and the answers it gets, by node name.
     */
    private static final class FetchTraffic implements TransportMessageListener {
        /** The documents the fetches to each node asked for. */
        private final Map<String, Integer> documentsSent = new ConcurrentHashMap<>();
        /** The nodes that answered a fetch. */
        private final Set<String> answeredBy = ConcurrentHashMap.newKeySet();

        @Override
        public void onRequestSent(
            DiscoveryNode node,
            long requestId,
            String action,
            TransportRequest request,
            TransportRequestOptions finalOptions,
            int networkMessageSize
        ) {
            if (action.equals(FetchService.FETCH_ACTION_NAME)) {
                documentsSent.merge(node.getName(), ((FetchRequest) request).totalDocs(), Integer::sum);
            }
        }

        @Override
        @SuppressWarnings("rawtypes")
        public void onResponseReceived(long requestId, Transport.ResponseContext context, int networkMessageSize) {
            if (context != null && context.action().equals(FetchService.FETCH_ACTION_NAME)) {
                answeredBy.add(context.connection().getNode().getName());
            }
        }
    }

    private static List<List<Object>> rows(EsqlQueryResponse response) {
        List<List<Object>> rows = new ArrayList<>();
        for (Iterable<Object> row : response.rows()) {
            List<Object> values = new ArrayList<>();
            row.forEach(values::add);
            rows.add(values);
        }
        return rows;
    }

    /**
     * The name of the node that holds the only search shard of {@code index}, once no relocation of it runs.
     */
    private String searchNodeOf(String index) {
        ClusterState state = clusterService().state();
        List<ShardRouting> searchShards = state.routingTable().index(index).shard(0).assignedUnpromotableShards();
        assertThat(searchShards, hasSize(1));
        return state.nodes().get(searchShards.getFirst().currentNodeId()).getName();
    }

    private static EsqlQueryRequest request(boolean allowPartialResults) {
        return syncEsqlQueryRequest(QUERY).pragmas(
            new QueryPragmas(Settings.builder().put(QueryPragmas.FETCH_PHASE.getKey(), true).build())
        ).allowPartialResults(allowPartialResults);
    }

    /**
     * The rows of {@link #QUERY}: the {@link #LIMIT} highest {@code ts} of both indices, with the payloads they were first
     * indexed with.
     */
    private static List<List<Object>> winners() {
        long highest = 2L * DOCS_PER_INDEX - 1;
        return LongStream.iterate(highest, ts -> ts - 1).limit(LIMIT).mapToObj(ts -> List.<Object>of(ts, "payload-" + ts)).toList();
    }

    private static MockTransportService mockTransport(String node) {
        return (MockTransportService) internalCluster().getInstance(TransportService.class, node);
    }
}
