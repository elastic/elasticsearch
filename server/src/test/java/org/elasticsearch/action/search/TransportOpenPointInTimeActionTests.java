/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.search;

import org.elasticsearch.ElasticsearchSecurityException;
import org.elasticsearch.ElasticsearchTimeoutException;
import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.OriginalIndices;
import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.admin.indices.resolve.ResolveIndexAction;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.routing.SplitShardCountSummary;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.rest.action.search.SearchResponseMetrics;
import org.elasticsearch.search.SearchResponseUtils;
import org.elasticsearch.search.crossproject.CrossProjectModeDecider;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.RemoteClusterConnectionTests;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.arrayContaining;
import static org.hamcrest.Matchers.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

public class TransportOpenPointInTimeActionTests extends ESTestCase {

    private static final IndicesOptions CROSS_PROJECT_OPTIONS = IndicesOptions.builder(IndicesOptions.strictExpandOpen())
        .crossProjectModeOptions(new IndicesOptions.CrossProjectModeOptions(true))
        .build();

    public void testPartialOpenKeepsALinkedProjectWhoseResolutionFailed() {
        assertOpenKeepsUnresolvedLinkedProject(new ElasticsearchTimeoutException("linked project unavailable"), true, true);
    }

    public void testStrictOpenKeepsALinkedProjectWhoseResolutionFailed() {
        assertOpenKeepsUnresolvedLinkedProject(new ElasticsearchTimeoutException("linked project unavailable"), true, false);
    }

    public void testOpenKeepsAnUnreachableLinkedProject() {
        assertOpenKeepsUnresolvedLinkedProject(new ElasticsearchTimeoutException("linked project unavailable"), false, randomBoolean());
    }

    public void testOpenKeepsALinkedProjectThatRefusesTheUser() {
        Exception denied = new ElasticsearchSecurityException("action [indices:admin/resolve/index] is unauthorized", RestStatus.FORBIDDEN);
        assertOpenKeepsUnresolvedLinkedProject(denied, true, randomBoolean());
    }

    public void testOriginOnlyOpenWithoutLocalResolutionSkipsValidation() {
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("logs-000001");
        request.keepAlive(TimeValue.timeValueMinutes(1));
        request.indicesOptions(CROSS_PROJECT_OPTIONS);
        AtomicBoolean resolutionReached = new AtomicBoolean();
        SearchRequest opened = openPit(request, new IllegalStateException("unused"), true, resolutionReached);
        assertThat(opened.indices(), arrayContaining("logs-000001"));
        assertFalse("an origin-only open must not ask the linked project to resolve", resolutionReached.get());
    }

    /** A user may be able to read {@code index} only through {@code alias}, and the cluster doesn't report an alias without a filter. */
    public void testARemoteShardOpensUnderTheAliasThatLeadsToIt() {
        assertThat(namesToOpen(remoteShard("index"), "remote:alias"), arrayContaining("alias"));
    }

    /** Any of them may be the one that leads to the shard. */
    public void testARemoteShardOpensUnderEveryAliasOfTheRequest() {
        assertThat(namesToOpen(remoteShard("index"), "remote:alias", "remote:data-stream"), arrayContaining("alias", "data-stream"));
    }

    public void testARemoteShardWhoseIndexIsRequestedOpensUnderIt() {
        assertThat(namesToOpen(remoteShard("index"), "remote:index", "remote:alias"), arrayContaining("index"));
    }

    /** Another index of the request can't lead to the shard. */
    public void testARemoteShardBehindAnAliasLeavesOutTheRequestedIndices() {
        SearchShardIterator behindTheAlias = remoteShard("index");
        List<SearchShardIterator> shards = List.of(behindTheAlias, remoteShard("other-index"));
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("remote:alias", "remote:other-index");
        var names = TransportOpenPointInTimeAction.remoteNames(request, shards);
        assertThat(TransportOpenPointInTimeAction.namesToOpen(behindTheAlias, names).indices(), arrayContaining("alias"));
    }

    public void testARemoteShardKeepsTheAliasWithAFilter() {
        SearchShardIterator shard = shard("remote", "index", "filtered-alias");
        assertThat(namesToOpen(shard, "remote:filtered-alias", "remote:other-alias"), arrayContaining("filtered-alias"));
    }

    /** These can match more than the user may read, and security doesn't replace them in a request to one shard. */
    public void testARemoteShardOpensUnderItsIndexIfANameIsAnExpression() {
        for (String expression : List.of(
            "remote:al*",
            "remote:-other",
            "remote:<index-{now/d}>",
            "remote:_all",
            "remote:logs::failures",
            "rem*:x"
        )) {
            assertThat(expression, namesToOpen(remoteShard("index"), "remote:alias", expression), arrayContaining("index"));
        }
    }

    /** The remote cluster drops a name the user may not read. The request for the shard would be denied for it. */
    public void testARemoteShardOpensUnderItsIndexIfTheRequestIgnoresUnavailableNames() {
        SearchShardIterator shard = remoteShard("index");
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("remote:alias", "remote:denied").indicesOptions(
            IndicesOptions.lenientExpandOpen()
        );
        var names = TransportOpenPointInTimeAction.remoteNames(request, List.of(shard));
        assertThat(TransportOpenPointInTimeAction.namesToOpen(shard, names).indices(), arrayContaining("index"));
    }

    /** This cluster knows the alias that leads to a shard of its own. */
    public void testALocalShardKeepsItsNames() {
        assertThat(namesToOpen(shard(null, "index", "index"), "alias", "remote:alias"), arrayContaining("index"));
    }

    public void testARemoteShardIgnoresTheNamesOfOtherClusters() {
        assertThat(namesToOpen(remoteShard("index"), "alias", "other-remote:alias"), arrayContaining("index"));
    }

    private static String[] namesToOpen(SearchShardIterator shard, String... requested) {
        var names = TransportOpenPointInTimeAction.remoteNames(new OpenPointInTimeRequest(requested), List.of(shard));
        return TransportOpenPointInTimeAction.namesToOpen(shard, names).indices();
    }

    private static SearchShardIterator remoteShard(String index) {
        return shard("remote", index, index);
    }

    private static SearchShardIterator shard(String clusterAlias, String index, String... names) {
        return new SearchShardIterator(
            clusterAlias,
            new ShardId(index, index + "-uuid", 0),
            List.of(),
            new OriginalIndices(names, SearchRequest.DEFAULT_INDICES_OPTIONS),
            SplitShardCountSummary.UNSET
        );
    }

    private void assertOpenKeepsUnresolvedLinkedProject(Exception linkedFailure, boolean connected, boolean partial) {
        AtomicBoolean resolutionReached = new AtomicBoolean();
        SearchRequest opened = openWithFailingLinkedProject(linkedFailure, connected, partial, resolutionReached);
        assertThat("the linked project resolves only when it is reachable", resolutionReached.get(), equalTo(connected));
        assertThat(opened.indices(), arrayContaining("logs-000001", "linked:logs-*", "linked:-logs-test"));
        assertThat(opened.allowPartialSearchResults(), equalTo(partial));
    }

    private SearchRequest openWithFailingLinkedProject(
        Exception linkedFailure,
        boolean connected,
        boolean partial,
        AtomicBoolean resolutionReached
    ) {
        OpenPointInTimeRequest request = new OpenPointInTimeRequest("logs-*", "linked:logs-*", "linked:-logs-test");
        request.keepAlive(TimeValue.timeValueMinutes(1));
        request.indicesOptions(CROSS_PROJECT_OPTIONS);
        request.allowPartialSearchResults(partial);
        request.setResolvedIndexExpressions(
            new ResolvedIndexExpressions(
                List.of(
                    new ResolvedIndexExpression(
                        "logs-*",
                        new ResolvedIndexExpression.LocalExpressions(
                            Set.of("logs-000001"),
                            ResolvedIndexExpression.LocalIndexResolutionResult.SUCCESS
                        ),
                        Set.of("linked:logs-*")
                    )
                ),
                null
            )
        );
        return openPit(request, linkedFailure, connected, resolutionReached);
    }

    private SearchRequest openPit(
        OpenPointInTimeRequest request,
        Exception linkedFailure,
        boolean connected,
        AtomicBoolean resolutionReached
    ) {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        List<DiscoveryNode> linkedNodes = new CopyOnWriteArrayList<>();
        try (
            MockTransportService linked = RemoteClusterConnectionTests.startTransport(
                "linked",
                linkedNodes,
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool
            );
            MockTransportService transportService = MockTransportService.createNewService(
                Settings.builder().putList("cluster.remote.linked.seeds", linked.getLocalNode().getAddress().toString()).build(),
                VersionInformation.CURRENT,
                TransportVersion.current(),
                threadPool
            );
            ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool)
        ) {
            linkedNodes.add(linked.getLocalNode());
            transportService.start();
            transportService.acceptIncomingRequests();
            // TransportSearchAction is mocked to capture the request it is asked to open: the shard-opening phase is not under test.
            TransportSearchAction searchAction = mock(TransportSearchAction.class);
            TransportOpenPointInTimeAction action = new TransportOpenPointInTimeAction(
                transportService,
                null,
                new ActionFilters(Set.of()),
                searchAction,
                new SearchTransportService(transportService, null, null),
                new NamedWriteableRegistry(List.of()),
                clusterService,
                new SearchResponseMetrics(TelemetryProvider.NOOP.getMeterRegistry()),
                new CrossProjectModeDecider(Settings.builder().put("serverless.cross_project.enabled", true).build())
            );
            linked.registerRequestHandler(
                ResolveIndexAction.REMOTE_TYPE.name(),
                EsExecutors.DIRECT_EXECUTOR_SERVICE,
                ResolveIndexAction.Request::new,
                (resolveRequest, channel, task) -> {
                    resolutionReached.set(true);
                    channel.sendResponse(linkedFailure);
                }
            );
            if (connected == false) {
                linked.close();
            }

            AtomicReference<SearchRequest> openedSearch = new AtomicReference<>();
            doAnswer(invocation -> {
                openedSearch.set(invocation.getArgument(1));
                ActionListener<SearchResponse> listener = invocation.getArgument(2);
                SearchResponse response = SearchResponseUtils.response().pointInTimeId(new BytesArray("pit")).build();
                try {
                    listener.onResponse(response);
                } finally {
                    response.decRef();
                }
                return null;
            }).when(searchAction).executeOpenPit(any(), any(), any(), any());

            PlainActionFuture<OpenPointInTimeResponse> future = new PlainActionFuture<>();
            action.execute(null, request, future);
            safeGet(future);
            return openedSearch.get();
        } finally {
            terminate(threadPool);
        }
    }
}
