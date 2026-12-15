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
import org.elasticsearch.action.ResolvedIndexExpression;
import org.elasticsearch.action.ResolvedIndexExpressions;
import org.elasticsearch.action.admin.indices.resolve.ResolveIndexAction;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.io.stream.NamedWriteableRegistry;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.TimeValue;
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
