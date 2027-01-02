/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.indices.alias;

import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.RequestValidators;
import org.elasticsearch.action.admin.indices.alias.IndicesAliasesRequest.AliasActions;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.NotMasterException;
import org.elasticsearch.cluster.coordination.FailedToCommitClusterStateException;
import org.elasticsearch.cluster.metadata.AliasAction;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.MetadataIndexAliasesService;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.transport.CapturingTransport;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.junit.After;
import org.junit.Before;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.elasticsearch.test.ClusterServiceUtils.createClusterService;
import static org.elasticsearch.test.ClusterServiceUtils.setState;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasSize;

public class TransportIndicesAliasesActionTests extends ESTestCase {

    private ThreadPool threadPool;
    private CapturingTransport transport;
    private ClusterService clusterService;
    private TransportService transportService;
    private DiscoveryNode localNode;
    private DiscoveryNode remoteNode;
    private ProjectId projectId;

    @Before
    public void initServices() {
        threadPool = new TestThreadPool(getTestName());
        localNode = DiscoveryNodeUtils.builder("local_node").roles(Set.of(DiscoveryNodeRole.MASTER_ROLE)).build();
        remoteNode = DiscoveryNodeUtils.builder("remote_node").roles(Set.of(DiscoveryNodeRole.MASTER_ROLE)).build();
        clusterService = createClusterService(threadPool, localNode);
        transport = new CapturingTransport();
        transportService = transport.createTransportService(
            clusterService.getSettings(),
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            x -> clusterService.localNode(),
            null,
            Set.of()
        );
        transportService.start();
        transportService.acceptIncomingRequests();
        projectId = randomProjectIdOrDefault();
    }

    @After
    public void closeServices() {
        clusterService.close();
        transportService.close();
        terminate(threadPool);
    }

    public void testRetryAfterMasterStepsDownBeforePublishing() {
        final boolean reElected = randomBoolean();
        final CapturingAliasesService aliasesService = new CapturingAliasesService(reElected ? localNode : remoteNode);
        final var projectResolver = TestProjectResolvers.singleProject(projectId);
        final TransportIndicesAliasesAction action = new TransportIndicesAliasesAction(
            transportService,
            clusterService,
            threadPool,
            aliasesService,
            new ActionFilters(Set.of()),
            projectResolver,
            TestIndexNameExpressionResolver.newInstance(projectResolver),
            new RequestValidators<>(List.of()),
            EmptySystemIndices.INSTANCE,
            (reason, priority, listener) -> listener.onResponse(null)
        );
        setState(clusterService, stateWithMaster(localNode, 1));

        final IndicesAliasesRequest request = new IndicesAliasesRequest(TimeValue.timeValueHours(1), TimeValue.THIRTY_SECONDS)
            .addAliasAction(AliasActions.removeIndex().index("source"))
            .addAliasAction(AliasActions.add().index("target").alias("source"));
        final PlainActionFuture<IndicesAliasesResponse> future = new PlainActionFuture<>();
        ActionTestUtils.execute(action, null, request, future);

        assertThat(request.aliasActions(), hasSize(2));
        if (reElected) {
            // The retry ran the operation locally again and its update was acknowledged
            assertThat(aliasesService.submitted, hasSize(2));
            for (IndicesAliasesClusterStateUpdateRequest submitted : aliasesService.submitted) {
                assertThat(describe(submitted.actions()), equalTo(List.of("RemoveIndex[source]", "Add[target]")));
                assertThat(submitted.actionResults(), hasSize(2));
            }
            assertTrue(safeGet(future).isAcknowledged());
        } else {
            // The retry forwarded the request, which still carries its alias actions, to the new master
            assertThat(aliasesService.submitted, hasSize(1));
            final CapturingTransport.CapturedRequest[] forwarded = transport.getCapturedRequestsAndClear();
            assertThat(forwarded.length, equalTo(1));
            assertThat(forwarded[0].node(), equalTo(remoteNode));
            assertThat(forwarded[0].action(), equalTo(TransportIndicesAliasesAction.NAME));
            transport.handleResponse(forwarded[0].requestId(), IndicesAliasesResponse.ACKNOWLEDGED_NO_ERRORS);
            assertTrue(safeGet(future).isAcknowledged());
        }
    }

    private ClusterState stateWithMaster(DiscoveryNode master, long version) {
        return ClusterState.builder(ClusterStateCreationUtils.state(localNode, master, new DiscoveryNode[] { localNode, remoteNode }))
            .version(version)
            .putProjectMetadata(
                ProjectMetadata.builder(projectId)
                    .put(IndexMetadata.builder("source").settings(indexSettings(IndexVersion.current(), 1, 0)).build(), false)
                    .put(IndexMetadata.builder("target").settings(indexSettings(IndexVersion.current(), 1, 0)).build(), false)
            )
            .build();
    }

    /**
     * {@link AliasAction} does not implement {@code equals}, so the actions are compared by their type and index.
     */
    private static List<String> describe(List<AliasAction> actions) {
        return actions.stream().map(a -> a.getClass().getSimpleName() + "[" + a.getIndex() + "]").toList();
    }

    /**
     * Stands in for the master service, which this test does not run. The first update fails as if the local node stepped down
     * before publishing it, after the cluster state reports the {@code nextMaster}. Later updates are acknowledged with the
     * response that {@code MetadataIndexAliasesService.ApplyAliasesTask#onAllNodesAcked} builds.
     */
    private class CapturingAliasesService extends MetadataIndexAliasesService {
        private final DiscoveryNode nextMaster;
        private final List<IndicesAliasesClusterStateUpdateRequest> submitted = new ArrayList<>();

        CapturingAliasesService(DiscoveryNode nextMaster) {
            super(clusterService, null, null);
            this.nextMaster = nextMaster;
        }

        @Override
        public void indicesAliases(IndicesAliasesClusterStateUpdateRequest request, ActionListener<IndicesAliasesResponse> listener) {
            submitted.add(request);
            if (submitted.size() == 1) {
                setState(clusterService, stateWithMaster(nextMaster, clusterService.state().version() + 1));
                listener.onFailure(
                    randomBoolean() ? new NotMasterException("no longer master") : new FailedToCommitClusterStateException("stepped down")
                );
            } else {
                listener.onResponse(IndicesAliasesResponse.build(request.actionResults()));
            }
        }
    }
}
