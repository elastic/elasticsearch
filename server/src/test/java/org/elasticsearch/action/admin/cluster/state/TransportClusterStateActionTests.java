/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.admin.cluster.state;

import org.elasticsearch.TransportVersion;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.IndicesOptions;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.DataStreamTestHelper;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.ReservedStateHandlerMetadata;
import org.elasticsearch.cluster.metadata.ReservedStateMetadata;
import org.elasticsearch.cluster.node.VersionInformation;
import org.elasticsearch.cluster.project.DefaultProjectResolver;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.GlobalRoutingTableTestHelper;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.common.collect.ImmutableOpenMap;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.indices.TestIndexNameExpressionResolver;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.Task;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.test.transport.MockTransportService;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.transport.TransportService;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;

import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.notNullValue;

public class TransportClusterStateActionTests extends ESTestCase {

    private TestThreadPool threadPool;
    private TransportService transportService;
    private Task task;
    private IndexNameExpressionResolver indexResolver;

    @Before
    public void start() {
        threadPool = new TestThreadPool(getTestName());
        transportService = MockTransportService.createNewService(
            Settings.EMPTY,
            VersionInformation.CURRENT,
            TransportVersion.current(),
            threadPool
        );
        transportService.start();
        indexResolver = TestIndexNameExpressionResolver.newInstance(threadPool.getThreadContext());
        task = new CancellableTask(
            randomLong(),
            randomAlphaOfLength(8),
            ClusterStateAction.NAME,
            randomAlphaOfLengthBetween(8, 24),
            null,
            Map.of()
        );
    }

    @After
    public void stop() {
        transportService.stop();
        threadPool.close();
    }

    public void testGetClusterStateWithDefaultProjectOnly() throws Exception {
        final ProjectResolver projectResolver = DefaultProjectResolver.INSTANCE;

        final Set<String> indexNames = randomSet(1, 8, () -> randomAlphaOfLengthBetween(4, 12));
        final ClusterStateRequest request = buildRandomRequest(indexNames, false);
        final String[] expectedIndices = getExpectedIndices(request, indexNames);

        final ProjectId projectId = Metadata.DEFAULT_PROJECT_ID;
        final ProjectMetadata.Builder project = projectBuilder(projectId, indexNames);
        final ClusterState state = buildClusterState(false, project);

        final ClusterStateResponse response = executeAction(createAction(projectResolver), request, state);

        assertThat(response.getClusterName(), equalTo(state.getClusterName()));
        assertSingleProjectResponse(request, response, projectId, expectedIndices, false);
    }

    public void testFilteredClusterStateIncludesSelectedFailureStoreMetadata() throws Exception {
        final String stream = "test-stream";
        final IndexMetadata backing = DataStreamTestHelper.createBackingIndex(stream, 1).build();
        final IndexMetadata firstFailure = DataStreamTestHelper.createFailureStore(stream, 2).build();
        final IndexMetadata secondFailure = DataStreamTestHelper.createFailureStore(stream, 3).build();
        final var dataStream = DataStreamTestHelper.newInstance(
            stream,
            List.of(backing.getIndex()),
            List.of(firstFailure.getIndex(), secondFailure.getIndex())
        );
        final ProjectId projectId = Metadata.DEFAULT_PROJECT_ID;
        final ClusterState state = buildClusterState(
            false,
            projectBuilder(projectId, List.of("unrelated-index")).put(backing, false)
                .put(firstFailure, false)
                .put(secondFailure, false)
                .put(dataStream)
        );
        final ClusterStateRequest request = new ClusterStateRequest(TEST_REQUEST_TIMEOUT).clear()
            .metadata(true)
            .indicesOptions(IndicesOptions.lenientExpandHidden());
        final TransportClusterStateAction action = createAction(DefaultProjectResolver.INSTANCE);

        request.indices(firstFailure.getIndex().getName(), "missing-index");
        final var selectedFailure = executeAction(action, request, state).getState().metadata().getProject(projectId);
        assertThat(selectedFailure.indices().keySet(), containsInAnyOrder(backing.getIndex().getName(), firstFailure.getIndex().getName()));
        assertThat(selectedFailure.dataStreams().get(stream), equalTo(dataStream));

        request.indices(stream + "::failures");
        final var allFailures = executeAction(action, request, state).getState().metadata().getProject(projectId);
        assertThat(
            allFailures.indices().keySet(),
            containsInAnyOrder(backing.getIndex().getName(), firstFailure.getIndex().getName(), secondFailure.getIndex().getName())
        );

        request.indices(stream + "::data");
        final var regularBacking = executeAction(action, request, state).getState().metadata().getProject(projectId);
        assertThat(regularBacking.indices().keySet(), contains(backing.getIndex().getName()));
    }

    public void testGetClusterStateForOneProjectOfMany() throws Exception {
        final Set<String> indexNames = randomSet(1, 8, () -> randomAlphaOfLengthBetween(4, 12));
        final ProjectId projectId = randomUniqueProjectId();

        final ProjectResolver projectResolver = TestProjectResolvers.singleProject(projectId);
        final ClusterStateRequest request = buildRandomRequest(indexNames, false);
        final String[] expectedIndices = getExpectedIndices(request, indexNames);

        final int numberOfProjects = randomIntBetween(2, 5);
        final ProjectMetadata.Builder[] projects = new ProjectMetadata.Builder[numberOfProjects];
        projects[0] = projectBuilder(projectId, indexNames);
        for (int i = 1; i < numberOfProjects; i++) {
            projects[i] = projectBuilder(randomUniqueProjectId(), randomSet(0, 12, () -> randomAlphaOfLengthBetween(4, 12)));
        }
        final ClusterState state = buildClusterState(projects);

        final ClusterStateResponse response = executeAction(createAction(projectResolver), request, state);

        assertThat(response.getClusterName(), equalTo(state.getClusterName()));
        assertSingleProjectResponse(request, response, projectId, expectedIndices, true);
    }

    public void testGetClusterStateForManyProjects() throws Exception {
        final int numberOfProjects = randomIntBetween(2, 5);
        final ProjectMetadata.Builder[] projects = new ProjectMetadata.Builder[numberOfProjects];
        final ProjectId[] projectIds = new ProjectId[numberOfProjects];
        final Set<String> indexNames = randomSet(5, 20, () -> randomAlphaOfLengthBetween(4, 12));
        for (int i = 0; i < numberOfProjects; i++) {
            projectIds[i] = randomUniqueProjectId();
            projects[i] = projectBuilder(projectIds[i], randomSubsetOf(indexNames));
        }
        final ClusterState state = buildClusterState(projects);

        final ProjectResolver projectResolver = TestProjectResolvers.allProjects();
        final ClusterStateRequest request = buildRandomRequest(indexNames, true);
        final Set<String> requestedIndices = Set.of(getExpectedIndices(request, indexNames));

        final ClusterStateResponse response = executeAction(createAction(projectResolver), request, state);
        assertThat(response.getClusterName(), equalTo(state.getClusterName()));

        assertThat(response.getState().metadata().projects(), aMapWithSize(numberOfProjects));
        assertThat(response.getState().metadata().projects().keySet(), containsInAnyOrder(projectIds));

        // This is because the ClusterState.Builder currently forces the routing table to contain all projects
        // If we relax that, then it would be OK for this map to be empty when request.routingTable() is false
        assertThat(response.getState().globalRoutingTable().routingTables(), aMapWithSize(numberOfProjects));
        assertThat(response.getState().globalRoutingTable().routingTables().keySet(), containsInAnyOrder(projectIds));

        for (ProjectId projectId : projectIds) {
            String[] expectedIndices = Sets.intersection(state.metadata().getProject(projectId).indices().keySet(), requestedIndices)
                .toArray(String[]::new);
            final ProjectMetadata project = response.getState().metadata().getProject(projectId);
            assertThat(project, notNullValue());
            if (request.metadata()) {
                assertThat(project.indices().keySet(), containsInAnyOrder(expectedIndices));
            } else {
                assertThat(project.indices(), anEmptyMap());
            }
            if (request.routingTable()) {
                final RoutingTable routingTable = response.getState().globalRoutingTable().routingTable(projectId);
                assertThat(routingTable, notNullValue());
                assertThat(routingTable.indicesRouting().keySet(), containsInAnyOrder(expectedIndices));
            }
            if (request.customs()) {
                ProjectStateRegistry projectStateRegistry = ProjectStateRegistry.get(response.getState());
                assertThat(projectStateRegistry.size(), equalTo(numberOfProjects));
                Settings projectSettings = projectStateRegistry.getProjectSettings(projectId);
                assertThat(projectSettings, notNullValue());
                assertThat(projectSettings.keySet(), contains("setting_1"));
            }
        }
    }

    private static void assertSingleProjectResponse(
        ClusterStateRequest request,
        ClusterStateResponse response,
        ProjectId projectId,
        String[] expectedIndices,
        boolean multiprojectEnabled
    ) {
        final Metadata metadata = response.getState().metadata();
        assertThat(metadata.projects().keySet(), contains(projectId));
        if (request.metadata()) {
            assertThat(metadata.getProject(projectId).indices().keySet(), containsInAnyOrder(expectedIndices));

            if (request.indices().length == 0) {
                Map<String, ReservedStateMetadata> reservedStateMetadataMap = metadata.reservedStateMetadata();
                assertThat(reservedStateMetadataMap, aMapWithSize(1));
                ReservedStateMetadata fileSettings = reservedStateMetadataMap.get("file_settings");
                assertNotNull(fileSettings);
                assertThat(fileSettings.version(), equalTo(43L));
                Map<String, ReservedStateHandlerMetadata> handlers = fileSettings.handlers();
                if (multiprojectEnabled) {
                    assertThat(handlers, aMapWithSize(2));
                } else {
                    assertThat(handlers, aMapWithSize(1));
                }
                ReservedStateHandlerMetadata clusterSettingsHandler = handlers.get("cluster_settings");
                assertNotNull(clusterSettingsHandler);
                assertThat(clusterSettingsHandler.keys(), containsInAnyOrder("setting_1", "setting_2"));
                ReservedStateHandlerMetadata projectSettingsHandler = handlers.get("project_settings");
                if (multiprojectEnabled) {
                    assertNotNull(projectSettingsHandler);
                    assertThat(projectSettingsHandler.keys(), containsInAnyOrder("setting_1"));
                } else {
                    assertNull(projectSettingsHandler);
                }
            }
        } else {
            assertThat(metadata.getProject(projectId).indices(), anEmptyMap());
        }

        final ImmutableOpenMap<ProjectId, RoutingTable> routingTables = response.getState().globalRoutingTable().routingTables();
        assertThat(routingTables, aMapWithSize(1));
        assertThat(routingTables, hasKey(projectId));
        if (request.routingTable()) {
            assertThat(routingTables.get(projectId).indicesRouting().keySet(), containsInAnyOrder(expectedIndices));
        } else {
            assertThat(routingTables.get(projectId).indicesRouting(), anEmptyMap());
        }
        if (request.customs() && multiprojectEnabled) {
            ProjectStateRegistry projectStateRegistry = ProjectStateRegistry.get(response.getState());
            assertThat(projectStateRegistry.size(), equalTo(1));
            Settings projectSettings = projectStateRegistry.getProjectSettings(projectId);
            assertThat(projectSettings, notNullValue());
            assertThat(projectSettings.keySet(), contains("setting_1"));
        }
    }

    private TransportClusterStateAction createAction(ProjectResolver projectResolver) {
        return new TransportClusterStateAction(
            transportService,
            null,
            threadPool,
            ActionFilters.EMPTY,
            indexResolver,
            projectResolver,
            new NoOpClient(threadPool)
        );
    }

    private ClusterStateResponse executeAction(TransportClusterStateAction action, ClusterStateRequest request, ClusterState state)
        throws IOException, InterruptedException, ExecutionException {
        final PlainActionFuture<ClusterStateResponse> future = new PlainActionFuture<>();
        action.localClusterStateOperation(task, request, state, future);
        return future.get();
    }

    private static String[] getExpectedIndices(ClusterStateRequest request, Set<String> indexNames) {
        if (request.indices().length > 0) {
            return request.indices();
        } else {
            return indexNames.toArray(String[]::new);
        }
    }

    private static ClusterStateRequest buildRandomRequest(Set<String> indexNames, boolean multipleProjects) {
        final ClusterStateRequest request = new ClusterStateRequest(TEST_REQUEST_TIMEOUT);
        if (randomBoolean()) {
            final int numberSelectedIndices = randomIntBetween(1, indexNames.size());
            request.indices(randomSubsetOf(numberSelectedIndices, indexNames).toArray(String[]::new));
            request.metadata(true);
        } else {
            request.metadata(randomBoolean());
        }
        request.nodes(randomBoolean());
        request.routingTable(randomBoolean());
        request.blocks(randomBoolean());
        request.customs(true);
        request.multiproject(multipleProjects);
        return request;
    }

    private static ClusterState buildClusterState(ProjectMetadata.Builder... projects) {
        return buildClusterState(true, projects);
    }

    private static ClusterState buildClusterState(boolean multiprojectEnabled, ProjectMetadata.Builder... projects) {
        assert multiprojectEnabled || projects.length == 1;
        final Metadata.Builder metadataBuilder = Metadata.builder();
        metadataBuilder.put(
            ReservedStateMetadata.builder("file_settings")
                .version(43L)
                .putHandler(new ReservedStateHandlerMetadata("cluster_settings", Set.of("setting_1", "setting_2")))
                .build()
        );
        Arrays.stream(projects).forEach(metadataBuilder::put);
        final var metadata = metadataBuilder.build();

        ClusterState.Builder csBuilder = ClusterState.builder(new ClusterName(randomAlphaOfLengthBetween(4, 12)));
        ProjectStateRegistry.Builder psBuilder = ProjectStateRegistry.builder();
        if (multiprojectEnabled) {
            for (ProjectMetadata.Builder project : projects) {
                psBuilder.putReservedStateMetadata(
                    project.getId(),
                    ReservedStateMetadata.builder("file_settings")
                        .version(43L)
                        .putHandler(new ReservedStateHandlerMetadata("project_settings", Set.of("setting_1")))
                        .build()
                ).putProjectSettings(project.getId(), Settings.builder().put("setting_1", randomIdentifier()).build());
            }
        }
        return csBuilder.metadata(metadata)
            .routingTable(GlobalRoutingTableTestHelper.buildRoutingTable(metadata, RoutingTable.Builder::addAsNew))
            .putCustom(ProjectStateRegistry.TYPE, psBuilder.build())
            .build();
    }

    private static ProjectMetadata.Builder projectBuilder(ProjectId projectId, Collection<String> indexNames) {
        final ProjectMetadata.Builder project = ProjectMetadata.builder(projectId);
        indexNames.forEach(
            index -> project.put(
                IndexMetadata.builder(index)
                    .settings(
                        indexSettings(IndexVersion.current(), randomIntBetween(1, 5), randomIntBetween(0, 3)).put(
                            IndexMetadata.SETTING_INDEX_UUID,
                            randomUUID()
                        )
                    )
                    .build(),
                false
            )
        );
        return project;
    }
}
