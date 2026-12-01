/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.esql.plugin;

import org.elasticsearch.ResourceNotFoundException;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpClient;
import org.elasticsearch.test.transport.MockTransport;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xpack.esql.action.EsqlStreamGetResultAction;
import org.elasticsearch.xpack.esql.streaming.GetStreamResultRequest;
import org.elasticsearch.xpack.esql.streaming.InMemoryStreamStore;
import org.elasticsearch.xpack.esql.streaming.StreamId;
import org.elasticsearch.xpack.esql.streaming.StreamStorage;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicReference;

import static org.hamcrest.Matchers.equalTo;

/**
 * Tests what {@link TransportEsqlStreamGetResultsAction} does before the stream is read. The read itself is tested with the producer
 * and over HTTP.
 */
public class TransportEsqlStreamGetResultsActionTests extends ESTestCase {

    /**
     * The storage of a stream belongs to a project, and the project is the one of the request. It is not known when the node creates
     * the action, so it has to be asked for with every request, and a request of another project must get the storage of that one.
     */
    public void testTheStorageIsTheOneOfTheProjectOfTheRequest() {
        ThreadPool threadPool = new TestThreadPool(getTestName());
        ClusterService clusterService = ClusterServiceUtils.createClusterService(threadPool);
        TransportService transportService = new MockTransport().createTransportService(
            Settings.EMPTY,
            threadPool,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            address -> DiscoveryNodeUtils.create("node"),
            null,
            Set.of()
        );
        try {
            AtomicReference<ProjectId> projectOfTheRequest = new AtomicReference<>();
            List<ProjectId> askedFor = new ArrayList<>();
            TransportEsqlStreamGetResultsAction action = new TransportEsqlStreamGetResultsAction(
                transportService,
                new ActionFilters(Set.of()),
                clusterService,
                threadPool,
                new NoOpClient(threadPool),
                TestProjectResolvers.singleProject(projectOfTheRequest::get)
            ) {
                @Override
                protected StreamStorage streamStorage(ProjectId projectId) {
                    askedFor.add(projectId);
                    // a real storage that knows no stream, so the request ends as not found, after the storage was asked for
                    return new InMemoryStreamStore();
                }
            };
            assertThat("no project is asked for when the action is created: there is no request yet", askedFor, equalTo(List.of()));

            List<ProjectId> projects = List.of(randomUniqueProjectId(), randomUniqueProjectId());
            for (ProjectId project : projects) {
                projectOfTheRequest.set(project);
                String streamId = StreamId.newStreamId(new TaskId("node", randomNonNegativeLong())).encoded();
                GetStreamResultRequest request = new GetStreamResultRequest(
                    streamId,
                    0,
                    GetStreamResultRequest.NO_LIMIT,
                    GetStreamResultRequest.NO_LIMIT,
                    null
                );
                PlainActionFuture<ActionResponse.Empty> future = new PlainActionFuture<>();

                action.doExecute(
                    new CancellableTask(1, "transport", EsqlStreamGetResultAction.NAME, "test", TaskId.EMPTY_TASK_ID, Map.of()),
                    request,
                    future
                );

                expectThrows(ResourceNotFoundException.class, equalTo(streamId), future::actionGet);
            }
            assertThat(askedFor, equalTo(projects));
        } finally {
            transportService.close();
            clusterService.close();
            terminate(threadPool);
        }
    }
}
