/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.action.update;

import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.DocWriteRequest;
import org.elasticsearch.action.DocWriteResponse;
import org.elasticsearch.action.IndicesRequest;
import org.elasticsearch.action.UnavailableShardsException;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequest;
import org.elasticsearch.action.delete.DeleteResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.index.IndexResponse;
import org.elasticsearch.action.support.ActionFilters;
import org.elasticsearch.action.support.AutoCreateIndex;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.replication.ClusterStateCreationUtils;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ProjectState;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.block.ClusterBlock;
import org.elasticsearch.cluster.block.ClusterBlockException;
import org.elasticsearch.cluster.block.ClusterBlockLevel;
import org.elasticsearch.cluster.block.ClusterBlocks;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexNameExpressionResolver;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.cluster.routing.TestShardRouting;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.common.util.concurrent.ThreadContext;
import org.elasticsearch.common.xcontent.XContentHelper;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.get.GetResult;
import org.elasticsearch.index.mapper.MapperService;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.shard.IllegalIndexShardStateException;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.IndexShardState;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.EmptySystemIndices;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.snapshots.Snapshot;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.RandomObjects;
import org.elasticsearch.test.ReachabilityChecker;
import org.elasticsearch.test.transport.CapturingTransport;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.ConnectTransportException;
import org.elasticsearch.transport.RequestHandlerRegistry;
import org.elasticsearch.transport.TestTransportChannel;
import org.elasticsearch.transport.TransportException;
import org.elasticsearch.transport.TransportResponse;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.XContentBuilder;
import org.elasticsearch.xcontent.XContentType;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

import static org.elasticsearch.action.DocWriteResponse.Result.NOT_FOUND;
import static org.elasticsearch.test.ClusterServiceUtils.createClusterService;
import static org.elasticsearch.test.ClusterServiceUtils.setState;
import static org.hamcrest.core.IsEqual.equalTo;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.mockito.Mockito.withSettings;

// This test suite mocks out a fair amount of TransportUpdateAction behavior because it was ported from a
// more generic superclass (TransportInstancesSingleOperationActionTests) that only had a single subclass.
// It deserves more coverage than it currently has.
public class TransportUpdateActionTests extends ESTestCase {

    private static ThreadPool THREAD_POOL;

    private ProjectId projectId;

    private ClusterService clusterService;
    private ProjectResolver projectResolver;
    private CapturingTransport transport;
    private TransportService transportService;

    private static UpdateResponse RESPONSE = new UpdateResponse(new ShardId("index", "index_uuid", 0), "id", -2, 0, 0, NOT_FOUND);

    /**
     * The shard the update targets. The handler looks the shard up by this id, but no check depends on the particular value. The
     * response has to carry it through from the bulk's reply.
     */
    private final ShardId shardId = new ShardId(randomIndexName(), randomUUID(), between(0, 10));

    /**
     * The id of the document the update targets. No check depends on the particular value, but the response has to carry it through
     * from the bulk's reply.
     */
    private final String docId = randomIdentifier();

    class TestTransportUpdateAction extends TransportUpdateAction {
        TestTransportUpdateAction() {
            this(new MyResolver());
        }

        private TestTransportUpdateAction(IndexNameExpressionResolver indexNameExpressionResolver) {
            super(
                THREAD_POOL,
                TransportUpdateActionTests.this.clusterService,
                TransportUpdateActionTests.this.projectResolver,
                TransportUpdateActionTests.this.transportService,
                mock(UpdateHelper.class),
                new ActionFilters(new HashSet<>()),
                indexNameExpressionResolver,
                mock(IndicesService.class),
                new AutoCreateIndex(
                    Settings.EMPTY,
                    new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                    indexNameExpressionResolver,
                    EmptySystemIndices.INSTANCE
                ),
                mock(NodeClient.class)
            );
        }

        @Override
        protected Executor executor(ShardId shardId) {
            return EsExecutors.DIRECT_EXECUTOR_SERVICE;
        }

        @Override
        protected void resolveRequest(ProjectState state, UpdateRequest request) {}
    }

    static class MyResolver extends IndexNameExpressionResolver {
        MyResolver() {
            super(new ThreadContext(Settings.EMPTY), EmptySystemIndices.INSTANCE, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
        }

        @Override
        public String[] concreteIndexNames(ProjectMetadata project, IndicesRequest request) {
            return request.indices();
        }
    }

    @BeforeClass
    public static void startThreadPool() {
        THREAD_POOL = new TestThreadPool(TransportUpdateActionTests.class.getSimpleName());
    }

    @Before
    public void initServices() throws Exception {
        projectId = randomProjectIdOrDefault();
        transport = new CapturingTransport();
        clusterService = createClusterService(THREAD_POOL);
        projectResolver = TestProjectResolvers.singleProject(projectId);
        transportService = transport.createTransportService(
            clusterService.getSettings(),
            THREAD_POOL,
            TransportService.NOOP_TRANSPORT_INTERCEPTOR,
            x -> clusterService.localNode(),
            null,
            Collections.emptySet()
        );
        transportService.start();
        transportService.acceptIncomingRequests();
    }

    @After
    public void closeServices() throws Exception {
        clusterService.close();
        transportService.close();
    }

    @AfterClass
    public static void destroyThreadPool() {
        ThreadPool.terminate(THREAD_POOL, 30, TimeUnit.SECONDS);
        // since static must set to null to be eligible for collection
        THREAD_POOL = null;
    }

    public void testGlobalBlock() {
        UpdateRequest request = new UpdateRequest();
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        ClusterBlocks.Builder block = ClusterBlocks.builder()
            .addGlobalBlock(new ClusterBlock(1, "", false, true, false, RestStatus.SERVICE_UNAVAILABLE, ClusterBlockLevel.ALL));
        setState(
            clusterService,
            ClusterState.builder(clusterService.state()).putProjectMetadata(ProjectMetadata.builder(projectId)).blocks(block)
        );
        try {
            new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();
            listener.get();
            fail("expected ClusterBlockException");
        } catch (Exception e) {
            if (ExceptionsHelper.unwrap(e, ClusterBlockException.class) == null) {
                logger.info("expected ClusterBlockException  but got ", e);
                fail("expected ClusterBlockException");
            }
        }
    }

    public void testBasicRequestWorks() throws InterruptedException, ExecutionException, TimeoutException {
        UpdateRequest request = new UpdateRequest("test", "id");
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", randomBoolean(), ShardRoutingState.STARTED));
        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();
        assertThat(transport.capturedRequests().length, equalTo(1));
        transport.handleResponse(transport.capturedRequests()[0].requestId(), RESPONSE);
        listener.get();
    }

    public void testFailureWithoutRetry() throws Exception {
        UpdateRequest request = new UpdateRequest("test", "id");
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", randomBoolean(), ShardRoutingState.STARTED));

        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();
        assertThat(transport.capturedRequests().length, equalTo(1));
        long requestId = transport.capturedRequests()[0].requestId();
        transport.clear();
        // this should not trigger retry or anything and the listener should report exception immediately
        transport.handleRemoteError(
            requestId,
            new TransportException("a generic transport exception", new Exception("generic test exception"))
        );

        try {
            // result should return immediately
            assertTrue(listener.isDone());
            listener.get();
            fail("this should fail with a transport exception");
        } catch (ExecutionException t) {
            if (ExceptionsHelper.unwrap(t, TransportException.class) == null) {
                logger.info("expected TransportException  but got ", t);
                fail("expected and TransportException");
            }
        }
    }

    public void testSuccessAfterRetryWithClusterStateUpdate() throws Exception {
        UpdateRequest request = new UpdateRequest("test", "id");
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        boolean local = randomBoolean();
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", local, ShardRoutingState.INITIALIZING));
        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();
        // this should fail because primary not initialized
        assertThat(transport.capturedRequests().length, equalTo(0));
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", local, ShardRoutingState.STARTED));
        // this time it should work
        assertThat(transport.capturedRequests().length, equalTo(1));
        transport.handleResponse(transport.capturedRequests()[0].requestId(), RESPONSE);
        listener.get();
    }

    public void testSuccessAfterRetryWithExceptionFromTransport() throws Exception {
        UpdateRequest request = new UpdateRequest("test", "id");
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        boolean local = randomBoolean();
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", local, ShardRoutingState.STARTED));
        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();
        assertThat(transport.capturedRequests().length, equalTo(1));
        long requestId = transport.capturedRequests()[0].requestId();
        transport.clear();
        DiscoveryNode node = clusterService.state().getNodes().getLocalNode();
        transport.handleLocalError(requestId, new ConnectTransportException(node, "test exception"));
        // trigger cluster state observer
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", local, ShardRoutingState.STARTED));
        assertThat(transport.capturedRequests().length, equalTo(1));
        transport.handleResponse(transport.capturedRequests()[0].requestId(), RESPONSE);
        listener.get();
    }

    public void testRetryOfAnAlreadyTimedOutRequest() throws Exception {
        UpdateRequest request = new UpdateRequest("test", "id").timeout(new TimeValue(0, TimeUnit.MILLISECONDS));
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", randomBoolean(), ShardRoutingState.STARTED));
        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();
        assertThat(transport.capturedRequests().length, equalTo(1));
        long requestId = transport.capturedRequests()[0].requestId();
        transport.clear();
        DiscoveryNode node = clusterService.state().getNodes().getLocalNode();
        transport.handleLocalError(requestId, new ConnectTransportException(node, "test exception"));

        // wait until the timeout was triggered and we actually tried to send for the second time
        assertBusy(() -> assertThat(transport.capturedRequests().length, equalTo(1)));

        // let it fail the second time too
        requestId = transport.capturedRequests()[0].requestId();
        transport.handleLocalError(requestId, new ConnectTransportException(node, "test exception"));
        try {
            // result should return immediately
            assertTrue(listener.isDone());
            listener.get();
            fail("this should fail with a transport exception");
        } catch (ExecutionException t) {
            if (ExceptionsHelper.unwrap(t, ConnectTransportException.class) == null) {
                logger.info("expected ConnectTransportException  but got ", t);
                fail("expected and ConnectTransportException");
            }
        }
    }

    public void testUnresolvableRequestDoesNotHang() throws InterruptedException, ExecutionException, TimeoutException {
        final var action = new TestTransportUpdateAction() {
            @Override
            protected void resolveRequest(ProjectState state, UpdateRequest request) {
                throw new IllegalStateException("request cannot be resolved");
            }
        };
        UpdateRequest request = new UpdateRequest().index("test");
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", randomBoolean(), ShardRoutingState.STARTED));
        action.new AsyncSingleAction(request, listener).start();
        assertThat(transport.capturedRequests().length, equalTo(0));
        try {
            listener.get();
        } catch (Exception e) {
            if (ExceptionsHelper.unwrap(e, IllegalStateException.class) == null) {
                logger.info("expected IllegalStateException  but got ", e);
                fail("expected and IllegalStateException");
            }
        }
    }

    /**
     * A request that times out while the primary is being restored by a restore that reports shard restoring fails with
     * {@link ShardRestoringException} for the restore, rather than the generic {@link UnavailableShardsException}. The request never
     * reaches the transport because the primary is not active.
     */
    public void testTimeoutFailsWithShardRestoringExceptionWhenRestoreReportsShardRestoring() throws Exception {
        final String restoreUuid = randomUUID();
        UpdateRequest request = new UpdateRequest("test", "id").timeout(TimeValue.ZERO);
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, stateWithPrimaryBeingRestored("test", restoreUuid, true));

        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();

        // the timeout fires on another thread, so wait for the listener to be failed
        final ExecutionException e = expectThrows(ExecutionException.class, listener::get);
        final ShardRestoringException cause = (ShardRestoringException) ExceptionsHelper.unwrap(e, ShardRestoringException.class);
        assertNotNull("expected ShardRestoringException but got " + e, cause);
        assertThat(cause.recoveryId(), equalTo(restoreUuid));
        assertThat(cause.getMetadata("es.index"), equalTo(List.of("test")));
        assertThat(cause.status(), equalTo(RestStatus.FORBIDDEN));
        assertThat(transport.capturedRequests().length, equalTo(0));
    }

    /**
     * A restore that did not ask for shard restoring to be reported keeps the generic {@link UnavailableShardsException} on timeout.
     */
    public void testTimeoutFailsWithUnavailableShardsWhenRestoreDoesNotReportShardRestoring() throws Exception {
        UpdateRequest request = new UpdateRequest("test", "id").timeout(TimeValue.ZERO);
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, stateWithPrimaryBeingRestored("test", randomUUID(), false));

        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();

        final ExecutionException e = expectThrows(ExecutionException.class, listener::get);
        assertNotNull("expected UnavailableShardsException but got " + e, ExceptionsHelper.unwrap(e, UnavailableShardsException.class));
        assertNull("unexpected ShardRestoringException in " + e, ExceptionsHelper.unwrap(e, ShardRestoringException.class));
        assertThat(transport.capturedRequests().length, equalTo(0));
    }

    /**
     * Unlike the replication actions, an update does not fail fast: it keeps waiting for the primary until its timeout expires even if
     * the restore reports shard restoring, and only then reports {@link ShardRestoringException}.
     */
    public void testRequestWaitsForPrimaryBeingRestoredUntilTimeout() {
        UpdateRequest request = new UpdateRequest("test", "id").timeout(TimeValue.timeValueMinutes(1));
        request.shardId = new ShardId("test", "_na_", 0);
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, stateWithPrimaryBeingRestored("test", randomUUID(), true));

        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();

        assertFalse("a request for a primary being restored should keep waiting until its timeout", listener.isDone());
        assertThat(transport.capturedRequests().length, equalTo(0));
    }

    /**
     * A coordinating node that has not applied the restore yet still sees an active primary and sends the update. The node holding the
     * shard answers with a shard-level error, and if the coordinator never learns of the restore the request fails with that error
     * rather than with {@link ShardRestoringException}.
     */
    public void testCoordinatorThatNeverLearnsOfRestoreFailsWithShardLevelError() throws Exception {
        final ShardId shardId = new ShardId("test", "_na_", 0);
        UpdateRequest request = new UpdateRequest("test", "id").timeout(TimeValue.ZERO);
        request.shardId = shardId;
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", randomBoolean(), ShardRoutingState.STARTED));

        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();
        assertThat(transport.capturedRequests().length, equalTo(1));
        long requestId = transport.capturedRequests()[0].requestId();
        transport.clear();
        transport.handleRemoteError(requestId, shardRecoveringException(shardId));

        // the timeout fires and the last attempt runs against the same stale state, so the update is sent again
        assertBusy(() -> assertThat(transport.capturedRequests().length, equalTo(1)));
        transport.handleRemoteError(transport.capturedRequests()[0].requestId(), shardRecoveringException(shardId));

        final ExecutionException e = expectThrows(ExecutionException.class, listener::get);
        assertNotNull(
            "expected IllegalIndexShardStateException but got " + e,
            ExceptionsHelper.unwrap(e, IllegalIndexShardStateException.class)
        );
        assertNull("unexpected ShardRestoringException in " + e, ExceptionsHelper.unwrap(e, ShardRestoringException.class));
    }

    /**
     * A coordinating node that applies the restore while the update is in flight reports {@link ShardRestoringException} once the node
     * holding the shard answers with a shard-level error: the retry runs against the newer state, which shows the restore.
     */
    public void testCoordinatorThatLearnsOfRestoreWhileUpdateIsInFlightFailsWithShardRestoringException() throws Exception {
        final ShardId shardId = new ShardId("test", "_na_", 0);
        final String restoreUuid = randomUUID();
        UpdateRequest request = new UpdateRequest("test", "id").timeout(TimeValue.ZERO);
        request.shardId = shardId;
        PlainActionFuture<UpdateResponse> listener = new PlainActionFuture<>();
        setState(clusterService, ClusterStateCreationUtils.state(projectId, "test", randomBoolean(), ShardRoutingState.STARTED));

        new TestTransportUpdateAction().new AsyncSingleAction(request, listener).start();
        assertThat(transport.capturedRequests().length, equalTo(1));
        long requestId = transport.capturedRequests()[0].requestId();
        transport.clear();

        // the restore reaches the coordinator after the update was sent, but before the shard-level error comes back
        setState(clusterService, stateWithPrimaryBeingRestored("test", restoreUuid, true));
        transport.handleRemoteError(requestId, shardRecoveringException(shardId));

        final ExecutionException e = expectThrows(ExecutionException.class, listener::get);
        final ShardRestoringException cause = (ShardRestoringException) ExceptionsHelper.unwrap(e, ShardRestoringException.class);
        assertNotNull("expected ShardRestoringException but got " + e, cause);
        assertThat(cause.recoveryId(), equalTo(restoreUuid));
        assertThat(transport.capturedRequests().length, equalTo(0));
    }

    /**
     * When an update doesn't ask for {@code _source}, the source map should no longer be reachable while the nested bulk is held.
     */
    public void testUpdateWithoutSourceDoesNotRetainTheMap() throws Exception {
        final XContentType contentType = randomContentType();
        final SampleDocument document = new SampleDocument(contentType);
        final ReachabilityChecker reachabilityChecker = new ReachabilityChecker();
        final InFlightUpdate update = startUpdate(updateRequest(), () -> updatedResult(document, contentType, reachabilityChecker));

        final InFlightBulk bulk = update.awaitBulk();
        reachabilityChecker.ensureUnreachable();
        update.completeWithIndex(bulk);

        assertNull(update.awaitResponse().getGetResult());
    }

    /**
     * When an update asks for an unfiltered {@code _source: true}, the source map should no longer be reachable while the nested
     * bulk is held, and the response source should be the bytes the update sent to the bulk.
     */
    public void testUnfilteredSourceUpdateReturnsIndexedBytesWithoutRetainingTheMap() throws Exception {
        final XContentType contentType = randomContentType();
        final SampleDocument document = new SampleDocument(contentType);
        final ReachabilityChecker reachabilityChecker = new ReachabilityChecker();
        final UpdateRequest request = updateRequest().fetchSource(true);
        final InFlightUpdate update = startUpdate(request, () -> updatedResult(document, contentType, reachabilityChecker));

        final InFlightBulk bulk = update.awaitBulk();
        reachabilityChecker.ensureUnreachable();
        update.completeWithIndex(bulk);

        assertThat(update.awaitResponse().getGetResult().internalSourceRef(), equalTo(document.bytes()));
    }

    /**
     * When an update asks for a filtered {@code _source}, the source map should still be reachable while the nested bulk is held. The
     * response source should match the filter applied to the original document even though the bulk replaced the item's source before
     * completing. The map should no longer be reachable after the response is built.
     */
    public void testFilteredUpdateKeepsTheMapOnlyUntilTheResponseIsBuilt() throws Exception {
        final XContentType contentType = randomContentType();
        final SampleDocument document = new SampleDocument(contentType);
        final ReachabilityChecker reachabilityChecker = new ReachabilityChecker();
        final UpdateRequest request = filteredUpdateRequest(document);
        final InFlightUpdate update = startUpdate(request, () -> updatedResult(document, contentType, reachabilityChecker));

        final InFlightBulk bulk = update.awaitBulk();
        reachabilityChecker.checkReachable();
        final IndexRequest bulkItem = (IndexRequest) bulk.request().requests().get(0);
        bulkItem.source(sourceBytes(Map.of("rewritten_by_bulk", randomAlphaOfLength(8)), contentType), contentType);
        update.completeWithIndex(bulk);

        final Map<String, Object> expected = parse(expectedFilteredSource(request, document, contentType), contentType);
        assertThat("the filter should leave something to compare", expected.isEmpty(), equalTo(false));
        assertThat(parse(update.awaitResponse().getGetResult().internalSourceRef(), contentType), equalTo(expected));
        reachabilityChecker.ensureUnreachable();
    }

    /**
     * When a delete doesn't ask for {@code _source}, the source map should no longer be reachable while the nested bulk is held, and the
     * response should have no get result.
     */
    public void testDeleteWithoutSourceDoesNotRetainTheMap() throws Exception {
        final XContentType contentType = randomContentType();
        final SampleDocument document = new SampleDocument(contentType);
        final ReachabilityChecker reachabilityChecker = new ReachabilityChecker();
        final InFlightUpdate update = startUpdate(updateRequest(), () -> deletedResult(document, contentType, reachabilityChecker));

        final InFlightBulk bulk = update.awaitBulk();
        reachabilityChecker.ensureUnreachable();
        update.completeWithDelete(bulk);

        assertNull(update.awaitResponse().getGetResult());
    }

    /**
     * When a delete turns {@code _source} off but still carries includes or excludes, the source map should no longer be reachable
     * while the nested bulk is held, and the response should have no get result.
     */
    public void testDeleteWithSourceDisabledAndIncludesDoesNotRetainTheMap() throws Exception {
        final XContentType contentType = randomContentType();
        final SampleDocument document = new SampleDocument(contentType);
        final ReachabilityChecker reachabilityChecker = new ReachabilityChecker();
        final UpdateRequest request = filteredUpdateRequest(document).fetchSource(false);
        final InFlightUpdate update = startUpdate(request, () -> deletedResult(document, contentType, reachabilityChecker));

        final InFlightBulk bulk = update.awaitBulk();
        reachabilityChecker.ensureUnreachable();
        update.completeWithDelete(bulk);

        assertNull(update.awaitResponse().getGetResult());
    }

    /**
     * When a delete asks for an unfiltered {@code _source: true}, the source map should no longer be reachable while the nested bulk is
     * held, and the response should have a get result with no source.
     */
    public void testDeleteWithUnfilteredSourceDoesNotRetainTheMap() throws Exception {
        final XContentType contentType = randomContentType();
        final SampleDocument document = new SampleDocument(contentType);
        final ReachabilityChecker reachabilityChecker = new ReachabilityChecker();
        final InFlightUpdate update = startUpdate(
            updateRequest().fetchSource(true),
            () -> deletedResult(document, contentType, reachabilityChecker)
        );

        final InFlightBulk bulk = update.awaitBulk();
        reachabilityChecker.ensureUnreachable();
        update.completeWithDelete(bulk);

        final GetResult getResult = update.awaitResponse().getGetResult();
        assertNotNull(getResult);
        assertNull(getResult.internalSourceRef());
    }

    /**
     * When a delete asks for a filtered {@code _source}, the source map should still be reachable while the nested bulk is held.
     * The response source should match the filter applied to the original document, and the map should no longer be
     * reachable after the response is built.
     */
    public void testFilteredDeleteKeepsTheMapOnlyUntilTheResponseIsBuilt() throws Exception {
        final XContentType contentType = randomContentType();
        final SampleDocument document = new SampleDocument(contentType);
        final ReachabilityChecker reachabilityChecker = new ReachabilityChecker();
        final UpdateRequest request = filteredUpdateRequest(document);
        final InFlightUpdate update = startUpdate(request, () -> deletedResult(document, contentType, reachabilityChecker));

        final InFlightBulk bulk = update.awaitBulk();
        reachabilityChecker.checkReachable();
        update.completeWithDelete(bulk);

        final Map<String, Object> expected = parse(expectedFilteredSource(request, document, contentType), contentType);
        assertThat(parse(update.awaitResponse().getGetResult().internalSourceRef(), contentType), equalTo(expected));
        reachabilityChecker.ensureUnreachable();
    }

    private static IllegalIndexShardStateException shardRecoveringException(ShardId shardId) {
        return new IllegalIndexShardStateException(shardId, IndexShardState.RECOVERING, "operation only allowed when started");
    }

    /**
     * A cluster state in which the only shard's primary is initializing from a snapshot, with a matching started restore.
     */
    private ClusterState stateWithPrimaryBeingRestored(String index, String restoreUuid, boolean reportShardRestoring) {
        final ClusterState state = ClusterStateCreationUtils.state(projectId, index, randomBoolean(), ShardRoutingState.INITIALIZING);
        final ShardRouting initializing = state.routingTable(projectId).index(index).shard(0).primaryShard();
        final ShardId shardId = initializing.shardId();
        final Snapshot snapshot = new Snapshot(projectId, randomIdentifier(), new SnapshotId(randomIdentifier(), randomUUID()));
        final ShardRouting restoring = TestShardRouting.shardRoutingBuilder(
            shardId,
            initializing.currentNodeId(),
            true,
            ShardRoutingState.INITIALIZING
        )
            .withRecoverySource(
                new RecoverySource.SnapshotRecoverySource(
                    restoreUuid,
                    snapshot,
                    IndexVersion.current(),
                    new IndexId(index, shardId.getIndex().getUUID())
                )
            )
            .build();
        final RestoreInProgress restoreInProgress = new RestoreInProgress.Builder().add(
            new RestoreInProgress.Entry(
                restoreUuid,
                snapshot,
                RestoreInProgress.State.STARTED,
                false,
                List.of(index),
                Map.of(shardId, new RestoreInProgress.ShardRestoreStatus(initializing.currentNodeId())),
                reportShardRestoring
            )
        ).build();
        return ClusterState.builder(state)
            .putRoutingTable(
                projectId,
                RoutingTable.builder().add(IndexRoutingTable.builder(shardId.getIndex()).addShard(restoring)).build()
            )
            .putCustom(RestoreInProgress.TYPE, restoreInProgress)
            .build();
    }

    private static XContentType randomContentType() {
        return randomFrom(XContentType.JSON, XContentType.SMILE, XContentType.CBOR, XContentType.YAML);
    }

    /**
     * An update request as the coordinating step would send it to the shard-level handler. These tests call the handler directly, so
     * nothing has resolved the concrete index or picked the shard, and this sets both directly. The handler looks up the index service and
     * shard by the shard id, and names the response's get result after the concrete index.
     */
    private UpdateRequest updateRequest() {
        final UpdateRequest request = new UpdateRequest(shardId.getIndexName(), docId);
        request.shardId = shardId;
        request.concreteIndex(shardId.getIndexName());
        return request;
    }

    /**
     * An update request asking for a filtered {@code _source}, with includes, excludes or both picked at random from the document's
     * top-level fields. Any of the three is a filtered {@code _source} and none changes what the tests expect. The filter always leaves
     * at least one field, so the filtered source is never empty.
     */
    private UpdateRequest filteredUpdateRequest(SampleDocument document) {
        final boolean withIncludes = randomBoolean();
        final boolean withExcludes = withIncludes == false || randomBoolean();
        final String[] includes = withIncludes ? document.randomIncludes() : Strings.EMPTY_ARRAY;
        final String[] excludes = withExcludes ? document.randomExcludes(includes) : Strings.EMPTY_ARRAY;
        return updateRequest().fetchSource(includes, excludes);
    }

    private static BytesReference sourceBytes(Map<String, Object> source, XContentType contentType) throws IOException {
        try (XContentBuilder builder = XContentBuilder.builder(contentType.xContent())) {
            builder.map(source);
            return BytesReference.bytes(builder);
        }
    }

    private static Map<String, Object> parse(BytesReference source, XContentType contentType) {
        return XContentHelper.convertToMap(source, true, contentType).v2();
    }

    /**
     * The {@code _source} a filtered response should carry, which is {@code request}'s filter applied to the original document by the
     * same {@link UpdateHelper#extractGetResult} the action uses. It builds a new copy of the document, so the test never holds the map
     * the action is working on. Only the source is read from the result, so the seq no, primary term and version don't matter.
     */
    private BytesReference expectedFilteredSource(UpdateRequest request, SampleDocument document, XContentType contentType) {
        return UpdateHelper.extractGetResult(
            request,
            shardId.getIndexName(),
            MappingLookup.EMPTY,
            randomNonNegativeLong(),
            randomLongBetween(1, Long.MAX_VALUE),
            randomLongBetween(1, Long.MAX_VALUE),
            document.build(),
            contentType,
            null
        ).internalSourceRef();
    }

    /**
     * An update result like the one {@link UpdateHelper#prepare} returns, with its source map registered with {@code checker}. The map
     * is parsed fresh from the document, so the result is the only thing holding it and the checker can tell whether the action still
     * does. The index request carries the document's bytes, which are the copy the action uses once the write is done.
     */
    private UpdateHelper.Result updatedResult(SampleDocument document, XContentType contentType, ReachabilityChecker checker) {
        final IndexRequest indexRequest = new IndexRequest(shardId.getIndexName()).id(docId).source(document.bytes(), contentType);
        return new UpdateHelper.Result(indexRequest, DocWriteResponse.Result.UPDATED, checker.register(document.build()), contentType);
    }

    /**
     * A delete result registered with {@code checker} the same way as {@link #updatedResult}. A delete request carries no source, so
     * here the map is the only copy of the document.
     */
    private UpdateHelper.Result deletedResult(SampleDocument document, XContentType contentType, ReachabilityChecker checker) {
        final DeleteRequest deleteRequest = new DeleteRequest(shardId.getIndexName()).id(docId);
        return new UpdateHelper.Result(deleteRequest, DocWriteResponse.Result.DELETED, checker.register(document.build()), contentType);
    }

    /**
     * Drives the shard-level handler of a real {@link TransportUpdateAction} on a write thread. {@code UpdateHelper.prepare} hands out a
     * fresh result from the factory on every call, so the test itself never holds the source map.
     */
    private InFlightUpdate startUpdate(UpdateRequest request, Supplier<UpdateHelper.Result> resultFactory) throws Exception {
        final InFlightUpdate inFlight = new InFlightUpdate();

        // The real UpdateHelper needs a live shard and engine to look the document up, so it's stubbed to return the scenario's result.
        // The result is built per call because a fixed return value would keep the map reachable from the stub.
        final UpdateHelper updateHelper = mock(UpdateHelper.class, withSettings().stubOnly());
        when(updateHelper.prepare(any(), any(), any(), any(), any())).thenAnswer(invocation -> resultFactory.get());

        // A real IndexShard, IndexService and MapperService need a started node, so they're mocks that expose only the calls
        // TransportUpdateAction makes. The settings, metadata and mapping lookup they return are real.
        final IndexMetadata indexMetadata = IndexMetadata.builder(shardId.getIndexName())
            .settings(indexSettings(IndexVersion.current(), 1, 0))
            .build();
        final MapperService mapperService = mock(MapperService.class, withSettings().stubOnly());
        when(mapperService.mappingLookup()).thenReturn(MappingLookup.EMPTY);
        final IndexShard indexShard = mock(IndexShard.class, withSettings().stubOnly());
        when(indexShard.mapperService()).thenReturn(mapperService);
        doAnswer(invocation -> {
            invocation.<ActionListener<Void>>getArgument(0).onResponse(null);
            return null;
        }).when(indexShard).ensureMutable(any(), anyBoolean(), any());
        final IndexService indexService = mock(IndexService.class, withSettings().stubOnly());
        when(indexService.getShard(shardId.getId())).thenReturn(indexShard);
        when(indexService.getIndexSettings()).thenReturn(new IndexSettings(indexMetadata, Settings.EMPTY));
        when(indexService.getMetadata()).thenReturn(indexMetadata);
        final IndicesService indicesService = mock(IndicesService.class, withSettings().stubOnly());
        when(indicesService.indexServiceSafe(shardId.getIndex())).thenReturn(indexService);

        // The nested bulk is where the update is "in flight", so the client holds its listener until the test completes it. This is a
        // NodeClient subclass because a Mockito mock keeps the arguments of its last call, which would keep the listener, and the source
        // map it can reach, alive for the whole test.
        final NodeClient client = new NodeClient(Settings.EMPTY, THREAD_POOL, projectResolver) {
            @Override
            public void bulk(BulkRequest request, ActionListener<BulkResponse> listener) {
                inFlight.bulkStarted.onResponse(new InFlightBulk(request, listener));
            }
        };

        final MyResolver resolver = new MyResolver();
        final TransportUpdateAction action = new TransportUpdateAction(
            THREAD_POOL,
            clusterService,
            projectResolver,
            transportService,
            updateHelper,
            new ActionFilters(new HashSet<>()),
            resolver,
            indicesService,
            new AutoCreateIndex(
                Settings.EMPTY,
                new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS),
                resolver,
                EmptySystemIndices.INSTANCE
            ),
            client
        );

        @SuppressWarnings("unchecked")
        final RequestHandlerRegistry<UpdateRequest> shardHandler = (RequestHandlerRegistry<UpdateRequest>) transportService
            .getRequestHandler(action.shardActionName);
        // A failure before the bulk starts would otherwise only show up as a timeout in awaitBulk. Completing a PlainActionFuture twice is
        // ignored, so a failure after the bulk has started leaves bulkStarted as it was.
        // Like the transport layer, the message is processed in a fresh thread context: registering the task makes it the one of the
        // context, which would otherwise remain in the context of the test thread and fail the creation of the next test's MasterService.
        try (var ignored = THREAD_POOL.getThreadContext().stashContext()) {
            shardHandler.processMessageReceived(request, new TestTransportChannel(ActionListener.wrap(inFlight.response::onResponse, e -> {
                inFlight.bulkStarted.onFailure(e);
                inFlight.response.onFailure(e);
            })));
        }
        return inFlight;
    }

    /**
     * Tracks an update that {@link #startUpdate} started, from when it hands its nested bulk to the client until it responds or fails.
     * A test checks what TransportUpdateAction keeps reachable while the bulk is held, then answers the bulk and checks the update's
     * response.
     */
    private final class InFlightUpdate {
        private final PlainActionFuture<InFlightBulk> bulkStarted = new PlainActionFuture<>();
        private final PlainActionFuture<TransportResponse> response = new PlainActionFuture<>();
        // The bulk's reply carries these, so awaitResponse can check the update response passes them on.
        private final long seqNo = randomNonNegativeLong();
        private final long primaryTerm = randomLongBetween(1, Long.MAX_VALUE);
        private final long version = randomLongBetween(1, Long.MAX_VALUE);

        InFlightBulk awaitBulk() {
            return safeGet(bulkStarted);
        }

        void completeWithIndex(InFlightBulk bulk) {
            complete(bulk, DocWriteRequest.OpType.INDEX, new IndexResponse(shardId, docId, seqNo, primaryTerm, version, randomBoolean()));
        }

        void completeWithDelete(InFlightBulk bulk) {
            complete(bulk, DocWriteRequest.OpType.DELETE, new DeleteResponse(shardId, docId, seqNo, primaryTerm, version, randomBoolean()));
        }

        private void complete(InFlightBulk bulk, DocWriteRequest.OpType opType, DocWriteResponse itemResponse) {
            bulk.takeListener()
                .onResponse(new BulkResponse(new BulkItemResponse[] { BulkItemResponse.success(0, opType, itemResponse) }, 0));
        }

        /** The update response, after checking that it and its get result, if any, carry what the bulk returned. */
        UpdateResponse awaitResponse() {
            final UpdateResponse updateResponse = (UpdateResponse) safeGet(response);
            assertThat(updateResponse.getShardId(), equalTo(shardId));
            assertThat(updateResponse.getId(), equalTo(docId));
            assertThat(updateResponse.getSeqNo(), equalTo(seqNo));
            assertThat(updateResponse.getPrimaryTerm(), equalTo(primaryTerm));
            assertThat(updateResponse.getVersion(), equalTo(version));
            final GetResult getResult = updateResponse.getGetResult();
            if (getResult != null) {
                assertThat(getResult.getIndex(), equalTo(shardId.getIndexName()));
                assertThat(getResult.getId(), equalTo(docId));
                assertThat(getResult.getSeqNo(), equalTo(seqNo));
                assertThat(getResult.getPrimaryTerm(), equalTo(primaryTerm));
                assertThat(getResult.getVersion(), equalTo(version));
            }
            return updateResponse;
        }
    }

    /**
     * The bulk request and listener that an update handed to the client, which the test holds to keep the update in flight. The listener
     * is TransportUpdateAction's own callback, so while the test holds it the reachability checks see whatever that callback can reach
     * (including the source map, if the action captured it).
     */
    private static final class InFlightBulk {
        private final BulkRequest request;
        private ActionListener<BulkResponse> listener;

        InFlightBulk(BulkRequest request, ActionListener<BulkResponse> listener) {
            this.request = request;
            this.listener = listener;
        }

        BulkRequest request() {
            return request;
        }

        /**
         * Hands over the listener and drops this holder's reference to it, so completing the bulk doesn't leave the listener (and the map
         * it could reach) alive for the rest of the test. A second call returns null.
         */
        ActionListener<BulkResponse> takeListener() {
            final ActionListener<BulkResponse> taken = listener;
            listener = null;
            return taken;
        }
    }

    /**
     * A random document with at least two top-level fields. {@link #build()} parses the bytes again to make a new, equal map each time,
     * so a test can keep a copy without holding the one under test.
     */
    private static final class SampleDocument {
        private final XContentType contentType;
        private final BytesReference bytes;
        private final List<String> topLevelFields;

        SampleDocument(XContentType contentType) {
            this.contentType = contentType;
            this.bytes = RandomObjects.randomSource(random(), contentType, 2);
            this.topLevelFields = List.copyOf(build().keySet());
        }

        Map<String, Object> build() {
            return parse(bytes, contentType);
        }

        BytesReference bytes() {
            return bytes;
        }

        String[] randomIncludes() {
            return randomNonEmptySubsetOf(topLevelFields).toArray(String[]::new);
        }

        /**
         * One field to exclude, chosen so the filter always leaves something and, where it can, so the exclude removes a field. With two or
         * more includes it takes one of them, leaving the rest. Otherwise it takes a field that isn't included, because excluding the only
         * include would leave nothing.
         */
        String[] randomExcludes(String[] includes) {
            final List<String> included = Arrays.asList(includes);
            final List<String> candidates = included.size() > 1
                ? included
                : topLevelFields.stream().filter(field -> included.contains(field) == false).toList();
            return candidates.isEmpty() ? Strings.EMPTY_ARRAY : new String[] { randomFrom(candidates) };
        }
    }
}
