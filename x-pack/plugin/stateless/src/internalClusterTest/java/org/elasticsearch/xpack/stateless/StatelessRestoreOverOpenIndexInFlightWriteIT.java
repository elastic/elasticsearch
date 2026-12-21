/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.apache.lucene.tests.util.LuceneTestCase.AwaitsFix;
import org.elasticsearch.ExceptionsHelper;
import org.elasticsearch.action.ActionFuture;
import org.elasticsearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.elasticsearch.action.admin.cluster.snapshots.restore.TransportRestoreSnapshotAction;
import org.elasticsearch.action.bulk.BulkItemResponse;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.delete.DeleteRequestBuilder;
import org.elasticsearch.action.get.GetResponse;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.RestoreInProgress;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.routing.RecoverySource;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.rest.RestStatus;
import org.elasticsearch.snapshots.RestoreService;
import org.elasticsearch.snapshots.ShardRestoringException;
import org.elasticsearch.snapshots.SnapshotState;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.junit.Before;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.hamcrest.Matchers.equalTo;

/**
 * Tests what happens to a write that is in flight when a snapshot is restored over the open index it writes to.
 * <p>
 * The restore closes the shard, which fails the pending write with an exception that the write path treats as "shard not available"
 * and retries. The restored index keeps the UUID of the index it replaces, so the retry resolves to the restored shard. Unless the
 * retry is rejected, it is applied to the restored data once the restored primary has started.
 * <p>
 * In each test the write is a bulk request that deletes snapshotted documents, and the uploads of the index node are held back. That
 * keeps the write pending on its translog upload when the restore starts, and keeps the restore in flight, because a restored primary
 * only starts once its commit is uploaded.
 */
public class StatelessRestoreOverOpenIndexInFlightWriteIT extends AbstractStatelessPluginIntegTestCase {

    private static final String REPOSITORY = "test-repo";
    private static final String SNAPSHOT = "test-snap";
    private static final TimeValue TIMEOUT = TimeValue.timeValueSeconds(30);

    // Replaced by StatelessMockRepositoryPlugin, which registers the same repository type and lets a test intercept uploads.
    @Override
    protected boolean addMockFsRepository() {
        return false;
    }

    @Override
    protected Collection<Class<? extends Plugin>> nodePlugins() {
        return CollectionUtils.appendToCopy(super.nodePlugins(), StatelessMockRepositoryPlugin.class);
    }

    @Before
    public void init() {
        startMasterOnlyNode();
    }

    /**
     * A restore that reports its shards (see {@link RestoreInProgress.Entry#reportShardRestoring()}) fails the in-flight write with
     * {@link ShardRestoringException} while the restore is still in flight, and the restored index keeps every document of the snapshot.
     */
    public void testInFlightWriteFailsWithShardRestoring() throws Exception {
        final String indexNode = startIndexNode(indexNodeSettings());
        startSearchNode();
        final String indexName = randomIdentifier();
        final List<String> snapshottedIds = createIndexAndSnapshot(indexName);
        final List<String> deletedIds = randomSubsetOf(randomIntBetween(1, snapshottedIds.size()), snapshottedIds);
        final BulkRequestBuilder inFlightWrite = bulkDelete(indexName, deletedIds);

        final HeldUploads heldUploads = new HeldUploads();
        setNodeRepositoryStrategy(indexNode, heldUploads);
        final String restoreUuid = UUIDs.randomBase64UUID();
        final BulkResponse bulkResponse;
        try {
            final ActionFuture<BulkResponse> inFlightWriteFuture = inFlightWrite.execute();
            safeAwait(heldUploads.translogUploadHeld);

            final PlainActionFuture<RestoreService.RestoreCompletionResponse> restoreStarted = new PlainActionFuture<>();
            internalCluster().getCurrentMasterNodeInstance(RestoreService.class)
                .restoreSnapshot(
                    ProjectId.DEFAULT,
                    new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT, REPOSITORY, SNAPSHOT).indices(indexName)
                        .restoreOverExisting(true)
                        .waitForCompletion(false),
                    restoreUuid,
                    /* reportShardRestoring = */ true,
                    restoreStarted,
                    (state, builder) -> {}
                );
            safeGet(restoreStarted);
            awaitPrimaryRestoring(indexName);

            // The write is failed while the restore is still in flight.
            bulkResponse = safeGet(inFlightWriteFuture);
            assertFalse(RestoreInProgress.get(clusterService().state()).isEmpty());
        } finally {
            heldUploads.release.countDown();
        }

        awaitClusterState(state -> RestoreInProgress.get(state).isEmpty());
        ensureGreen(indexName);
        setNodeRepositoryStrategy(indexNode, StatelessMockRepositoryStrategy.DEFAULT);

        for (BulkItemResponse item : bulkResponse.getItems()) {
            assertTrue(item.getId(), item.isFailed());
            assertThat(item.getFailure().getStatus(), equalTo(RestStatus.FORBIDDEN));
            final var restoring = ExceptionsHelper.unwrapCausesAndSuppressed(
                item.getFailure().getCause(),
                t -> t instanceof ShardRestoringException
            );
            assertTrue("no ShardRestoringException in the causes of " + item.getFailure().getCause(), restoring.isPresent());
            assertThat(((ShardRestoringException) restoring.get()).recoveryId(), equalTo(restoreUuid));
        }
        assertRestoredIndexHoldsTheSnapshot(indexName, snapshottedIds, deletedIds);
    }

    /**
     * A restore over an open index that is started through the restore snapshot API does not report its shards, and has no way to ask
     * for it. The in-flight write must still not be applied to the restored index.
     * <p>
     * Today the retried write waits for the restored primary and is applied to it: the documents that the restore brought back are
     * deleted again, and the client is told that its request succeeded.
     */
    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/169241")
    public void testInFlightWriteIsNotAppliedWhenRestoringThroughTheRestoreSnapshotApi() throws Exception {
        final String indexNode = startIndexNode(indexNodeSettings());
        startSearchNode();
        final String indexName = randomIdentifier();
        final List<String> snapshottedIds = createIndexAndSnapshot(indexName);
        final List<String> deletedIds = randomSubsetOf(randomIntBetween(1, snapshottedIds.size()), snapshottedIds);
        final BulkRequestBuilder inFlightWrite = bulkDelete(indexName, deletedIds);

        final HeldUploads heldUploads = new HeldUploads();
        setNodeRepositoryStrategy(indexNode, heldUploads);
        final ActionFuture<BulkResponse> inFlightWriteFuture;
        final ActionFuture<RestoreSnapshotResponse> restoreFuture;
        try {
            inFlightWriteFuture = inFlightWrite.execute();
            safeAwait(heldUploads.translogUploadHeld);

            restoreFuture = client().execute(
                TransportRestoreSnapshotAction.TYPE,
                new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT, REPOSITORY, SNAPSHOT).indices(indexName)
                    .restoreOverExisting(true)
                    .waitForCompletion(true)
            );
            awaitPrimaryRestoring(indexName);
        } finally {
            heldUploads.release.countDown();
        }

        final RestoreSnapshotResponse restoreResponse = restoreFuture.actionGet(TIMEOUT);
        assertThat(restoreResponse.getRestoreInfo().successfulShards(), equalTo(1));
        assertThat(restoreResponse.getRestoreInfo().failedShards(), equalTo(0));
        ensureGreen(indexName);
        setNodeRepositoryStrategy(indexNode, StatelessMockRepositoryStrategy.DEFAULT);

        for (BulkItemResponse item : inFlightWriteFuture.actionGet(TIMEOUT).getItems()) {
            assertTrue(
                "a write that was in flight when the index was restored over was applied to the restored index: " + item.getId(),
                item.isFailed()
            );
        }
        assertRestoredIndexHoldsTheSnapshot(indexName, snapshottedIds, deletedIds);
    }

    /**
     * The mock object store, so that a test can intercept the uploads of the node.
     */
    private Settings indexNodeSettings() {
        return Settings.builder()
            .put(disableIndexingDiskAndMemoryControllersNodeSettings())
            .put(ObjectStoreService.TYPE_SETTING.getKey(), ObjectStoreService.ObjectStoreType.MOCK)
            .build();
    }

    /**
     * Creates an index with one shard, indexes and flushes documents into it, and snapshots it.
     *
     * @return the ids of the documents in the snapshot
     */
    private List<String> createIndexAndSnapshot(String indexName) {
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);

        final List<String> snapshottedIds = IntStream.range(0, randomIntBetween(10, 100)).mapToObj(i -> "snapshotted-" + i).toList();
        final var remainingIds = snapshottedIds.iterator();
        indexDocs(indexName, snapshottedIds.size(), remainingIds::next);
        flush(indexName);

        createRepository(logger, REPOSITORY, "fs");
        final CreateSnapshotResponse response = clusterAdmin().prepareCreateSnapshot(TEST_REQUEST_TIMEOUT, REPOSITORY, SNAPSHOT)
            .setIndices(indexName)
            .setWaitForCompletion(true)
            .get();
        assertThat(response.getSnapshotInfo().state(), equalTo(SnapshotState.SUCCESS));
        return snapshottedIds;
    }

    /**
     * A bulk request that deletes the given documents. The deletes are sometimes conditional on the sequence number and primary term
     * of the document, as those of a delete-by-query are. Restored documents keep the ones they had in the snapshot, so such a condition
     * still holds for them after the restore.
     */
    private BulkRequestBuilder bulkDelete(String indexName, List<String> ids) {
        final boolean conditional = randomBoolean();
        final BulkRequestBuilder bulk = client().prepareBulk();
        for (String id : ids) {
            final DeleteRequestBuilder delete = client().prepareDelete(indexName, id);
            if (conditional) {
                final GetResponse get = client().prepareGet(indexName, id).get();
                delete.setIfSeqNo(get.getSeqNo()).setIfPrimaryTerm(get.getPrimaryTerm());
            }
            bulk.add(delete);
        }
        return bulk;
    }

    /**
     * Waits until the primary is being restored from the snapshot, which means that the shard it replaces has been closed.
     */
    private void awaitPrimaryRestoring(String indexName) {
        awaitClusterState(state -> {
            final ShardRouting primary = state.routingTable().index(indexName).shard(0).primaryShard();
            return primary.state() == ShardRoutingState.INITIALIZING && primary.recoverySource().getType() == RecoverySource.Type.SNAPSHOT;
        });
    }

    /**
     * Asserts that the index holds every document of the snapshot, including those that the in-flight write tried to delete.
     */
    private void assertRestoredIndexHoldsTheSnapshot(String indexName, List<String> snapshottedIds, List<String> deletedIds) {
        refresh(indexName);
        assertHitCount(
            prepareSearch(indexName).setSize(0).setQuery(QueryBuilders.idsQuery().addIds(deletedIds.toArray(Strings.EMPTY_ARRAY))),
            deletedIds.size()
        );
        assertHitCount(prepareSearch(indexName).setSize(0).setQuery(QueryBuilders.matchAllQuery()), snapshottedIds.size());
    }

    /**
     * Holds back every upload to the object store of the node it is set on until {@link #release} is counted down.
     */
    private static class HeldUploads extends StatelessMockRepositoryStrategy {

        /** Counted down when the upload of a translog file is first held back. */
        final CountDownLatch translogUploadHeld = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);

        private void hold(OperationPurpose purpose) {
            if (purpose == OperationPurpose.TRANSLOG) {
                translogUploadHeld.countDown();
            }
            safeAwait(release, TIMEOUT);
        }

        @Override
        public void blobContainerWriteBlob(
            CheckedRunnable<IOException> originalRunnable,
            OperationPurpose purpose,
            String blobName,
            BytesReference bytes,
            boolean failIfAlreadyExists
        ) throws IOException {
            hold(purpose);
            originalRunnable.run();
        }

        @Override
        public void blobContainerWriteBlob(
            CheckedRunnable<IOException> originalRunnable,
            OperationPurpose purpose,
            String blobName,
            InputStream inputStream,
            long blobSize,
            boolean failIfAlreadyExists
        ) throws IOException {
            hold(purpose);
            originalRunnable.run();
        }

        @Override
        public void blobContainerWriteBlobAtomic(
            CheckedRunnable<IOException> originalRunnable,
            OperationPurpose purpose,
            String blobName,
            long blobSize,
            BlobContainer.BlobMultiPartInputStreamProvider provider,
            boolean failIfAlreadyExists,
            Executor executor
        ) throws IOException {
            hold(purpose);
            originalRunnable.run();
        }

        @Override
        public void blobContainerWriteBlobAtomic(
            CheckedRunnable<IOException> originalRunnable,
            OperationPurpose purpose,
            String blobName,
            InputStream inputStream,
            long blobSize,
            boolean failIfAlreadyExists
        ) throws IOException {
            hold(purpose);
            originalRunnable.run();
        }

        @Override
        public void blobContainerWriteMetadataBlob(
            CheckedRunnable<IOException> original,
            OperationPurpose purpose,
            String blobName,
            boolean failIfAlreadyExists,
            boolean atomic,
            CheckedConsumer<OutputStream, IOException> writer
        ) throws IOException {
            hold(purpose);
            original.run();
        }
    }
}
