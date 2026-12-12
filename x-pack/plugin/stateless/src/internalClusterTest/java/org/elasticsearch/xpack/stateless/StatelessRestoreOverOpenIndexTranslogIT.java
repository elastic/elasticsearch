/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless;

import org.apache.lucene.tests.util.LuceneTestCase.AwaitsFix;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotRequest;
import org.elasticsearch.action.admin.cluster.snapshots.restore.RestoreSnapshotResponse;
import org.elasticsearch.action.admin.cluster.snapshots.restore.TransportRestoreSnapshotAction;
import org.elasticsearch.action.admin.indices.recovery.ShardRecoveryInfo;
import org.elasticsearch.action.bulk.BulkRequestBuilder;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.lucene.uid.Versions;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.util.CollectionUtils;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.VersionType;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.query.QueryBuilders;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.indices.recovery.RecoveryState;
import org.elasticsearch.plugins.Plugin;
import org.elasticsearch.snapshots.SnapshotState;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.translog.TranslogReplicator;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.junit.Before;

import java.io.IOException;
import java.util.Collection;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertHitCount;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertNoFailures;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.not;

/**
 * Tests that a snapshot restored over an open index is not changed by translog operations of the shard that the restore replaced.
 * <p>
 * A restore over an open index closes the shard without flushing it, and the restored shard keeps its shard id. Translog files that
 * hold operations of the replaced shard stay in the object store, and those operations have sequence numbers above the checkpoint of
 * the snapshot. A recovery of the restored shard that read them would apply them on top of the restored data.
 */
public class StatelessRestoreOverOpenIndexTranslogIT extends AbstractStatelessPluginIntegTestCase {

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
     * How the primary of a restored index is made to recover in
     * {@link #restoreOverOpenIndexWithUnflushedOperationsThenRecover}. Each one reads the translog of the node that held the shard during
     * the restore in a different way.
     */
    private enum RecoveryTrigger {
        /** The primary is failed and recovers again on the node it was on. */
        FAIL_SHARD,
        /** The index node is restarted, so the primary recovers on the same node under a new ephemeral id. */
        RESTART_NODE,
        /** The index node is stopped, so the primary recovers on a second index node. */
        REPLACE_NODE
    }

    public void testRecoveryDoesNotReplayUnflushedOperationsAfterShardFailure() throws Exception {
        restoreOverOpenIndexWithUnflushedOperationsThenRecover(RecoveryTrigger.FAIL_SHARD);
    }

    public void testRecoveryDoesNotReplayUnflushedOperationsAfterNodeRestart() throws Exception {
        restoreOverOpenIndexWithUnflushedOperationsThenRecover(RecoveryTrigger.RESTART_NODE);
    }

    public void testRecoveryDoesNotReplayUnflushedOperationsAfterNodeReplacement() throws Exception {
        restoreOverOpenIndexWithUnflushedOperationsThenRecover(RecoveryTrigger.REPLACE_NODE);
    }

    /**
     * Restores a snapshot over an open index that has operations which were never flushed, then makes the restored primary recover, and
     * verifies that the recovery does not replay those operations onto the restored data: documents that the restore brought back are
     * not deleted again, and documents that the restore removed do not reappear.
     *
     * @param recoveryTrigger how the restored primary is made to recover
     */
    private void restoreOverOpenIndexWithUnflushedOperationsThenRecover(RecoveryTrigger recoveryTrigger) throws Exception {
        final String indexNode = startIndexNode(indexNodeSettings());
        startSearchNode();
        final String indexName = randomIdentifier();
        final List<String> snapshottedIds = createIndexAndSnapshot(indexName);

        // Operations after the snapshot that are never flushed: delete some of the snapshotted documents and index some new ones.
        final List<String> deletedIds = randomSubsetOf(randomIntBetween(1, snapshottedIds.size()), snapshottedIds);
        final List<String> discardedIds = IntStream.range(0, randomIntBetween(1, 50)).mapToObj(i -> "discarded-" + i).toList();
        final BulkRequestBuilder unflushedOperations = client().prepareBulk();
        deletedIds.forEach(id -> unflushedOperations.add(client().prepareDelete(indexName, id)));
        assertNoFailures(unflushedOperations.get());
        indexDocsWithIds(indexName, discardedIds);

        // The shard has operations that are in no commit: its last commit stops short of the last operation it has processed.
        final IndexShard primaryBeforeRestore = findIndexShard(indexName);
        final long committedLocalCheckpoint = Long.parseLong(
            primaryBeforeRestore.store().readLastCommittedSegmentsInfo().getUserData().get(SequenceNumbers.LOCAL_CHECKPOINT_KEY)
        );
        assertThat(
            "the operations after the snapshot must not have been flushed",
            primaryBeforeRestore.seqNoStats().getMaxSeqNo(),
            greaterThan(committedLocalCheckpoint)
        );
        // The translog files of the node that have not been deleted, which include those that hold the operations above.
        final Set<String> activeTranslogFiles = getTranslogReplicator(indexNode).getActiveTranslogFiles()
            .stream()
            .map(TranslogReplicator.BlobTranslogFile::blobName)
            .collect(Collectors.toSet());
        assertThat(activeTranslogFiles, not(empty()));

        restoreOverOpenIndex(indexName);

        final Set<String> translogFilesAfterRestore = getObjectStoreService(indexNode).getTranslogBlobContainer()
            .listBlobs(operationPurpose)
            .keySet();
        logger.info(
            "--> [{}] of the [{}] translog files that were active before the restore are still in the object store after it",
            activeTranslogFiles.stream().filter(translogFilesAfterRestore::contains).count(),
            activeTranslogFiles.size()
        );

        // Sometimes commit the restored shard before it recovers, so that the recovery starts from a commit made after the restore and
        // not from the commit that the restore itself uploaded.
        if (randomBoolean()) {
            refresh(indexName);
            assertRestoredDocs(indexName, snapshottedIds, deletedIds, discardedIds, List.of());
        }

        // Sometimes index into the restored shard without flushing, so that the recovery does have operations to replay. They are in the
        // same translog directory as the files left behind, and reuse the sequence numbers of the operations in those files.
        final List<String> idsAfterRestore = randomBoolean()
            ? IntStream.range(0, randomIntBetween(1, 50)).mapToObj(i -> "after-restore-" + i).toList()
            : List.of();
        if (idsAfterRestore.isEmpty() == false) {
            indexDocsWithIds(indexName, idsAfterRestore);
        }

        logger.info("--> making the restored primary recover by [{}]", recoveryTrigger);
        final ShardRouting primaryBeforeRecovery = primaryShardRouting(indexName);
        switch (recoveryTrigger) {
            case FAIL_SHARD -> findIndexShard(indexName).failShard("recover the restored primary", new Exception("boom"));
            case RESTART_NODE -> internalCluster().restartNode(indexNode);
            case REPLACE_NODE -> {
                startIndexNode(indexNodeSettings());
                internalCluster().stopNode(indexNode);
            }
        }
        awaitPrimaryRecovered(indexName, primaryBeforeRecovery);

        assertThat(
            "the recovery must replay only the operations indexed after the restore",
            primaryRecoveryState(indexName).getTranslog().recoveredOperations(),
            equalTo(idsAfterRestore.size())
        );
        refresh(indexName);
        assertRestoredDocs(indexName, snapshottedIds, deletedIds, discardedIds, idsAfterRestore);
    }

    /**
     * Restores a snapshot over an open index while a translog file that holds operations of the shard being replaced is still being
     * uploaded, lets that upload finish after the restore, then makes the restored primary recover, and verifies that the recovery does
     * not replay the operations in that file.
     * <p>
     * The restore points the restored shard at the translog file after the last one the node had <em>uploaded</em> when the files were
     * restored. A file whose upload was in flight at that moment has a higher number, so the start file does not exclude it.
     * <p>
     * The operations are applied to the primary directly, not through a bulk request, because a bulk request whose translog sync fails
     * when the shard closes may be retried against the restored shard, where the operations would rightly be applied.
     */
    @AwaitsFix(bugUrl = "https://github.com/elastic/elasticsearch/issues/169133")
    public void testRecoveryDoesNotReplayTranslogFileUploadedAfterRestore() throws Exception {
        final String indexNode = startIndexNode(indexNodeSettings());
        startSearchNode();
        final String indexName = randomIdentifier();
        final List<String> snapshottedIds = createIndexAndSnapshot(indexName);

        // Block the upload of the next translog file of the index node, including any further attempt to upload the same file.
        final CountDownLatch uploadBlocked = new CountDownLatch(1);
        final CountDownLatch releaseUpload = new CountDownLatch(1);
        final AtomicReference<String> blockedTranslogFile = new AtomicReference<>();
        setNodeRepositoryStrategy(indexNode, new StatelessMockRepositoryStrategy() {
            @Override
            public void blobContainerWriteBlob(
                CheckedRunnable<IOException> originalRunnable,
                OperationPurpose purpose,
                String blobName,
                BytesReference bytes,
                boolean failIfAlreadyExists
            ) throws IOException {
                if (purpose == OperationPurpose.TRANSLOG
                    && (blockedTranslogFile.compareAndSet(null, blobName) || blobName.equals(blockedTranslogFile.get()))) {
                    uploadBlocked.countDown();
                    safeAwait(releaseUpload, TIMEOUT);
                }
                originalRunnable.run();
            }
        });

        final List<String> deletedIds = randomSubsetOf(randomIntBetween(1, snapshottedIds.size()), snapshottedIds);
        final String startFileOfRestoredShard;
        try {
            final IndexShard primary = findIndexShard(indexName);
            final PlainActionFuture<Releasable> permit = new PlainActionFuture<>();
            primary.acquirePrimaryOperationPermit(permit, EsExecutors.DIRECT_EXECUTOR_SERVICE);
            try (Releasable ignored = safeGet(permit)) {
                for (String id : deletedIds) {
                    final Engine.DeleteResult result = primary.applyDeleteOperationOnPrimary(
                        Versions.MATCH_ANY,
                        id,
                        VersionType.INTERNAL,
                        SequenceNumbers.UNASSIGNED_SEQ_NO,
                        SequenceNumbers.UNASSIGNED_PRIMARY_TERM
                    );
                    assertThat(result.getResultType(), equalTo(Engine.Result.Type.SUCCESS));
                }
            }
            // Ask for the operations to be uploaded, as a write request would, without waiting for the upload.
            getTranslogReplicator(indexNode).syncAll(primary.shardId(), ActionListener.noop());
            safeAwait(uploadBlocked);

            restoreOverOpenIndex(indexName);
            assertThat("the restore must complete while the upload is still blocked", releaseUpload.getCount(), equalTo(1L));

            startFileOfRestoredShard = findIndexShard(indexName).store()
                .readLastCommittedSegmentsInfo()
                .getUserData()
                .get(StatelessCompoundCommit.TRANSLOG_RECOVERY_START_FILE);
        } finally {
            releaseUpload.countDown();
        }

        final String lateTranslogFile = blockedTranslogFile.get();
        assertBusy(
            () -> assertTrue(
                getObjectStoreService(indexNode).getTranslogBlobContainer().listBlobs(operationPurpose).containsKey(lateTranslogFile)
            )
        );
        setNodeRepositoryStrategy(indexNode, StatelessMockRepositoryStrategy.DEFAULT);
        // Not asserted: whether the start file excludes the late file is what a fix for this is expected to change.
        logger.info(
            "--> translog file [{}] was uploaded after the restore, the restored shard recovers from translog file [{}]",
            lateTranslogFile,
            startFileOfRestoredShard
        );

        final ShardRouting primaryBeforeRecovery = primaryShardRouting(indexName);
        findIndexShard(indexName).failShard("recover the restored primary", new Exception("boom"));
        awaitPrimaryRecovered(indexName, primaryBeforeRecovery);

        // The restored index must still hold every document of the snapshot, including those deleted before the restore.
        refresh(indexName);
        assertRestoredDocs(indexName, snapshottedIds, deletedIds, List.of(), List.of());
        assertThat(
            "the recovery must not replay the operations of the shard that the restore replaced",
            primaryRecoveryState(indexName).getTranslog().recoveredOperations(),
            equalTo(0)
        );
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
        // No scheduled refreshes: a refresh of an indexing shard commits, which would release the translog files of later operations.
        createIndex(indexName, indexSettings(1, 1).put(IndexSettings.INDEX_REFRESH_INTERVAL_SETTING.getKey(), TimeValue.MINUS_ONE).build());
        ensureGreen(indexName);

        final List<String> snapshottedIds = IntStream.range(0, randomIntBetween(10, 100)).mapToObj(i -> "snapshotted-" + i).toList();
        indexDocsWithIds(indexName, snapshottedIds);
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
     * Restores the snapshot over the index, which stays open, and waits for the restore to complete.
     */
    private void restoreOverOpenIndex(String indexName) {
        final RestoreSnapshotResponse response = client().execute(
            TransportRestoreSnapshotAction.TYPE,
            new RestoreSnapshotRequest(TEST_REQUEST_TIMEOUT, REPOSITORY, SNAPSHOT).indices(indexName)
                .restoreOverExisting(true)
                .waitForCompletion(true)
        ).actionGet(TIMEOUT);
        assertThat(response.getRestoreInfo().successfulShards(), equalTo(1));
        assertThat(response.getRestoreInfo().failedShards(), equalTo(0));
        ensureGreen(indexName);
    }

    /**
     * Waits until the primary has started again under a different allocation id than {@code primaryBeforeRecovery}.
     */
    private void awaitPrimaryRecovered(String indexName, ShardRouting primaryBeforeRecovery) {
        awaitClusterState(state -> {
            final ShardRouting primary = state.routingTable().index(indexName).shard(0).primaryShard();
            return primary.started() && primary.allocationId().getId().equals(primaryBeforeRecovery.allocationId().getId()) == false;
        });
        ensureGreen(indexName);
    }

    private static RecoveryState primaryRecoveryState(String indexName) {
        // noinspection OptionalGetWithoutIsPresent because it fails the test if absent
        return indicesAdmin().prepareRecoveries(indexName)
            .get()
            .shardRecoveryInfos()
            .get(indexName)
            .stream()
            .map(ShardRecoveryInfo::recoveryState)
            .filter(RecoveryState::getPrimary)
            .findFirst()
            .get();
    }

    private static ShardRouting primaryShardRouting(String indexName) {
        return clusterAdmin().prepareState(TEST_REQUEST_TIMEOUT)
            .clear()
            .setRoutingTable(true)
            .get()
            .getState()
            .routingTable()
            .index(indexName)
            .shard(0)
            .primaryShard();
    }

    private static void indexDocsWithIds(String indexName, List<String> ids) {
        final var remainingIds = ids.iterator();
        indexDocs(indexName, ids.size(), remainingIds::next);
    }

    /**
     * Asserts that an index restored over itself holds exactly the documents of the snapshot plus those indexed after the restore.
     *
     * @param snapshottedIds  the ids of the documents in the snapshot
     * @param deletedIds      the ids of the snapshotted documents that were deleted before the restore, which the restore brings back
     * @param discardedIds    the ids of the documents indexed between the snapshot and the restore, which the restore removes
     * @param idsAfterRestore the ids of the documents indexed after the restore
     */
    private static void assertRestoredDocs(
        String indexName,
        List<String> snapshottedIds,
        List<String> deletedIds,
        List<String> discardedIds,
        List<String> idsAfterRestore
    ) {
        assertHitCount(
            prepareSearch(indexName).setSize(0).setQuery(QueryBuilders.idsQuery().addIds(deletedIds.toArray(Strings.EMPTY_ARRAY))),
            deletedIds.size()
        );
        assertHitCount(
            prepareSearch(indexName).setSize(0).setQuery(QueryBuilders.idsQuery().addIds(discardedIds.toArray(Strings.EMPTY_ARRAY))),
            0
        );
        assertHitCount(
            prepareSearch(indexName).setSize(0).setQuery(QueryBuilders.matchAllQuery()),
            snapshottedIds.size() + idsAfterRestore.size()
        );
    }
}
