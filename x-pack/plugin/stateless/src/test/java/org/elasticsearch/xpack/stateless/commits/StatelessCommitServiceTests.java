/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.commits;

import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.store.AlreadyClosedException;
import org.apache.lucene.store.IOContext;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.NoShardAvailableActionException;
import org.elasticsearch.action.UnavailableShardsException;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.node.DiscoveryNodes;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.IndexRoutingTable;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.routing.RoutingTable;
import org.elasticsearch.cluster.routing.ShardRouting;
import org.elasticsearch.cluster.routing.ShardRoutingState;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.TriConsumer;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.common.blobstore.support.FilterBlobContainer;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.io.stream.InputStreamStreamInput;
import org.elasticsearch.common.io.stream.StreamOutput;
import org.elasticsearch.common.lucene.FilterIndexCommit;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.CheckedConsumer;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.features.NodeFeature;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.shard.GlobalCheckpointListeners;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.indices.recovery.RecoveryCommitTooNewException;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessFeatures;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.action.FetchShardCommitsInUseAction;
import org.elasticsearch.xpack.stateless.action.GetVirtualBatchedCompoundCommitChunkRequest;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequest;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationResponse;
import org.elasticsearch.xpack.stateless.action.TransportFetchShardCommitsInUseAction;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.recovery.RegisterCommitResponse;
import org.elasticsearch.xpack.stateless.test.FakeStatelessNode;
import org.junit.After;
import org.junit.Before;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.function.ToLongFunction;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;

import static org.elasticsearch.cluster.routing.TestShardRouting.newShardRouting;
import static org.elasticsearch.cluster.routing.TestShardRouting.shardRoutingBuilder;
import static org.elasticsearch.xpack.stateless.commits.BccBlob.blobNameFromGeneration;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.SHARD_INACTIVITY_DURATION_TIME_SETTING;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_GENERATIONAL_FILES_COMPACTION_RATIO;
import static org.elasticsearch.xpack.stateless.commits.StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS;
import static org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit.HOLLOW_TRANSLOG_RECOVERY_START_FILE;
import static org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration.ZERO;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.everyItem;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasItem;
import static org.hamcrest.Matchers.hasItems;
import static org.hamcrest.Matchers.hasSize;
import static org.hamcrest.Matchers.in;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

public class StatelessCommitServiceTests extends ESTestCase {

    private ThreadPool threadPool;
    private int primaryTerm;

    @Before
    public void initThreadPool() throws Exception {
        threadPool = new TestThreadPool(StatelessCommitServiceTests.class.getName(), Settings.EMPTY);
        primaryTerm = randomIntBetween(1, 100);
    }

    @After
    public void terminateThreadPool() throws Exception {
        ThreadPool.terminate(threadPool, 30, TimeUnit.SECONDS);
    }

    public void testCloseIdempotentlyChangesStateAndCompletesListeners() throws Exception {
        Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        try (var testHarness = createNode(fileCapture(uploadedBlobs), fileCapture(uploadedBlobs), 1)) {

            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(2);

            for (StatelessCommitRef commitRef : commitRefs) {
                testHarness.commitService.onCommitCreation(commitRef);
            }
            for (StatelessCommitRef commitRef : commitRefs) {
                testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commitRef.getGeneration());
                PlainActionFuture<Void> future = new PlainActionFuture<>();
                testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commitRef.getGeneration(), future);
                future.actionGet();
            }
            long lastCommitGeneration = commitRefs.get(commitRefs.size() - 1).getGeneration();

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(
                testHarness.shardId,
                lastCommitGeneration + 1,
                ActionListener.assertOnce(future)
            );

            testHarness.commitService.closeShard(testHarness.shardId);

            expectThrows(AlreadyClosedException.class, future::actionGet);

            // Test that close can be called twice
            testHarness.commitService.closeShard(testHarness.shardId);

            // Test listeners immediately completed for closed shard
            PlainActionFuture<Void> future2 = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(
                testHarness.shardId,
                lastCommitGeneration + 2,
                ActionListener.assertOnce(future2)
            );
            expectThrows(AlreadyClosedException.class, future2::actionGet);
        }
    }

    public void testCommitUpload() throws Exception {
        Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        try (var testHarness = createNode(fileCapture(uploadedBlobs), fileCapture(uploadedBlobs))) {

            randomlyUseInitializingEmpty(testHarness);

            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(randomIntBetween(3, 8));
            List<String> commitFiles = commitRefs.stream()
                .flatMap(ref -> ref.getCommitFiles().stream())
                .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
                .toList();
            List<String> compoundCommitFiles = commitRefs.stream().map(ref -> blobNameFromGeneration(ref.getGeneration())).toList();

            Set<PrimaryTermAndGeneration> consumerCalls = Collections.newSetFromMap(new ConcurrentHashMap<>());
            testHarness.commitService.addConsumerForNewUploadedBcc(
                testHarness.shardId,
                uploadedBccInfo -> consumerCalls.add(uploadedBccInfo.uploadedBcc().primaryTermAndGeneration())
            );
            for (StatelessCommitRef commitRef : commitRefs) {
                testHarness.commitService.onCommitCreation(commitRef);
                testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commitRef.getGeneration());
            }
            for (StatelessCommitRef commitRef : commitRefs) {
                PlainActionFuture<Void> future = new PlainActionFuture<>();
                testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commitRef.getGeneration(), future);
                future.actionGet();
            }
            for (StatelessCommitRef commitRef : commitRefs) {
                var generationalFiles = commitRef.getCommitFiles().stream().filter(StatelessCompoundCommit::isGenerationalFile).toList();
                var internalFiles = returnInternalFiles(testHarness, List.of(blobNameFromGeneration(commitRef.getGeneration())));
                assertThat(generationalFiles, everyItem(is(in(internalFiles))));
            }

            ArrayList<String> uploadedFiles = new ArrayList<>();
            uploadedFiles.addAll(uploadedBlobs);
            uploadedFiles.addAll(returnInternalFiles(testHarness, compoundCommitFiles));

            assertThat(
                "Expected that all commit files " + commitFiles + " have been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItems(commitFiles.toArray(String[]::new))
            );

            assertThat(
                "Expected that all compound commit files " + compoundCommitFiles + " have been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItems(compoundCommitFiles.toArray(String[]::new))
            );

            Set<PrimaryTermAndGeneration> expectedConsumerCalls = commitRefs.stream()
                .map(c -> new PrimaryTermAndGeneration(primaryTerm, c.getGeneration()))
                .collect(Collectors.toSet());

            assertThat(consumerCalls, equalTo(expectedConsumerCalls));
        }
    }

    public void testCommitUploadIncludesRetries() throws Exception {
        Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<String> failedFiles = Collections.newSetFromMap(new ConcurrentHashMap<>());

        try (var testHarness = createNode((fileName, runnable) -> {
            if (failedFiles.contains(fileName) == false && randomBoolean()) {
                failedFiles.add(fileName);
                throw new IOException("Failed");
            } else {
                // Rarely fail a second time
                if (failedFiles.contains(fileName) && rarely()) {
                    throw new IOException("Failed");
                } else {
                    runnable.run();
                    uploadedBlobs.add(fileName);
                }
            }

        }, fileCapture(uploadedBlobs))) {

            randomlyUseInitializingEmpty(testHarness);

            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(randomIntBetween(2, 4));
            List<String> commitFiles = commitRefs.stream()
                .flatMap(ref -> ref.getCommitFiles().stream())
                .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
                .toList();
            List<String> compoundCommitFiles = commitRefs.stream().map(ref -> blobNameFromGeneration(ref.getGeneration())).toList();

            for (StatelessCommitRef commitRef : commitRefs) {
                testHarness.commitService.onCommitCreation(commitRef);
                // todo: reevaluate the need to upload every commit (this test assume max_commits=1)
                testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commitRef.getGeneration());
            }
            for (StatelessCommitRef commitRef : commitRefs) {
                PlainActionFuture<Void> future = new PlainActionFuture<>();
                testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commitRef.getGeneration(), future);
                future.actionGet();
            }

            ArrayList<String> uploadedFiles = new ArrayList<>();
            uploadedFiles.addAll(uploadedBlobs);
            uploadedFiles.addAll(returnInternalFiles(testHarness, compoundCommitFiles));

            assertThat(
                "Expected that all commit files " + commitFiles + " have been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItems(commitFiles.toArray(String[]::new))
            );

            assertThat(
                "Expected that all compound commit files " + compoundCommitFiles + " have been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItems(compoundCommitFiles.toArray(String[]::new))
            );
        }
    }

    public void testSecondCommitDefersSchedulingForFirstCommit() throws Exception {
        Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        AtomicReference<String> commitFileToBlock = new AtomicReference<>();
        AtomicReference<String> firstCommitFile = new AtomicReference<>();
        AtomicReference<String> secondCommitFile = new AtomicReference<>();

        CountDownLatch startingUpload = new CountDownLatch(1);
        CountDownLatch blocking = new CountDownLatch(1);

        CheckedBiConsumer<String, CheckedRunnable<IOException>, IOException> compoundCommitFileCapture = fileCapture(uploadedBlobs);
        try (var testHarness = createNode(fileCapture(uploadedBlobs), (compoundCommitFile, runnable) -> {
            if (compoundCommitFile.equals(firstCommitFile.get())) {
                startingUpload.countDown();
                safeAwait(blocking);
                assertFalse(uploadedBlobs.contains(secondCommitFile.get()));
            } else {
                assertEquals(compoundCommitFile, secondCommitFile.get());
                assertTrue(uploadedBlobs.contains(firstCommitFile.get()));
            }
            compoundCommitFileCapture.accept(compoundCommitFile, runnable);
        }, 1)) {

            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(2);
            StatelessCommitRef firstCommit = commitRefs.get(0);
            StatelessCommitRef secondCommit = commitRefs.get(1);

            commitFileToBlock.set(
                firstCommit.getAdditionalFiles()
                    .stream()
                    .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
                    .findFirst()
                    .get()
            );

            List<String> commitFiles = commitRefs.stream()
                .flatMap(ref -> ref.getCommitFiles().stream())
                .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
                .toList();

            List<String> compoundCommitFiles = commitRefs.stream().map(ref -> blobNameFromGeneration(ref.getGeneration())).toList();
            firstCommitFile.set(compoundCommitFiles.get(0));
            secondCommitFile.set(compoundCommitFiles.get(1));

            testHarness.commitService.onCommitCreation(firstCommit);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, firstCommit.getGeneration());
            safeAwait(startingUpload);
            assertThat(uploadedBlobs, not(hasItems(commitFileToBlock.get())));
            assertThat(uploadedBlobs, not(hasItems(firstCommitFile.get())));

            testHarness.commitService.onCommitCreation(secondCommit);

            assertThat(uploadedBlobs, not(hasItems(secondCommitFile.get())));

            blocking.countDown();

            for (StatelessCommitRef commitRef : commitRefs) {
                PlainActionFuture<Void> future = new PlainActionFuture<>();
                testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commitRef.getGeneration(), future);
                future.actionGet();
            }

            ArrayList<String> uploadedFiles = new ArrayList<>();
            uploadedFiles.addAll(uploadedBlobs);
            uploadedFiles.addAll(returnInternalFiles(testHarness, compoundCommitFiles));

            assertThat(
                "Expected that all commit files " + commitFiles + " have been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItems(commitFiles.toArray(String[]::new))
            );

            assertThat(
                "Expected that all compound commit files " + compoundCommitFiles + " have been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItems(compoundCommitFiles.toArray(String[]::new))
            );
        }
    }

    /**
     * Verifies that when a copy to a split target is slow, the next upload is not blocked: it starts
     * and completes its local upload while the prior copy is still in flight. The fully-uploaded
     * generation listener (used for flush) fires only after the copy completes.
     */
    public void testNextUploadProceedsWhileCopyToSplitTargetIsSlow() throws Exception {
        try (var testHarness = new SplitCopyObservingNode()) {
            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(2);
            StatelessCommitRef commit1 = commitRefs.get(0);
            StatelessCommitRef commit2 = commitRefs.get(1);
            testHarness.bccWrittenRef.set(blobNameFromGeneration(commit2.getGeneration()));
            // Block commit1's copy. Commit2's copy cannot start until commit1's finishes (single-slot
            // splitTargetCopyExecutor), so commit2 also stays blocked without needing an explicit guard.
            testHarness.copyBlockedNameRef.set(blobNameFromGeneration(commit1.getGeneration()));

            ShardId targetShardId = new ShardId(testHarness.shardId.getIndex(), 1);
            testHarness.commitService.markSplitting(testHarness.shardId, targetShardId);

            testHarness.commitService.onCommitCreation(commit1);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit1.getGeneration());
            testHarness.commitService.onCommitCreation(commit2);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit2.getGeneration());

            // Wait for commit2's BCC blob to be written. This means commit2's local upload finished
            // concurrently with commit1's copy (which is blocked). The key property being tested: the
            // second upload does not wait for the first copy to complete.
            safeAwait(testHarness.bccWrittenLatch);

            // The fully-uploaded listener for commit2 should not have fired yet — commit1's copy is blocked,
            // and commit2's copy is serialised behind it so it cannot start either.
            PlainActionFuture<Void> commit2FullyUploaded = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commit2.getGeneration(), commit2FullyUploaded);
            assertFalse("commit2 should not be fully uploaded while copies are blocked", commit2FullyUploaded.isDone());

            // Unblock copies; both commits should now become fully uploaded.
            testHarness.copyBlocker.countDown();
            safeGet(commit2FullyUploaded);
        }
    }

    /**
     * Verifies that a shard's fully-uploaded listener does not fire until that shard's own copy to split
     * targets has completed. With the ordering bug, a gen N+1 copy that completes before gen N's copy
     * would call {@code fireUploadedGenerationListeners(gen_N+1.ccGen)}, which (since gen N &lt; gen N+1)
     * would also satisfy gen N's listener prematurely. The fix serialises copies via a single-slot
     * ThrottledTaskRunner so gen N+1's copy only starts after gen N's copy is done.
     */
    public void testFullyUploadedListenerDoesNotFireBeforeItsCopyCompletes() throws Exception {
        CountDownLatch gen1ListenerFiredLatch = new CountDownLatch(1);
        try (var testHarness = new SplitCopyObservingNode()) {
            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(2);
            StatelessCommitRef commit1 = commitRefs.get(0);
            StatelessCommitRef commit2 = commitRefs.get(1);
            testHarness.bccWrittenRef.set(blobNameFromGeneration(commit2.getGeneration()));
            // Block only gen1's copy; gen2's copy is allowed to proceed so we can test ordering.
            testHarness.copyBlockedNameRef.set(blobNameFromGeneration(commit1.getGeneration()));

            ShardId targetShardId = new ShardId(testHarness.shardId.getIndex(), 1);
            testHarness.commitService.markSplitting(testHarness.shardId, targetShardId);

            // Register gen1's listener before submitting — it must only fire after gen1's own copy completes.
            testHarness.commitService.addListenerForUploadedGeneration(
                testHarness.shardId,
                commit1.getGeneration(),
                ActionListener.wrap(ignored -> gen1ListenerFiredLatch.countDown(), e -> gen1ListenerFiredLatch.countDown())
            );

            testHarness.commitService.onCommitCreation(commit1);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit1.getGeneration());
            testHarness.commitService.onCommitCreation(commit2);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit2.getGeneration());

            // Wait for gen2's BCC blob to be written (gen2 local upload done while gen1's copy is blocked).
            safeAwait(testHarness.bccWrittenLatch);

            try {
                // check ordering
                assertFalse(
                    "gen1's fully-uploaded listener fired before its own copy completed",
                    gen1ListenerFiredLatch.await(50, TimeUnit.MILLISECONDS)
                );
            } finally {
                // Always unblock copy so background threads can exit cleanly.
                testHarness.copyBlocker.countDown();
            }

            PlainActionFuture<Void> commit2FullyUploaded = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commit2.getGeneration(), commit2FullyUploaded);
            safeGet(commit2FullyUploaded);
        }
    }

    /**
     * Closing a shard while a copy to a split target is in flight must not double-close the VBCC.
     */
    public void testClosingShardDuringSplitTargetCopyDoesNotDoubleCloseVbcc() throws Exception {
        try (var testHarness = new SplitCopyObservingNode()) {
            StatelessCommitRef commit1 = testHarness.generateIndexCommits(1).get(0);
            testHarness.copyBlockedNameRef.set(blobNameFromGeneration(commit1.getGeneration()));
            ShardId targetShardId = new ShardId(testHarness.shardId.getIndex(), 1);
            testHarness.commitService.markSplitting(testHarness.shardId, targetShardId);

            testHarness.commitService.onCommitCreation(commit1);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit1.getGeneration());

            try {
                // Wait until the copy to the split target is blocked inside copyBlob. By this point
                // the VBCC is published in recentlyUploadedVbccs and the copy runnable is paused mid-copy.
                safeAwait(testHarness.copyStartedLatch);
                testHarness.commitService.closeShard(testHarness.shardId);
            } finally {
                testHarness.copyBlocker.countDown();
            }

            // copyBlob returns, then the copy runnable observes isClosed() and calls cleanup() on the
            // same thread. Wait until copyBlob has returned so cleanup has had a chance to run.
            safeAwait(testHarness.copyFinishedLatch);
            testHarness.commitService.unregister(testHarness.shardId);
        }
    }

    /**
     * Verifies that a copy failure causes a retry until successful, and the fully-uploaded generation
     * listener fires only after the copy eventually succeeds. This ensures all required files are
     * present at the split target even when early copy attempts fail.
     */
    public void testCopyToSplitTargetIsRetriedOnFailure() throws Exception {
        int failuresBeforeSuccess = randomIntBetween(1, 5);
        AtomicInteger copyAttempts = new AtomicInteger(0);

        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                class WrappedContainer extends FilterBlobContainer {
                    WrappedContainer(BlobContainer delegate) {
                        super(delegate);
                    }

                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return new WrappedContainer(child);
                    }

                    @Override
                    public void copyBlob(
                        OperationPurpose purpose,
                        BlobContainer sourceBlobContainer,
                        String sourceBlobName,
                        String blobName,
                        long blobSize,
                        @Nullable Executor executor
                    ) throws IOException {
                        int attempt = copyAttempts.incrementAndGet();
                        if (attempt <= failuresBeforeSuccess) {
                            throw new IOException("simulated copy failure (attempt " + attempt + ")");
                        }
                        super.copyBlob(purpose, sourceBlobContainer, sourceBlobName, blobName, blobSize, executor);
                    }
                }
                return new WrappedContainer(innerContainer);
            }
        }) {
            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(1);
            StatelessCommitRef commit1 = commitRefs.get(0);

            ShardId targetShardId = new ShardId(testHarness.shardId.getIndex(), 1);
            testHarness.commitService.markSplitting(testHarness.shardId, targetShardId);

            testHarness.commitService.onCommitCreation(commit1);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit1.getGeneration());

            PlainActionFuture<Void> fullyUploaded = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commit1.getGeneration(), fullyUploaded);
            safeGet(fullyUploaded);

            assertThat(copyAttempts.get(), equalTo(failuresBeforeSuccess + 1));
        }
    }

    /**
     * Verifies that when node shutdown begins while a copy to a split target is in-flight, the object store
     * service blocks closing until the copy task completes and releases its permit. Without the permit, the
     * blob store could close before the copy finishes, causing the copy to fail, potentially logging an
     * unnecessary warning
     */
    public void testNodeShutdownWaitsForInFlightCopy() throws Exception {
        CountDownLatch copyRunning = new CountDownLatch(1);
        CountDownLatch copyCanProceed = new CountDownLatch(1);
        AtomicReference<Exception> closeThreadException = new AtomicReference<>();
        AtomicBoolean copySucceeded = new AtomicBoolean(false);

        var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                class WrappedContainer extends FilterBlobContainer {
                    WrappedContainer(BlobContainer delegate) {
                        super(delegate);
                    }

                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return new WrappedContainer(child);
                    }

                    @Override
                    public void copyBlob(
                        OperationPurpose purpose,
                        BlobContainer sourceBlobContainer,
                        String sourceBlobName,
                        String blobName,
                        long blobSize,
                        @Nullable Executor executor
                    ) throws IOException {
                        copyRunning.countDown();
                        safeAwait(copyCanProceed);
                        super.copyBlob(purpose, sourceBlobContainer, sourceBlobName, blobName, blobSize, executor);
                        copySucceeded.set(true);
                    }
                }
                return new WrappedContainer(innerContainer);
            }
        };

        Thread closeThread = null;
        try {
            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(1);
            StatelessCommitRef commit1 = commitRefs.get(0);
            ShardId targetShardId = new ShardId(testHarness.shardId.getIndex(), 1);
            testHarness.commitService.markSplitting(testHarness.shardId, targetShardId);
            testHarness.commitService.onCommitCreation(commit1);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit1.getGeneration());

            // Wait for the async copy to start and block inside copyBlob.
            safeAwait(copyRunning);

            // Begin closing the node concurrently. commitService.close() marks the shard state as CLOSED,
            // then objectStoreService.doClose() blocks on the copy permit until it is released.
            closeThread = new Thread(() -> {
                try {
                    testHarness.close();
                } catch (Exception e) {
                    closeThreadException.set(e);
                }
            }, "close-thread");
            closeThread.start();

            // Wait until the close thread is blocked on the semaphore drain inside objectStoreService.doClose().
            final var awaitedCloseThread = closeThread;
            assertBusy(() -> assertEquals(Thread.State.TIMED_WAITING, awaitedCloseThread.getState()));

            // Unblock the copy. It completes copyBlob, sees commitState.isClosed() == true, calls
            // cleanup() and returns — releasing the copy permit and unblocking objectStoreService.doClose().
            copyCanProceed.countDown();
            closeThread.join(10_000);
            assertFalse("node close should complete once the copy releases its permit", closeThread.isAlive());
            assertNull("node close should not throw", closeThreadException.get());
            assertTrue("copy should have succeeded: blob store must remain open until the permit is released", copySucceeded.get());
        } finally {
            // Unblock the copy in case the test failed before doing so, then wait for any in-progress close.
            copyCanProceed.countDown();
            if (closeThread != null) {
                closeThread.join(10_000);
            } else {
                testHarness.close();
            }
        }
    }

    public void testRelocationWaitsForAllPendingCommitsAndDoesNotAllowNew() throws Exception {
        Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        AtomicReference<String> commitFileToBlock = new AtomicReference<>();
        AtomicReference<String> firstCommitFile = new AtomicReference<>();
        AtomicReference<String> secondCommitFile = new AtomicReference<>();

        CountDownLatch blockUploads = new CountDownLatch(1);

        try (var testHarness = createNode(fileCapture(uploadedBlobs), (file, runnable) -> {
            safeAwait(blockUploads);
            runnable.run();
            uploadedBlobs.add(file);
        }, 1)) {

            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(3);
            StatelessCommitRef firstCommit = commitRefs.get(0);
            StatelessCommitRef secondCommit = commitRefs.get(1);
            StatelessCommitRef thirdCommit = commitRefs.get(2);

            commitFileToBlock.set(
                firstCommit.getAdditionalFiles()
                    .stream()
                    .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
                    .findFirst()
                    .get()
            );

            List<String> compoundCommitFiles = commitRefs.stream().map(ref -> blobNameFromGeneration(ref.getGeneration())).toList();
            firstCommitFile.set(compoundCommitFiles.get(0));
            secondCommitFile.set(compoundCommitFiles.get(1));

            testHarness.commitService.onCommitCreation(firstCommit);
            assertThat(uploadedBlobs, not(hasItems(commitFileToBlock.get())));
            assertThat(uploadedBlobs, not(hasItems(firstCommitFile.get())));

            testHarness.commitService.onCommitCreation(secondCommit);

            assertThat(uploadedBlobs, not(hasItems(secondCommitFile.get())));

            assertThat(
                testHarness.commitService.getMaxPendingOrUploadedGeneration(testHarness.shardId),
                equalTo(secondCommit.getGeneration())
            );
            PlainActionFuture<Void> listener = new PlainActionFuture<>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            testHarness.commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>());
            ActionListener<Void> relocationListener = testHarness.commitService.markRelocating(testHarness.shardId, 1, listener);
            assertThat(
                testHarness.commitService.getMaxPendingOrUploadedGeneration(testHarness.shardId),
                equalTo(secondCommit.getGeneration())
            );

            testHarness.commitService.onCommitCreation(thirdCommit);
            PlainActionFuture<Void> thirdCommitListener = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(
                testHarness.shardId,
                thirdCommit.getGeneration(),
                thirdCommitListener
            );

            assertFalse(thirdCommitListener.isDone());
            assertFalse(listener.isDone());

            blockUploads.countDown();
            listener.actionGet();

            relocationListener.onResponse(null);

            assertTrue(thirdCommitListener.isDone());

            expectThrows(UnavailableShardsException.class, thirdCommitListener::actionGet);

            ArrayList<String> uploadedFiles = new ArrayList<>(uploadedBlobs);

            assertThat(
                "Expected that compound commit file " + compoundCommitFiles.get(0) + " had been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItem(compoundCommitFiles.get(0))
            );

            assertThat(
                "Expected that compound commit file " + compoundCommitFiles.get(1) + " had been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItem(compoundCommitFiles.get(1))
            );

            assertThat(
                "Expected that compound commit file " + compoundCommitFiles.get(2) + " had not been uploaded " + uploadedFiles,
                uploadedFiles,
                not(hasItem(compoundCommitFiles.get(2)))
            );
        }
    }

    public void testGetTrackedUploadedBlobFilesUpToExcludesTrackedButUnuploadedBlobs() throws Exception {
        Set<String> actuallyUploadedBccBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());

        CountDownLatch blockUploads = new CountDownLatch(1);

        try (var testHarness = createNode(fileCapture(actuallyUploadedBccBlobs), (file, runnable) -> {
            safeAwait(blockUploads);
            runnable.run();
            actuallyUploadedBccBlobs.add(file);
        }, 1)) {

            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(3);
            StatelessCommitRef firstCommit = commitRefs.get(0);
            StatelessCommitRef secondCommit = commitRefs.get(1);
            StatelessCommitRef thirdCommit = commitRefs.get(2);

            testHarness.commitService.onCommitCreation(firstCommit);
            testHarness.commitService.onCommitCreation(secondCommit);

            PlainActionFuture<Void> listener = new PlainActionFuture<>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            testHarness.commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>());
            ActionListener<Void> relocationListener = testHarness.commitService.markRelocating(testHarness.shardId, 1, listener);

            // Third commit is created after relocation started, so its generation > maxGenerationToUpload
            testHarness.commitService.onCommitCreation(thirdCommit);

            // Unblock uploads so the first two BCCs get uploaded
            blockUploads.countDown();
            listener.actionGet();

            // Use the latest uploaded BCC generation as the upper bound, just like the relocation handoff does
            long maxUploadedGeneration = testHarness.commitService.getLatestUploadedBcc(testHarness.shardId)
                .primaryTermAndGeneration()
                .generation();

            Set<BccBlob> trackedUploadedBccBlobs = testHarness.commitService.getTrackedUploadedBccBlobsUpTo(
                testHarness.shardId,
                maxUploadedGeneration
            );
            Set<Long> trackedUploadedGenerations = trackedUploadedBccBlobs.stream()
                .map(bf -> bf.termAndGeneration().generation())
                .collect(Collectors.toSet());

            assertThat("Expected first commit's blob to be included", trackedUploadedGenerations, hasItem(firstCommit.getGeneration()));
            assertThat("Expected second commit's blob to be included", trackedUploadedGenerations, hasItem(secondCommit.getGeneration()));
            assertThat(
                "Expected third commit's blob to be excluded (not uploaded, created after relocation)",
                trackedUploadedGenerations,
                not(hasItem(thirdCommit.getGeneration()))
            );

            // Verify the blob names returned match the actually uploaded BCC blobs
            Set<String> uploadedBlobNames = trackedUploadedBccBlobs.stream().map(BccBlob::blobName).collect(Collectors.toSet());
            Set<String> capturedBccBlobs = actuallyUploadedBccBlobs.stream()
                .filter(BccBlob::startsWithBlobPrefix)
                .collect(Collectors.toSet());
            assertThat(uploadedBlobNames, equalTo(capturedBccBlobs));

            relocationListener.onResponse(null);
        }
    }

    public void testFailedRelocationAllowsCommitsToContinue() throws Exception {
        Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        AtomicReference<String> commitFileToBlock = new AtomicReference<>();
        AtomicReference<String> firstCommitFile = new AtomicReference<>();
        AtomicReference<String> secondCommitFile = new AtomicReference<>();

        CountDownLatch startingUpload = new CountDownLatch(1);
        CountDownLatch blocking = new CountDownLatch(1);

        CheckedBiConsumer<String, CheckedRunnable<IOException>, IOException> compoundCommitFileCapture = fileCapture(uploadedBlobs);
        try (var testHarness = createNode(fileCapture(uploadedBlobs), (compoundCommitFile, runnable) -> {
            if (compoundCommitFile.equals(firstCommitFile.get())) {
                startingUpload.countDown();
                safeAwait(blocking);
                assertFalse(uploadedBlobs.contains(secondCommitFile.get()));
            }
            compoundCommitFileCapture.accept(compoundCommitFile, runnable);
        }, 1)) {

            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(3);
            StatelessCommitRef firstCommit = commitRefs.get(0);
            StatelessCommitRef secondCommit = commitRefs.get(1);
            StatelessCommitRef thirdCommit = commitRefs.get(2);

            commitFileToBlock.set(
                firstCommit.getAdditionalFiles()
                    .stream()
                    .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
                    .findFirst()
                    .get()
            );

            List<String> compoundCommitFiles = commitRefs.stream().map(ref -> blobNameFromGeneration(ref.getGeneration())).toList();
            firstCommitFile.set(compoundCommitFiles.get(0));
            secondCommitFile.set(compoundCommitFiles.get(1));

            testHarness.commitService.onCommitCreation(firstCommit);
            // todo: reevaluate the need to upload every commit.
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, firstCommit.getGeneration());
            safeAwait(startingUpload);
            assertThat(uploadedBlobs, not(hasItems(commitFileToBlock.get())));
            assertThat(uploadedBlobs, not(hasItems(firstCommitFile.get())));

            testHarness.commitService.onCommitCreation(secondCommit);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, secondCommit.getGeneration());

            assertThat(uploadedBlobs, not(hasItems(secondCommitFile.get())));

            PlainActionFuture<Void> listener = new PlainActionFuture<>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            testHarness.commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>());
            ActionListener<Void> handoffListener = testHarness.commitService.markRelocating(testHarness.shardId, 1, listener);

            testHarness.commitService.onCommitCreation(thirdCommit);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, thirdCommit.getGeneration());

            assertFalse(listener.isDone());

            blocking.countDown();

            listener.actionGet();

            handoffListener.onFailure(new IllegalStateException("Failed"));
            PlainActionFuture<Void> allowedListener = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, thirdCommit.getGeneration(), allowedListener);
            allowedListener.actionGet();

            ArrayList<String> uploadedFiles = new ArrayList<>(uploadedBlobs);

            assertThat(
                "Expected that compound commit file " + compoundCommitFiles.get(0) + " had been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItem(compoundCommitFiles.get(0))
            );

            assertThat(
                "Expected that compound commit file " + compoundCommitFiles.get(1) + " had been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItem(compoundCommitFiles.get(1))
            );

            assertThat(
                "Expected that compound commit file " + compoundCommitFiles.get(2) + " had been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItem(compoundCommitFiles.get(2))
            );
        }
    }

    public void testStaleBlobDeletionsDeferredDuringRelocationAndReprocessedOnFailure() throws Exception {
        doTestDeferredStaleBlobDeletionsDuringRelocation(false);
    }

    public void testStaleBlobDeletionsDeferredDuringRelocationAndDiscardedOnSuccess() throws Exception {
        doTestDeferredStaleBlobDeletionsDuringRelocation(true);
    }

    private void doTestDeferredStaleBlobDeletionsDuringRelocation(boolean relocationSucceeds) throws Exception {
        int numInitialCommits = randomIntBetween(1, 4);
        try (var testHarness = createNode((n, r) -> r.run(), (n, r) -> r.run(), 1)) {
            List<StatelessCommitRef> initialCommits = testHarness.generateIndexCommits(numInitialCommits, randomBoolean());
            List<StatelessCommitRef> allCommits = new ArrayList<>(initialCommits);
            allCommits.addAll(testHarness.generateIndexCommits(1, true));
            StatelessCommitRef mergedCommit = allCommits.getLast();

            for (StatelessCommitRef commit : allCommits) {
                testHarness.commitService.onCommitCreation(commit);
                testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit.getGeneration());
                waitUntilBCCIsUploaded(testHarness.commitService, testHarness.shardId, commit.getGeneration());
            }
            // waitUntilBCCIsUploaded returns after the generation listener fires, but before search node notification processing
            // (which closes external readers on older BlobReferences) on the same shard write pool thread. Flush all threads
            // to ensure notification processing is complete and external references released.
            flushThreadPoolExecutor(testHarness.threadPool, StatelessThreadPools.SHARD_WRITE_THREAD_POOL);

            final var future = new PlainActionFuture<Void>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            testHarness.commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>());
            ActionListener<Void> relocationListener = testHarness.commitService.markRelocating(
                testHarness.shardId,
                mergedCommit.getGeneration(),
                future
            );
            safeGet(future);

            final Set<String> mergedCommitFiles = new HashSet<>(mergedCommit.getCommitFiles());
            final List<String> filesUniqueToInitialCommits = initialCommits.stream()
                .flatMap(c -> c.getCommitFiles().stream())
                .filter(f -> mergedCommitFiles.contains(f) == false)
                .distinct()
                .toList();
            assertFalse("initial commits should have files unique to them", filesUniqueToInitialCommits.isEmpty());

            markDeletedAndLocalUnused(List.of(mergedCommit), initialCommits, testHarness.commitService, testHarness.shardId);

            Set<String> filesDuringRelocation = testHarness.commitService.getFilesWithBlobLocations(testHarness.shardId);
            assertThat(
                "files unique to initial commits should still be present during relocation (deletion deferred)",
                filesDuringRelocation,
                hasItems(filesUniqueToInitialCommits.toArray(String[]::new))
            );

            if (relocationSucceeds) {
                relocationListener.onResponse(null);

                Set<String> filesAfterRelocation = testHarness.commitService.getFilesWithBlobLocations(testHarness.shardId);
                assertThat(
                    "files unique to initial commits should still be present after successful relocation (deletions discarded)",
                    filesAfterRelocation,
                    hasItems(filesUniqueToInitialCommits.toArray(String[]::new))
                );
            } else {
                relocationListener.onFailure(new IllegalStateException("relocation failed"));

                Set<String> filesAfterFailedRelocation = testHarness.commitService.getFilesWithBlobLocations(testHarness.shardId);
                assertThat(
                    "files unique to initial commits should be cleared after relocation failure",
                    filesAfterFailedRelocation,
                    not(hasItems(filesUniqueToInitialCommits.toArray(String[]::new)))
                );
                assertThat(
                    "merged commit files should still be present",
                    filesAfterFailedRelocation,
                    hasItems(mergedCommit.getCommitFiles().toArray(String[]::new))
                );
            }
        }
    }

    public void testMapIsPrunedOnIndexDelete() throws Exception {
        try (var testHarness = createNode((n, r) -> r.run(), (n, r) -> r.run(), 1)) {
            List<StatelessCommitRef> refs = testHarness.generateIndexCommits(2, true);
            StatelessCommitRef firstCommit = refs.get(0);
            StatelessCommitRef secondCommit = refs.get(1);

            testHarness.commitService.onCommitCreation(firstCommit);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, firstCommit.getGeneration());

            PlainActionFuture<Void> future = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, firstCommit.getGeneration(), future);
            future.actionGet();

            testHarness.commitService.onCommitCreation(secondCommit);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, secondCommit.getGeneration());

            PlainActionFuture<Void> future2 = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, firstCommit.getGeneration(), future2);
            future2.actionGet();

            Set<String> files = testHarness.commitService.getFilesWithBlobLocations(testHarness.shardId);

            assertThat(
                "Expected that all first commit files " + firstCommit.getCommitFiles() + " to be in file map " + files,
                files,
                hasItems(firstCommit.getCommitFiles().toArray(String[]::new))
            );
            assertThat(
                "Expected that all second commit files " + secondCommit.getCommitFiles() + " to be in file map " + files,
                files,
                hasItems(secondCommit.getCommitFiles().toArray(String[]::new))
            );

            testHarness.commitService.markCommitDeleted(testHarness.shardId, firstCommit.getGeneration());
            var indexEngineLocalReaderListenerForShard = testHarness.commitService.getIndexEngineLocalReaderListenerForShard(
                testHarness.shardId
            );
            indexEngineLocalReaderListenerForShard.onLocalReaderClosed(
                firstCommit.getGeneration(),
                Set.of(getPrimaryTermAndGenerationForCommit(secondCommit))
            );

            List<String> expectedDeletedFiles = firstCommit.getCommitFiles()
                .stream()
                .filter(f -> secondCommit.getCommitFiles().contains(f) == false)
                .toList();

            // It might take a while until the reference held to send the new commit notification is released
            assertBusy(() -> {
                Set<String> filesAfterDelete = testHarness.commitService.getFilesWithBlobLocations(testHarness.shardId);

                assertThat(
                    "Expected that all first commit only files "
                        + expectedDeletedFiles
                        + " to be deleted from file map "
                        + filesAfterDelete,
                    filesAfterDelete,
                    not(hasItems(expectedDeletedFiles.toArray(String[]::new)))
                );
                assertThat(
                    "Expected that all second commit files " + secondCommit.getCommitFiles() + " to be in file map " + files,
                    files,
                    hasItems(secondCommit.getCommitFiles().toArray(String[]::new))
                );
            });
        }
    }

    public void testRecoveredCommitIsNotUploadedAgain() throws Exception {
        Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        try (var testHarness = createNode(fileCapture(uploadedBlobs), fileCapture(uploadedBlobs), 1)) {

            StatelessCommitRef commitRef = testHarness.generateIndexCommits(1).get(0);

            List<String> commitFiles = commitRef.getCommitFiles()
                .stream()
                .filter(file -> file.startsWith(IndexFileNames.SEGMENTS) == false)
                .toList();

            testHarness.commitService.onCommitCreation(commitRef);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commitRef.getGeneration());
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commitRef.getGeneration(), future);
            future.actionGet();

            ArrayList<String> uploadedFiles = new ArrayList<>();
            uploadedFiles.addAll(uploadedBlobs);
            uploadedFiles.addAll(returnInternalFiles(testHarness, List.of(blobNameFromGeneration(commitRef.getGeneration()))));

            assertThat(
                "Expected that all commit files " + commitFiles + " have been uploaded " + uploadedFiles,
                uploadedFiles,
                hasItems(commitFiles.toArray(String[]::new))
            );

            assertThat(
                "Expected that the compound commit file "
                    + blobNameFromGeneration(commitRef.getGeneration())
                    + " has been uploaded "
                    + uploadedFiles,
                uploadedFiles,
                hasItems(blobNameFromGeneration(commitRef.getGeneration()))
            );

            uploadedBlobs.clear();

            var indexingShardState = readIndexingShardState(testHarness, primaryTerm);

            testHarness.commitService.closeShard(testHarness.shardId);
            testHarness.commitService.unregister(testHarness.shardId);

            testHarness.commitService.register(
                testHarness.shardId,
                primaryTerm,
                () -> false,
                () -> MappingLookup.EMPTY,
                (checkpoint, gcpListener, timeout) -> {
                    gcpListener.accept(Long.MAX_VALUE, null);
                },
                () -> {}
            );
            testHarness.commitService.markRecoveredBcc(
                testHarness.shardId,
                indexingShardState.latestCommit(),
                indexingShardState.otherBlobs(),
                Collections.emptyIterator()
            );

            testHarness.commitService.onCommitCreation(commitRef);
            PlainActionFuture<Void> future2 = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commitRef.getGeneration(), future2);
            future2.actionGet();

            assertThat(uploadedBlobs, empty());
        }
    }

    public void testUploadedGenerationListenerFiresImmediatelyForRecoveredGeneration() throws Exception {
        try (var testHarness = createNode((n, r) -> r.run(), (n, r) -> r.run(), 1)) {
            StatelessCommitRef commitRef = testHarness.generateIndexCommits(1).get(0);
            testHarness.commitService.onCommitCreation(commitRef);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commitRef.getGeneration());
            waitUntilBCCIsUploaded(testHarness.commitService, testHarness.shardId, commitRef.getGeneration());

            var indexingShardState = readIndexingShardState(testHarness, primaryTerm);
            testHarness.commitService.closeShard(testHarness.shardId);
            testHarness.commitService.unregister(testHarness.shardId);

            testHarness.commitService.register(
                testHarness.shardId,
                primaryTerm,
                () -> false,
                () -> MappingLookup.EMPTY,
                (checkpoint, gcpListener, timeout) -> gcpListener.accept(Long.MAX_VALUE, null),
                () -> {}
            );
            testHarness.commitService.markRecoveredBcc(
                testHarness.shardId,
                indexingShardState.latestCommit(),
                indexingShardState.otherBlobs(),
                Collections.emptyIterator()
            );

            // The recovered generation is already in the object store; the listener must fire
            // immediately without waiting for a new upload.
            long recoveredGeneration = indexingShardState.latestCommit().lastCompoundCommit().generation();
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, recoveredGeneration, future);
            future.actionGet();
        }
    }

    public void testWaitForGenerationFailsForClosedShard() throws IOException {
        try (var testHarness = createNode((n, r) -> r.run(), (n, r) -> r.run(), 1)) {
            ShardId unregisteredShardId = new ShardId("index", "uuid", 0);
            expectThrows(
                AlreadyClosedException.class,
                () -> testHarness.commitService.addListenerForUploadedGeneration(unregisteredShardId, 1, new PlainActionFuture<Void>())
            );
            PlainActionFuture<Void> failedFuture = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, 1, failedFuture);

            testHarness.commitService.closeShard(testHarness.shardId);
            testHarness.commitService.unregister(testHarness.shardId);
            expectThrows(AlreadyClosedException.class, failedFuture::actionGet);
        }
    }

    public void testCommitsTrackingTakesIntoAccountSearchNodeUsage() throws Exception {
        Set<PrimaryTermAndGeneration> uploadedCommits = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                assert stateRef.get() != null;
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }

            @Override
            protected long getPrimaryTerm() {
                return primaryTerm;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            testHarness.commitService.addConsumerForNewUploadedBcc(
                testHarness.shardId,
                uploadedBccInfo -> uploadedCommits.add(uploadedBccInfo.uploadedBcc().primaryTermAndGeneration())
            );

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(state);

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(10);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
                fakeSearchNode.respondWithUsedCommits(
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration()),
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration())
                );
            }

            long lastInitialGeneration = initialCommits.get(initialCommits.size() - 1).getGeneration();
            commitService.ensureMaxGenerationToUploadForFlush(shardId, lastInitialGeneration);
            waitUntilBCCIsUploaded(commitService, shardId, lastInitialGeneration);
            fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                new PrimaryTermAndGeneration(primaryTerm, lastInitialGeneration),
                new PrimaryTermAndGeneration(primaryTerm, lastInitialGeneration)
            );

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            markDeletedAndLocalUnused(List.of(mergedCommit), initialCommits, commitService, shardId);

            // The search node is still using commit 9, that contains references to all previous commits;
            // therefore we should retain all commits.
            assertThat(deletedCommits, empty());

            PrimaryTermAndGeneration mergePTG = new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration());
            fakeSearchNode.respondWithUsedCommitsToUploadNotify(mergePTG, mergePTG);

            var expectedDeletedCommits = uploadedCommits.stream()
                .filter(ptg -> mergePTG.equals(ptg) == false)
                .map(p -> new StaleCompoundCommit(shardId, p, primaryTerm))
                .collect(Collectors.toSet());
            // respondWithUsedCommitsToUploadNotify completes the uploaded-commit-notification listener synchronously, but the
            // overall in-use-commits processing (and therefore the stale-commit deletions) can complete asynchronously. See
            // StatelessCommitNotificationPublisher#sendNewUploadedCommitNotificationAndFetchInUseCommits.
            assertBusy(() -> assertThat(deletedCommits, equalTo(expectedDeletedCommits)));
        }
    }

    public void testOldCommitsAreRetainedIfSearchNodesUseThem() throws Exception {
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                assert stateRef.get() != null;
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }

            @Override
            protected long getPrimaryTerm() {
                return primaryTerm;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(state);

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(10);
            var firstCommit = initialCommits.get(0);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
                commitService.ensureMaxGenerationToUploadForFlush(shardId, initialCommit.getGeneration());
                waitUntilBCCIsUploaded(commitService, shardId, initialCommit.getGeneration());
                fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration()),
                    new PrimaryTermAndGeneration(primaryTerm, firstCommit.getGeneration()),
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration())
                );
            }

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            markDeletedAndLocalUnused(List.of(mergedCommit), initialCommits, commitService, shardId);

            // Commits 0-9 are reported to be used by the search node;
            // therefore we should retain them even if the indexing node has deleted them
            assertThat(deletedCommits, empty());

            // Now the search shard, report that it uses commit 0 and commit 10; therefore we should delete commits [1, 8]
            fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration()),
                new PrimaryTermAndGeneration(primaryTerm, firstCommit.getGeneration()),
                new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration())
            );

            var expectedDeletedCommits = initialCommits.stream()
                .map(commit -> staleCommit(shardId, commit))
                .filter(commit -> commit.primaryTermAndGeneration().generation() != firstCommit.getGeneration())
                .collect(Collectors.toSet());
            // respondWithUsedCommitsToUploadNotify completes the uploaded-commit-notification listener synchronously, but the
            // overall in-use-commits processing (and therefore the stale-commit deletions) can complete asynchronously. See
            // StatelessCommitNotificationPublisher#sendNewUploadedCommitNotificationAndFetchInUseCommits.
            assertBusy(() -> assertThat(deletedCommits, equalTo(expectedDeletedCommits)));
        }
    }

    public void testOldCommitsAreRetainedIfIndexShardUseThem() throws Exception {
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                assert stateRef.get() != null;
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }

            @Override
            protected long getPrimaryTerm() {
                return primaryTerm;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            stateRef.set(state);

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(10);
            var firstCommit = initialCommits.get(0);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
                commitService.ensureMaxGenerationToUploadForFlush(shardId, initialCommit.getGeneration());
                waitUntilBCCIsUploaded(commitService, shardId, initialCommit.getGeneration());
            }

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            commitService.onCommitCreation(mergedCommit);

            for (StatelessCommitRef indexCommit : initialCommits) {
                commitService.markCommitDeleted(shardId, indexCommit.getGeneration());
            }

            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            // Commits 0-9 are still used by the indexing shard
            // therefore we should retain them even if the indexing node/lucene has deleted them
            assertThat(deletedCommits, empty());

            // Now the index shard, report that it no longer uses commits [1;9] and they should be deleted
            commitService.getIndexEngineLocalReaderListenerForShard(shardId)
                .onLocalReaderClosed(
                    initialCommits.get(initialCommits.size() - 1).getGeneration(),
                    Set.of(getPrimaryTermAndGenerationForCommit(firstCommit), getPrimaryTermAndGenerationForCommit(mergedCommit))
                );

            var expectedDeletedCommits = initialCommits.stream()
                .map(commit -> staleCommit(shardId, commit))
                .filter(commit -> commit.primaryTermAndGeneration().generation() != firstCommit.getGeneration())
                .collect(Collectors.toSet());
            // the external reader notification and thus delete can go on after the upload completed.
            assertBusy(() -> assertThat(deletedCommits, equalTo(expectedDeletedCommits)));
        }
    }

    public void testRetainedCommitsAreReleasedAfterANodeIsUnassigned() throws Exception {
        Set<PrimaryTermAndGeneration> uploadedCommits = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                assert stateRef.get() != null;
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }

            @Override
            protected long getPrimaryTerm() {
                return primaryTerm;
            }

            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING.getKey(), TimeValue.timeValueMillis(20))
                    .put(SHARD_INACTIVITY_DURATION_TIME_SETTING.getKey(), TimeValue.timeValueMillis(1))
                    .build();
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            testHarness.commitService.addConsumerForNewUploadedBcc(
                testHarness.shardId,
                uploadedBccInfo -> uploadedCommits.add(uploadedBccInfo.uploadedBcc().primaryTermAndGeneration())
            );

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(state);
            String searchNodeId = state.routingTable().shardRoutingTable(shardId).assignedUnpromotableShards().get(0).currentNodeId();
            fakeSearchNode.setSearchDiscoveryNode(state.getNodes().get(searchNodeId));

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(10);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
                fakeSearchNode.respondWithUsedCommits(
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration()),
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration())
                );
            }
            PrimaryTermAndGeneration lastInitialCommit = new PrimaryTermAndGeneration(
                primaryTerm,
                initialCommits.get(initialCommits.size() - 1).getGeneration()
            );
            commitService.ensureMaxGenerationToUploadForFlush(shardId, lastInitialCommit.generation());
            waitUntilBCCIsUploaded(commitService, shardId, lastInitialCommit.generation());

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            PrimaryTermAndGeneration mergePTG = new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration());
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            markDeletedAndLocalUnused(List.of(mergedCommit), initialCommits, commitService, shardId);

            assertThat(deletedCommits, empty());

            // The search node is still using commit 9 and the merged commit; therefore we should keep all commits around
            fakeSearchNode.respondWithUsedCommitsToUploadNotify(mergePTG, lastInitialCommit, mergePTG);

            assertThat(deletedCommits, empty());

            var unassignedSearchShard = shardRoutingBuilder(shardId, null, false, ShardRoutingState.UNASSIGNED).withRole(
                ShardRouting.Role.SEARCH_ONLY
            ).build();

            var clusterStateWithUnassignedSearchShard = ClusterState.builder(state)
                .routingTable(
                    RoutingTable.builder()
                        .add(
                            IndexRoutingTable.builder(shardId.getIndex())
                                .addShard(state.routingTable().shardRoutingTable(shardId).primaryShard())
                                .addShard(unassignedSearchShard)
                        )
                        .build()
                )
                .build();

            // Once the search shard is removed from the search node below, the search node should return no in-use commits for any
            // NewCommitNotification request's generation.
            fakeSearchNode.doNotReturnCommitsOnNewNotification(true);

            logger.info("Releasing old commits, current commit generation is " + mergedCommit.getGeneration());
            commitService.clusterChanged(new ClusterChangedEvent("unassigned search shard", clusterStateWithUnassignedSearchShard, state));

            // The ShardInactivityMonitor will take a moment to run after the clusterChanged event, per the
            // SHARD_INACTIVITY_MONITOR_INTERVAL_TIME_SETTING and SHARD_INACTIVITY_DURATION_TIME_SETTING settings.
            assertBusy(() -> {
                var expectedDeletedCommits = uploadedCommits.stream()
                    .filter(ptg -> mergePTG.equals(ptg) == false)
                    .map(p -> new StaleCompoundCommit(shardId, p, primaryTerm))
                    .collect(Collectors.toSet());
                assertThat(deletedCommits, equalTo(expectedDeletedCommits));
            });
        }
    }

    public void testOutOfOrderNewCommitNotifications() throws Exception {
        Set<StaleCompoundCommit> deletedCommits = Collections.synchronizedSet(new HashSet<>(2));
        var deletedCommitsLatch = new CountDownLatch(2);

        var fakeSearchNode = new FakeSearchNode(threadPool);
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
                deletedCommitsLatch.countDown();
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                assert stateRef.get() != null;
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }

            @Override
            protected long getPrimaryTerm() {
                return primaryTerm;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(state);

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(2);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
                commitService.ensureMaxGenerationToUploadForFlush(shardId, initialCommit.getGeneration());
                waitUntilBCCIsUploaded(commitService, shardId, initialCommit.getGeneration());
            }

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            markDeletedAndLocalUnused(List.of(mergedCommit), initialCommits, commitService, shardId);

            assertThat(deletedCommits, empty());

            // The search shard is using the latest commit, but there are concurrent in-flight notifications
            fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration()),
                new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration())
            );

            if (randomBoolean()) {
                commitService.markCommitDeleted(shardId, mergedCommit.getGeneration());
            }

            for (StatelessCommitRef initialCommit : initialCommits) {
                fakeSearchNode.respondWithUsedCommits(
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration()),
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration())
                );
            }

            // There were multiple in-flight new commit notification responses, but the notification filter by generation should ensure
            // we still delete all initial files.
            safeAwait(deletedCommitsLatch);
            assertThat(deletedCommits, equalTo(staleCommits(initialCommits, shardId)));
        }
    }

    public void testCommitsAreReleasedImmediatelyAfterDeletionWhenThereAreZeroReplicas() throws Exception {
        Set<PrimaryTermAndGeneration> uploadedCommits = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                assert stateRef.get() != null;
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return new NoOpNodeClient(threadPool) {
                    @Override
                    @SuppressWarnings("unchecked")
                    public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                        ActionType<Response> action,
                        Request request,
                        ActionListener<Response> listener
                    ) {
                        ((ActionListener<NewCommitNotificationResponse>) listener).onResponse(new NewCommitNotificationResponse(Set.of()));
                    }
                };
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }

            @Override
            protected long getPrimaryTerm() {
                return primaryTerm;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            testHarness.commitService.addConsumerForNewUploadedBcc(
                testHarness.shardId,
                uploadedBccInfo -> uploadedCommits.add(uploadedBccInfo.uploadedBcc().primaryTermAndGeneration())
            );

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            stateRef.set(state);

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(2);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
            }

            commitService.ensureMaxGenerationToUploadForFlush(shardId, initialCommits.get(initialCommits.size() - 1).getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, initialCommits.get(initialCommits.size() - 1).getGeneration());

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            PrimaryTermAndGeneration mergePTG = new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration());
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            markDeletedAndLocalUnused(List.of(mergedCommit), initialCommits, commitService, shardId);

            var expectedDeletedCommits = uploadedCommits.stream()
                .filter(ptg -> mergePTG.equals(ptg) == false)
                .map(p -> new StaleCompoundCommit(shardId, p, primaryTerm))
                .collect(Collectors.toSet());
            assertBusy(() -> assertThat(deletedCommits, is(equalTo(expectedDeletedCommits))));
        }
    }

    public void testCommitsAreSuccessfullyInitializedAfterRecovery() throws Exception {
        Set<PrimaryTermAndGeneration> uploadedCommits = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            testHarness.commitService.addConsumerForNewUploadedBcc(
                testHarness.shardId,
                uploadedBccInfo -> uploadedCommits.add(uploadedBccInfo.uploadedBcc().primaryTermAndGeneration())
            );

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(state);

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(10);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
                fakeSearchNode.respondWithUsedCommits(
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration()),
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration())
                );
            }

            StatelessCommitRef recoveryCommit = initialCommits.get(initialCommits.size() - 1);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, recoveryCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, recoveryCommit.getGeneration());

            var indexingShardState = readIndexingShardState(testHarness, primaryTerm);

            testHarness.commitService.closeShard(testHarness.shardId);
            testHarness.commitService.unregister(testHarness.shardId);

            testHarness.commitService.register(
                testHarness.shardId,
                primaryTerm,
                () -> false,
                () -> MappingLookup.EMPTY,
                (checkpoint, gcpListener, timeout) -> {
                    gcpListener.accept(Long.MAX_VALUE, null);
                },
                () -> {}
            );
            testHarness.commitService.markRecoveredBcc(
                testHarness.shardId,
                indexingShardState.latestCommit(),
                indexingShardState.otherBlobs(),
                Collections.emptyIterator()
            );

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            PrimaryTermAndGeneration mergePTG = new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration());
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            assert recoveryCommit.getGeneration() == indexingShardState.latestCommit().lastCompoundCommit().generation();
            commitService.markCommitDeleted(shardId, recoveryCommit.getGeneration());
            commitService.getIndexEngineLocalReaderListenerForShard(shardId)
                .onLocalReaderClosed(recoveryCommit.getGeneration(), Set.of(getPrimaryTermAndGenerationForCommit(mergedCommit)));

            // The search node is still using commit 9, that contains references to all previous commits;
            // therefore we should retain all commits.
            assertThat(deletedCommits, empty());

            fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration()),
                new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration())
            );

            var expectedDeletedCommits = uploadedCommits.stream()
                .filter(ptg -> mergePTG.equals(ptg) == false)
                .map(p -> new StaleCompoundCommit(shardId, p, primaryTerm))
                .collect(Collectors.toSet());
            assertBusy(() -> assertThat(deletedCommits, equalTo(expectedDeletedCommits)));
        }
    }

    /**
     * This test verifies only that the operation can complete successfully.
     *
     * For 50K, it runs in &lt; 1min and successfully at 100MB heap. At 100K, it also succeeds, but takes 4 mins.
     */
    public void testLargeRecovery() throws IOException {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            var shardId = testHarness.shardId;
            StatelessCompoundCommit recoveredCommit = new StatelessCompoundCommit(
                shardId,
                new PrimaryTermAndGeneration(2L, 1L),
                1L,
                "xx",
                Map.of(
                    "segments_2",
                    new BlobLocation(new BccBlob(BccBlob.blobNameFromGeneration(1), new PrimaryTermAndGeneration(2, 1)), 12, 12)
                ),
                10,
                Set.of("segments_2"),
                0L,
                InternalFilesReplicatedRanges.EMPTY,
                Map.of(),
                null
            );
            int count = rarely() ? 50000 : 10000;
            var unreferencedFiles = IntStream.range(1, count)
                .mapToObj(i -> new BccBlob(BccBlob.blobNameFromGeneration(i), new PrimaryTermAndGeneration(1, i)))
                .collect(Collectors.toSet());
            testHarness.commitService.markRecoveredBcc(
                testHarness.shardId,
                new BatchedCompoundCommit(recoveredCommit.primaryTermAndGeneration(), List.of(recoveredCommit)),
                unreferencedFiles,
                Collections.emptyIterator()
            );
        }
    }

    /**
     * A recovered commit may reference generational files that are stored in older BCCs than the recovered one. Each such file must be
     * tracked by the blob that stores it, since this node reads the file from there until Lucene deletes it, and the recovered blob must
     * keep those older blobs alive until the recovered commit is deleted locally.
     */
    public void testGenerationalFilesOfRecoveredCommitAreTrackedByTheBlobStoringThem() throws Exception {
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;

            // BCC 2 stores the core files of segment _0, BCC 3 stores a generational file of that segment, BCC 4 is not referenced by the
            // recovered commit and BCC 5 is the recovered one, storing the commit point and a generational file of its own.
            var bcc2 = new PrimaryTermAndGeneration(primaryTerm, 2L);
            var bcc3 = new PrimaryTermAndGeneration(primaryTerm, 3L);
            var bcc4 = new PrimaryTermAndGeneration(primaryTerm, 4L);
            var bcc5 = new PrimaryTermAndGeneration(primaryTerm, 5L);
            var recoveredCommit = new StatelessCompoundCommit(
                shardId,
                bcc5,
                1L,
                "xx",
                Map.of(
                    "_0.cfs",
                    blobLocation(bcc2, 0L, 100L),
                    "_0_1.liv",
                    blobLocation(bcc3, 0L, 10L),
                    "_1.cfs",
                    blobLocation(bcc5, 0L, 100L),
                    "_1_1.liv",
                    blobLocation(bcc5, 100L, 10L),
                    "segments_5",
                    blobLocation(bcc5, 110L, 20L)
                ),
                130L,
                Set.of("_1.cfs", "_1_1.liv", "segments_5"),
                0L,
                InternalFilesReplicatedRanges.EMPTY,
                Map.of(),
                null
            );
            commitService.markRecoveredBcc(
                shardId,
                new BatchedCompoundCommit(bcc5, List.of(recoveredCommit)),
                Set.of(new BccBlob(bcc2), new BccBlob(bcc3), new BccBlob(bcc4)),
                Collections.emptyIterator()
            );

            // A newer commit that references none of the recovered blobs is notified while no search shard is assigned, which releases
            // the external readers of all recovered blobs, and the local reader of the recovered commit is closed. Only the unreferenced
            // blob is released: the other blobs are kept by the recovered commit, which is not deleted locally yet, and by the
            // generational files they store.
            commitService.getSafe(shardId).updateUnpromotableShardAssignedNodes(Set.of(), 6L, Set.of());
            commitService.getIndexEngineLocalReaderListenerForShard(shardId).onLocalReaderClosed(bcc5.generation(), Set.of());
            assertBusy(() -> assertThat(deletedCommits, equalTo(Set.of(staleCommit(shardId, bcc4)))));
            assertThat(commitService.getBlobLocation(shardId, "_0_1.liv").getBatchedCompoundCommitTermAndGeneration(), equalTo(bcc3));

            // Deleting the recovered commit locally releases the blobs it references, except the one storing the still open generational
            // file. The recovered blob itself is kept by the generational file it stores.
            commitService.markCommitDeleted(shardId, bcc5.generation());
            assertBusy(() -> assertThat(deletedCommits, equalTo(Set.of(staleCommit(shardId, bcc4), staleCommit(shardId, bcc2)))));
            assertThat(commitService.getBlobLocation(shardId, "_0_1.liv").getBatchedCompoundCommitTermAndGeneration(), equalTo(bcc3));

            // Each blob is released once Lucene deletes the generational file it stores
            commitService.onGenerationalFileDeletion(shardId, "_1_1.liv");
            assertBusy(
                () -> assertThat(
                    deletedCommits,
                    equalTo(Set.of(staleCommit(shardId, bcc4), staleCommit(shardId, bcc2), staleCommit(shardId, bcc5)))
                )
            );
            assertThat(commitService.getBlobLocation(shardId, "_0_1.liv").getBatchedCompoundCommitTermAndGeneration(), equalTo(bcc3));

            commitService.onGenerationalFileDeletion(shardId, "_0_1.liv");
            assertBusy(
                () -> assertThat(
                    deletedCommits,
                    equalTo(
                        Set.of(
                            staleCommit(shardId, bcc4),
                            staleCommit(shardId, bcc2),
                            staleCommit(shardId, bcc5),
                            staleCommit(shardId, bcc3)
                        )
                    )
                )
            );
            assertThat(commitService.getBlobLocation(shardId, "_0_1.liv"), nullValue());
        }
    }

    /**
     * When the copy policy does not copy a generational file forward, the commits that still use the file reference it from the blob
     * storing it, so the blobs storing those commits must keep that blob alive, like they do for any other referenced file. This matters
     * once the blob storing the file is no longer kept alive by its own commits, its readers or the file itself: the file location must
     * remain known for as long as a local commit references the file.
     */
    public void testBlobsStoringGenerationalFilesNotCopiedForwardAreReferencedByLaterBlobs() throws Exception {
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }

            @Override
            protected StatelessCommitService createCommitService() {
                return new StatelessCommitService(
                    nodeSettings,
                    clusterService,
                    objectStoreService,
                    indicesService,
                    () -> clusterService.localNode().getEphemeralId(),
                    this::getShardRoutingTable,
                    clusterService.threadPool(),
                    client,
                    commitCleaner,
                    sharedCacheService,
                    warmingService,
                    telemetryProvider,
                    featureService
                ) {
                    @Override
                    protected GenerationalFilesCopyPolicy generationalFilesCopyPolicy(
                        ToLongFunction<PrimaryTermAndGeneration> blobLengths
                    ) {
                        // never copy generational files forward
                        return referencedFiles -> Set.of();
                    }
                };
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;

            // Commit 0 adds segment _0, commit 1 deletes a document of it and adds its live docs file, commit 2 adds segment _1, commit 3
            // deletes a document of it and adds its live docs file, and commit 4 adds segment _2. Each commit is uploaded in its own BCC.
            var commits = testHarness.generateCommitsAlternatingAddsAndDeletes(5);
            var bccs = new ArrayList<PrimaryTermAndGeneration>();
            for (var commit : commits) {
                commitService.onCommitCreation(commit);
                commitService.ensureMaxGenerationToUploadForFlush(shardId, commit.getGeneration());
                waitUntilBCCIsUploaded(commitService, shardId, commit.getGeneration());
                bccs.add(new PrimaryTermAndGeneration(primaryTerm, commit.getGeneration()));
            }
            // No search shard is assigned: let the notification of a newer generation release the external readers of all blobs
            flushThreadPoolExecutor(testHarness.threadPool, StatelessThreadPools.SHARD_WRITE_THREAD_POOL);
            commitService.getSafe(shardId).updateUnpromotableShardAssignedNodes(Set.of(), bccs.getLast().generation() + 1L, Set.of());

            var liveDocsFileOfSegment0 = commits.get(1)
                .getAdditionalFiles()
                .stream()
                .filter(StatelessCompoundCommit::isGenerationalFile)
                .collect(Collectors.toSet());
            var liveDocsFileOfSegment1 = commits.get(3)
                .getAdditionalFiles()
                .stream()
                .filter(StatelessCompoundCommit::isGenerationalFile)
                .collect(Collectors.toSet());
            assertThat(liveDocsFileOfSegment0, hasSize(1));
            assertThat(liveDocsFileOfSegment1, hasSize(1));
            var segment0LiveDocs = liveDocsFileOfSegment0.iterator().next();

            // The live docs file of segment _0 is stored in BCC 1 only and referenced from there by the later commits
            assertThat(
                commitService.getBlobLocation(shardId, segment0LiveDocs).getBatchedCompoundCommitTermAndGeneration(),
                equalTo(bccs.get(1))
            );
            assertThat(
                returnInternalFiles(testHarness, List.of(blobNameFromGeneration(bccs.get(1).generation()))),
                hasItem(segment0LiveDocs)
            );
            for (int i = 2; i < bccs.size(); i++) {
                assertThat(commits.get(i).getCommitFiles(), hasItem(segment0LiveDocs));
                assertThat(
                    returnInternalFiles(testHarness, List.of(blobNameFromGeneration(bccs.get(i).generation()))),
                    not(hasItem(segment0LiveDocs))
                );
            }

            // Close all local readers and delete commits 0 to 2 locally. BCC 1 is now kept alive by the live docs file it stores and by
            // the blobs of commits 3 and 4 that reference the file. Every other blob is referenced by commit 3 or 4 too.
            markLocalUnused(List.of(), commits, commitService, shardId);
            for (int i = 0; i < 3; i++) {
                commitService.markCommitDeleted(shardId, commits.get(i).getGeneration());
            }
            flushThreadPoolExecutor(testHarness.threadPool, StatelessThreadPools.SHARD_WRITE_THREAD_POOL);
            assertThat(deletedCommits, empty());

            // Lucene would not delete the live docs file while commits 3 and 4 reference it: the deletion is simulated to verify that
            // the blobs of commits 3 and 4 alone keep BCC 1 and the file location alive.
            commitService.onGenerationalFileDeletion(shardId, segment0LiveDocs);
            flushThreadPoolExecutor(testHarness.threadPool, StatelessThreadPools.SHARD_WRITE_THREAD_POOL);
            assertThat(deletedCommits, empty());
            assertThat(
                commitService.getBlobLocation(shardId, segment0LiveDocs).getBatchedCompoundCommitTermAndGeneration(),
                equalTo(bccs.get(1))
            );

            // Deleting commit 3 locally releases the blobs it references, but commit 4 references them all
            commitService.markCommitDeleted(shardId, commits.get(3).getGeneration());
            flushThreadPoolExecutor(testHarness.threadPool, StatelessThreadPools.SHARD_WRITE_THREAD_POOL);
            assertThat(deletedCommits, empty());

            // Deleting commit 4 locally releases every blob, except BCC 3 which stores the still open live docs file of segment _1
            commitService.markCommitDeleted(shardId, commits.get(4).getGeneration());
            assertBusy(
                () -> assertThat(
                    deletedCommits,
                    equalTo(
                        Set.of(
                            staleCommit(shardId, bccs.get(0)),
                            staleCommit(shardId, bccs.get(1)),
                            staleCommit(shardId, bccs.get(2)),
                            staleCommit(shardId, bccs.get(4))
                        )
                    )
                )
            );
            assertThat(commitService.getBlobLocation(shardId, segment0LiveDocs), nullValue());

            commitService.onGenerationalFileDeletion(shardId, liveDocsFileOfSegment1.iterator().next());
            assertBusy(
                () -> assertThat(deletedCommits, equalTo(bccs.stream().map(bcc -> staleCommit(shardId, bcc)).collect(Collectors.toSet())))
            );
        }
    }

    /// Generational files are copied forward from a blob that only they keep alive when the ratio setting allows it. Later commits
    /// reference the copy while local readers keep the original location.
    public void testGenerationalFilesCompactionFollowsTheRatioSetting() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            // Commit 0 adds segment _0, commit 1 deletes a document of it and adds its live docs file, commit 2 adds segment _1, commit 3
            // deletes a document of it and adds its live docs file, and commit 4 adds segment _2. Each commit is uploaded in its own BCC.
            var commits = testHarness.generateCommitsAlternatingAddsAndDeletes(5);
            var segment0LiveDocs = generationalFileAddedBy(commits.get(1));
            var segment1LiveDocs = generationalFileAddedBy(commits.get(3));

            // The blob of commit 1 stores only the live docs file of segment _0, but the ratio does not let it be copied forward
            setGenerationalFilesCompactionRatio(testHarness, NEVER_COMPACT_RATIO);
            for (int i = 0; i < 3; i++) {
                uploadInOwnBcc(testHarness, commits.get(i));
            }
            var commit2 = readFirstCompoundCommit(testHarness, commits.get(2).getGeneration());
            assertThat(commit2.internalFiles(), equalTo(commits.get(2).getAdditionalFiles()));
            assertThat(blobGeneration(commit2, segment0LiveDocs), equalTo(commits.get(1).getGeneration()));

            // The blob of commit 3 is the first one to copy the file forward now that the ratio is satisfied, and the commit references
            // the copy. The blob of commit 2 stores segment _1, so generational files alone do not keep it alive and nothing is copied
            // from it.
            setGenerationalFilesCompactionRatio(testHarness, 0.0d);
            uploadInOwnBcc(testHarness, commits.get(3));
            var commit3 = readFirstCompoundCommit(testHarness, commits.get(3).getGeneration());
            assertThat(commit3.internalFiles(), equalTo(Sets.union(commits.get(3).getAdditionalFiles(), Set.of(segment0LiveDocs))));
            assertThat(blobGeneration(commit3, segment0LiveDocs), equalTo(commits.get(3).getGeneration()));
            // Local readers keep reading the file from the blob that first stored it
            assertThat(readerBlobGeneration(testHarness, segment0LiveDocs), equalTo(commits.get(1).getGeneration()));

            // The blob of commit 3 is now kept alive only by the two live docs files, which the next commit copies forward from it
            // (ratio 0) and references in the new blob
            uploadInOwnBcc(testHarness, commits.get(4));
            var commit4 = readFirstCompoundCommit(testHarness, commits.get(4).getGeneration());
            assertThat(
                commit4.internalFiles(),
                equalTo(Sets.union(commits.get(4).getAdditionalFiles(), Set.of(segment0LiveDocs, segment1LiveDocs)))
            );
            assertThat(blobGeneration(commit4, segment0LiveDocs), equalTo(commits.get(4).getGeneration()));
            assertThat(blobGeneration(commit4, segment1LiveDocs), equalTo(commits.get(4).getGeneration()));
            assertThat(readerBlobGeneration(testHarness, segment0LiveDocs), equalTo(commits.get(1).getGeneration()));
            assertThat(readerBlobGeneration(testHarness, segment1LiveDocs), equalTo(commits.get(3).getGeneration()));
        }
    }

    /// Until every node of the cluster tracks generational files in the blob storing them, every generational file is copied forward
    /// regardless of the ratio setting, as older nodes expect to find them in the blob they recover.
    public void testGenerationalFilesAreAllCopiedUntilEveryNodeSupportsMultipleBccs() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            var commits = testHarness.generateCommitsAlternatingAddsAndDeletes(4);
            var segment0LiveDocs = generationalFileAddedBy(commits.get(1));
            setGenerationalFilesCompactionRatio(testHarness, NEVER_COMPACT_RATIO);

            // The local node does not declare the feature in the cluster state
            var localNodeId = testHarness.clusterService.localNode().getId();
            setNodeFeatures(testHarness, Map.of(localNodeId, Set.of()));
            for (int i = 0; i < 3; i++) {
                uploadInOwnBcc(testHarness, commits.get(i));
            }
            var commit2 = readFirstCompoundCommit(testHarness, commits.get(2).getGeneration());
            assertThat(commit2.internalFiles(), hasItem(segment0LiveDocs));
            assertThat(blobGeneration(commit2, segment0LiveDocs), equalTo(commits.get(2).getGeneration()));

            // Once every node supports it, the ratio decides again and the commit references the latest copy
            setNodeFeatures(testHarness, Map.of(localNodeId, testHarness.featureService.getNodeFeatures().keySet()));
            uploadInOwnBcc(testHarness, commits.get(3));
            var commit3 = readFirstCompoundCommit(testHarness, commits.get(3).getGeneration());
            assertThat(commit3.internalFiles(), not(hasItem(segment0LiveDocs)));
            assertThat(blobGeneration(commit3, segment0LiveDocs), equalTo(commits.get(2).getGeneration()));
            assertThat(readerBlobGeneration(testHarness, segment0LiveDocs), equalTo(commits.get(1).getGeneration()));
        }
    }

    /// The commit of a relocation handoff starts a new VBCC that stores every generational file, whatever the ratio setting says, so
    /// that the relocation target does not depend on older blobs for them.
    public void testRelocationHandoffCommitStoresAllGenerationalFiles() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            var commits = testHarness.generateCommitsAlternatingAddsAndDeletes(5);
            var segment0LiveDocs = generationalFileAddedBy(commits.get(1));
            var segment1LiveDocs = generationalFileAddedBy(commits.get(3));
            setGenerationalFilesCompactionRatio(testHarness, NEVER_COMPACT_RATIO);
            uploadInOwnBcc(testHarness, commits.get(0));
            uploadInOwnBcc(testHarness, commits.get(1));

            // Commit 2 opens a VBCC that is still accepting commits when the relocation handoff starts
            commitService.onCommitCreation(commits.get(2));
            assertThat(
                commitService.getCurrentVirtualBcc(shardId).getPrimaryTermAndGeneration().generation(),
                equalTo(commits.get(2).getGeneration())
            );
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            var uploadBoundListener = new SubscribableListener<Long>();
            commitService.installUploadBoundListener(testHarness.indexShard, uploadBoundListener);

            // The handoff flush commit freezes that VBCC and starts one storing all generational files
            commitService.onCommitCreation(commits.get(3));
            var handoffVirtualBcc = commitService.getCurrentVirtualBcc(shardId);
            assertThat(handoffVirtualBcc.getPrimaryTermAndGeneration().generation(), equalTo(commits.get(3).getGeneration()));
            assertThat(handoffVirtualBcc.getInternalLocations().keySet(), hasItems(segment0LiveDocs, segment1LiveDocs));
            waitUntilBCCIsUploaded(commitService, shardId, commits.get(2).getGeneration());
            assertThat(
                readFirstCompoundCommit(testHarness, commits.get(2).getGeneration()).internalFiles(),
                equalTo(commits.get(2).getAdditionalFiles())
            );

            var markedRelocating = new PlainActionFuture<Void>();
            var handoffListener = commitService.markRelocating(shardId, commits.get(3).getGeneration(), markedRelocating);
            markedRelocating.actionGet();
            assertThat(safeAwait(uploadBoundListener, TimeValue.ZERO), equalTo(commits.get(3).getGeneration()));
            var commit3 = readFirstCompoundCommit(testHarness, commits.get(3).getGeneration());
            assertThat(commit3.internalFiles(), equalTo(Sets.union(commits.get(3).getAdditionalFiles(), Set.of(segment0LiveDocs))));
            assertThat(blobGeneration(commit3, segment0LiveDocs), equalTo(commits.get(3).getGeneration()));

            // A merge commit during the handoff is above the upload bound, but its VBCC still stores all generational files
            commitService.onCommitCreation(commits.get(4));
            var mergeVirtualBcc = commitService.getCurrentVirtualBcc(shardId);
            assertThat(mergeVirtualBcc.getPrimaryTermAndGeneration().generation(), equalTo(commits.get(4).getGeneration()));
            assertThat(mergeVirtualBcc.getInternalLocations().keySet(), hasItems(segment0LiveDocs, segment1LiveDocs));

            handoffListener.onResponse(null);
        }
    }

    /// A hollow commit stores every generational file, whatever the ratio setting says, so that the node that un-hollows the shard does
    /// not depend on older blobs for them.
    public void testHollowCommitStoresAllGenerationalFiles() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            var commits = testHarness.generateCommitsAlternatingAddsAndDeletes(4);
            var segment0LiveDocs = generationalFileAddedBy(commits.get(1));
            var segment1LiveDocs = generationalFileAddedBy(commits.get(3));
            setGenerationalFilesCompactionRatio(testHarness, NEVER_COMPACT_RATIO);
            uploadInOwnBcc(testHarness, commits.get(0));
            uploadInOwnBcc(testHarness, commits.get(1));

            // Commit 2 opens a VBCC that is still accepting commits when the shard is hollowed
            commitService.onCommitCreation(commits.get(2));
            assertThat(
                commitService.getCurrentVirtualBcc(shardId).getPrimaryTermAndGeneration().generation(),
                equalTo(commits.get(2).getGeneration())
            );

            // The hollow commit freezes that VBCC and starts one storing all generational files
            uploadInOwnBcc(testHarness, hollow(commits.get(3)));
            assertThat(
                readFirstCompoundCommit(testHarness, commits.get(2).getGeneration()).internalFiles(),
                equalTo(commits.get(2).getAdditionalFiles())
            );
            var commit3 = readFirstCompoundCommit(testHarness, commits.get(3).getGeneration());
            assertThat(commit3.internalFiles(), equalTo(Sets.union(commits.get(3).getAdditionalFiles(), Set.of(segment0LiveDocs))));
            assertThat(blobGeneration(commit3, segment0LiveDocs), equalTo(commits.get(3).getGeneration()));
            assertThat(blobGeneration(commit3, segment1LiveDocs), equalTo(commits.get(3).getGeneration()));
        }
    }

    public void testUnreferencedCommitsAreReleasedAfterRecovery() throws Exception {
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(state);

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(10);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
                commitService.ensureMaxGenerationToUploadForFlush(shardId, initialCommit.getGeneration());
                waitUntilBCCIsUploaded(commitService, shardId, initialCommit.getGeneration());
                fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration()),
                    new PrimaryTermAndGeneration(primaryTerm, initialCommit.getGeneration())
                );
            }

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                new PrimaryTermAndGeneration(primaryTerm, mergedCommit.getGeneration()),
                new PrimaryTermAndGeneration(primaryTerm, mergedCommit.getGeneration())
            );

            testHarness.commitService.closeShard(testHarness.shardId);
            testHarness.commitService.unregister(testHarness.shardId);

            var indexingShardState = readIndexingShardState(testHarness, primaryTerm);

            testHarness.commitService.register(
                testHarness.shardId,
                primaryTerm,
                () -> false,
                () -> MappingLookup.EMPTY,
                (checkpoint, gcpListener, timeout) -> {
                    gcpListener.accept(Long.MAX_VALUE, null);
                },
                () -> {}
            );
            testHarness.commitService.markRecoveredBcc(
                testHarness.shardId,
                indexingShardState.latestCommit(),
                indexingShardState.otherBlobs(),
                Collections.emptyIterator()
            );

            StatelessCommitRef recoveryCommit = mergedCommit;
            assert recoveryCommit.getGeneration() == indexingShardState.latestCommit().lastCompoundCommit().generation();

            // The search node is still using commit 9, that contains references to all previous commits;
            // therefore we should retain all commits.
            assertThat(deletedCommits, empty());

            StatelessCommitRef newCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            StatelessCommitRef retainedBySearch = initialCommits.get(1);
            commitService.onCommitCreation(newCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, newCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, newCommit.getGeneration());
            fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                new PrimaryTermAndGeneration(primaryTerm, newCommit.getGeneration()),
                new PrimaryTermAndGeneration(primaryTerm, newCommit.getGeneration()),
                new PrimaryTermAndGeneration(primaryTerm, retainedBySearch.getGeneration())
            );

            // Retaining the second commit by the search node will retain the second AND first commit
            var expectedDeletedCommits = initialCommits.stream()
                .filter(
                    ref -> ref.getGeneration() != retainedBySearch.getGeneration()
                        && ref.getGeneration() != retainedBySearch.getGeneration() - 1
                )
                .map(commit -> staleCommit(shardId, commit))
                .collect(Collectors.toSet());
            // The uploaded commit notification is sent via
            // StatelessCommitNotificationPublisher#sendNewUploadedCommitNotificationAndFetchInUseCommits which has two parts
            // as the method name indicates (1) sending the notification and (2) fetching in-use commits.
            // Though the above respondWithUsedCommitsToUploadNotify call completes the listener for uploaded commit notification
            // Synchronously, the fetching in-use commits listener may have not been completed by then. In this case, the overall
            // process for processing CommitsInUse becomes Async which means the commits deletion may _not_ have happened
            // when respondWithUsedCommitsToUploadNotify returns. Hence, we need wrap the below assertion with assertBusy.
            assertBusy(() -> assertThat(deletedCommits, equalTo(expectedDeletedCommits)));

            commitService.markCommitDeleted(shardId, recoveryCommit.getGeneration());
            commitService.getIndexEngineLocalReaderListenerForShard(shardId)
                .onLocalReaderClosed(recoveryCommit.getGeneration(), Set.of(getPrimaryTermAndGenerationForCommit(newCommit)));
            HashSet<StaleCompoundCommit> newDeleted = new HashSet<>(expectedDeletedCommits);
            newDeleted.add(staleCommit(shardId, recoveryCommit));
            // markCommitDeleted and onLocalReaderClosed release the recovery commit's local references synchronously, but the commit is
            // only deleted once its search-node (external reader) reference has also been released. That release happens asynchronously as
            // part of the commit-in-use processing described above, so the deletion may not have been recorded yet when we reach here.
            // Wrap in assertBusy for the same reason as the assertion above.
            assertBusy(() -> assertThat(deletedCommits, equalTo(newDeleted)));
        }
    }

    public void testRegisterUnpromotableRecovery() throws Exception {
        Set<PrimaryTermAndGeneration> uploadedCommits = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        AtomicBoolean activateSearchNode = new AtomicBoolean();
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return new NoOpNodeClient(threadPool) {
                    @Override
                    @SuppressWarnings("unchecked")
                    public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                        ActionType<Response> action,
                        Request request,
                        ActionListener<Response> listener
                    ) {
                        if (activateSearchNode.get()) {
                            fakeSearchNode.doExecute(action, request, listener);
                        } else {
                            assert action == TransportNewCommitNotificationAction.TYPE : "Unexpected ActionType: " + action;
                            ((ActionListener<NewCommitNotificationResponse>) listener).onResponse(
                                new NewCommitNotificationResponse(Set.of())
                            );
                        }
                    }
                };
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;

            ClusterState stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            stateRef.set(stateWithNoSearchShards);
            testHarness.commitService.addConsumerForNewUploadedBcc(
                testHarness.shardId,
                uploadedBccInfo -> uploadedCommits.add(uploadedBccInfo.uploadedBcc().primaryTermAndGeneration())
            );

            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(10);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
            }

            var commit = initialCommits.get(initialCommits.size() - 1);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, commit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, commit.getGeneration());

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            // The upload thread's sendNewUploadedCommitNotification may race with the state change
            // and send a TransportFetchShardCommitsInUseAction through fakeSearchNode, which needs
            // a DiscoveryNode to construct the response.
            var searchNodeId = state.getRoutingTable().shardRoutingTable(shardId).replicaShards().get(0).currentNodeId();
            fakeSearchNode.setSearchDiscoveryNode(state.getNodes().get(searchNodeId));
            stateRef.set(state);
            activateSearchNode.set(true);

            boolean clusterChangedFirst = randomBoolean();
            if (clusterChangedFirst) {
                commitService.clusterChanged(new ClusterChangedEvent("test", state, stateWithNoSearchShards));
            }
            PlainActionFuture<RegisterCommitResponse> registerFuture = new PlainActionFuture<>();
            commitService.registerCommitForUnpromotableRecovery(
                null,
                new PrimaryTermAndGeneration(commit.getPrimaryTerm(), commit.getGeneration()),
                shardId,
                state.getRoutingTable().shardRoutingTable(shardId).replicaShards().get(0).currentNodeId(),
                state,
                registerFuture
            );
            if (clusterChangedFirst == false) {
                assertThat(registerFuture.isDone(), is(false));
                commitService.clusterChanged(new ClusterChangedEvent("test", state, stateWithNoSearchShards));
            }
            PrimaryTermAndGeneration registeredCommit = registerFuture.actionGet().getCompoundCommit().primaryTermAndGeneration();
            assertThat(registeredCommit, equalTo(new PrimaryTermAndGeneration(commit.getPrimaryTerm(), commit.getGeneration())));

            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            markDeletedAndLocalUnused(List.of(mergedCommit), initialCommits, commitService, shardId);

            // The search node is still using commit 9, that contains references to all previous commits;
            // therefore we should retain all commits.
            assertThat(deletedCommits, empty());

            PrimaryTermAndGeneration mergePTG = new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration());
            fakeSearchNode.respondWithUsedCommitsToUploadNotify(mergePTG, mergePTG);

            var expectedDeletedCommits = uploadedCommits.stream()
                .filter(ptg -> mergePTG.equals(ptg) == false)
                .map(p -> new StaleCompoundCommit(shardId, p, primaryTerm))
                .collect(Collectors.toSet());
            assertBusy(
                () -> assertThat(
                    Sets.difference(deletedCommits, expectedDeletedCommits).toString(),
                    deletedCommits,
                    equalTo(expectedDeletedCommits)
                )
            );
        }
    }

    public void testAllCommitsAreDeletedWhenIndexIsDeleted() throws Exception {
        Set<PrimaryTermAndGeneration> uploadedCommits = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            testHarness.commitService.addConsumerForNewUploadedBcc(
                testHarness.shardId,
                uploadedBccInfo -> uploadedCommits.add(uploadedBccInfo.uploadedBcc().primaryTermAndGeneration())
            );

            var state = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(state);

            int numberOfCommits = randomIntBetween(1, 10);
            var initialCommits = testHarness.generateIndexCommits(numberOfCommits);
            var delayedNewCommitNotifications = randomSubsetOf(initialCommits);
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
                if (delayedNewCommitNotifications.contains(initialCommit) == false) {
                    PrimaryTermAndGeneration primaryTermAndGeneration = new PrimaryTermAndGeneration(
                        primaryTerm,
                        initialCommit.getGeneration()
                    );
                    fakeSearchNode.respondWithUsedCommits(primaryTermAndGeneration, primaryTermAndGeneration);
                }
            }

            commitService.ensureMaxGenerationToUploadForFlush(shardId, initialCommits.get(initialCommits.size() - 1).getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, initialCommits.get(initialCommits.size() - 1).getGeneration());

            // Wait for sending all new commit notification requests, to be able to respond to them.
            assertBusy(() -> {
                int notifications = 0;
                for (var notificationFuture : fakeSearchNode.generationPendingListeners.values()) {
                    // also wait for "new uploaded commit notification" request to be processed so that the search node is registered
                    // for all commits (in BlobReference.searchNodesRef) and the following deletion and unregister will be able to
                    // fully decref the BlobReference.
                    assertThat(notificationFuture.upload.isDone(), equalTo(true));
                    notifications++;
                }
                assertThat(notifications, equalTo(numberOfCommits));
            });

            logger.info("--> Deleting shard {}", shardId);
            commitService.markIndexDeleting(List.of(testHarness.shardId));
            testHarness.commitService.delete(testHarness.shardId);
            testHarness.commitService.closeShard(testHarness.shardId);
            testHarness.commitService.unregister(testHarness.shardId);

            for (StatelessCommitRef initialCommit : delayedNewCommitNotifications) {
                PrimaryTermAndGeneration primaryTermAndGeneration = new PrimaryTermAndGeneration(
                    primaryTerm,
                    initialCommit.getGeneration()
                );
                logger.info("--> Responding to new commit notification {}", primaryTermAndGeneration);
                fakeSearchNode.respondWithUsedCommits(primaryTermAndGeneration, primaryTermAndGeneration);
            }

            // All commits must be deleted
            var expectedDeletedCommits = uploadedCommits.stream()
                .map(p -> new StaleCompoundCommit(shardId, p, primaryTerm))
                .collect(Collectors.toSet());
            assertBusy(() -> assertThat(deletedCommits, is(expectedDeletedCommits)));
        }
    }

    /**
     * This test runs two concurrent threads to run indexing and search shard recoveries simultaneously. Cluster state changes are also
     * made to simulate real shard recoveries, adding and removing the search node from the cluster state around each shard recovery.
     *
     * The search node is mocked via canned TransportAction responses. Some coordination between threads is necessary so that the index
     * thread can generate new commits and the search thread can respond correctly to each {@link TransportNewCommitNotificationAction}.
     */
    public void testConcurrentIndexingAndSearchShardRecoveries() throws Exception {
        Set<PrimaryTermAndGeneration> uploadedCommits = Collections.newSetFromMap(new ConcurrentHashMap<>());
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        var commitCleaner = new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
            @Override
            protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                logger.info("deleting vbcc {}", staleCompoundCommit);
                deletedCommits.add(staleCompoundCommit);
            }
        };
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return commitCleaner;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            testHarness.commitService.addConsumerForNewUploadedBcc(testHarness.shardId, uploadedBccInfo -> {
                logger.info("uploading vbcc {}", uploadedBccInfo.uploadedBcc().primaryTermAndGeneration());
                uploadedCommits.add(uploadedBccInfo.uploadedBcc().primaryTermAndGeneration());
            });

            var noSearchState = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            var searchState = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(noSearchState);
            String searchNodeId = searchState.routingTable().shardRoutingTable(shardId).assignedUnpromotableShards().get(0).currentNodeId();
            fakeSearchNode.setSearchDiscoveryNode(searchState.getNodes().get(searchNodeId));

            CyclicBarrier startBarrier = new CyclicBarrier(3);
            AtomicBoolean runIndexing = new AtomicBoolean(true);
            AtomicLong indexingRoundsCompleted = new AtomicLong();

            List<StatelessCommitRef> initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(between(1, 5));
            initialCommits.forEach(commitService::onCommitCreation);
            Set<PrimaryTermAndGeneration> allCommits = ConcurrentCollections.newConcurrentSet();
            initialCommits.stream()
                .map(commit -> new PrimaryTermAndGeneration(commit.getPrimaryTerm(), commit.getGeneration()))
                .forEach(allCommits::add);

            StatelessCommitRef initialLatestCommit = initialCommits.get(initialCommits.size() - 1);
            AtomicReference<PrimaryTermAndGeneration> latestCommit = new AtomicReference<>(
                new PrimaryTermAndGeneration(initialLatestCommit.getPrimaryTerm(), initialLatestCommit.getGeneration())
            );
            AtomicReference<PrimaryTermAndGeneration> latestUpload = new AtomicReference<>(null);

            // Flags to coordinate the cluster state change events between the two threads. Since each transport action is mocked, we need
            // to handle the special case of removing a node and provoking an uncommon TransportFetchShardCommitsInUseAction.
            AtomicBoolean pauseIndexing = new AtomicBoolean(false);
            AtomicBoolean indexingPaused = new AtomicBoolean(false);
            AtomicBoolean askIndexThreadToRunCommit = new AtomicBoolean(false);

            Thread indexer = new Thread(new Runnable() {
                List<StatelessCommitRef> previous = initialCommits;

                /**
                 * Creates a random number of commits in the
                 * {@link org.elasticsearch.xpack.stateless.commits.StatelessCommitService}.
                 * If runFinalMerge is set, pivots to creating a
                 * single merge commit to allow all the older commits to be deleted.
                 *
                 * @param runFinalMerge Controls whether to run a single merge commit.
                 */
                private void runCommits(boolean runFinalMerge) throws IOException {
                    List<StatelessCommitRef> newCommits = new ArrayList<>();
                    if (runFinalMerge) {
                        newCommits.add(testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0));
                    } else {
                        newCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(between(1, 5));
                    }
                    newCommits.forEach(commitService::onCommitCreation);
                    newCommits.stream()
                        .map(commit -> new PrimaryTermAndGeneration(commit.getPrimaryTerm(), commit.getGeneration()))
                        .forEach(allCommits::add);

                    long generation = newCommits.get(newCommits.size() - 1).getGeneration();
                    if (randomBoolean() || runFinalMerge) {
                        StatelessCommitRef randomCommit = randomFrom(newCommits);
                        latestCommit.set(new PrimaryTermAndGeneration(primaryTerm, randomCommit.getGeneration()));
                    }
                    commitService.ensureMaxGenerationToUploadForFlush(shardId, generation);
                    waitUntilBCCIsUploaded(commitService, shardId, generation);

                    if (runFinalMerge) {
                        logger.info("responding with final commit used by search nodes {}", latestCommit.get());
                        // The search thread isn't running anymore, so reply here.
                        fakeSearchNode.respondWithUsedCommitsToUploadNotify(
                            new PrimaryTermAndGeneration(primaryTerm, generation),
                            latestCommit.get()
                        );
                    }

                    latestUpload.set(new PrimaryTermAndGeneration(primaryTerm, generation));
                    markDeletedAndLocalUnused(newCommits, previous, commitService, shardId);
                    previous = newCommits;
                    Thread.yield();
                }

                @Override
                public void run() {
                    safeAwait(startBarrier);
                    try {
                        while (runIndexing.get()) {
                            runCommits(false);
                            indexingRoundsCompleted.incrementAndGet();
                        }

                        // Finish by running a merge commit through the index and search nodes, to delete all the older commits.
                        runCommits(true);
                    } catch (IOException e) {
                        throw new RuntimeException(e);
                    }
                }
            }, "indexer");

            Thread searcher = new Thread(new Runnable() {
                long generationResponded = latestCommit.get().generation();

                public void respond(long toGeneration, PrimaryTermAndGeneration... commits) {
                    respond(toGeneration, Set.of(commits));
                }

                public void respond(long toGeneration, Set<PrimaryTermAndGeneration> commits) {
                    while (generationResponded < toGeneration) {
                        ++generationResponded;
                        // we generate commits with holes in the sequence, skip those.
                        PrimaryTermAndGeneration primaryTermAndGeneration = new PrimaryTermAndGeneration(primaryTerm, generationResponded);
                        if (allCommits.contains(primaryTermAndGeneration)) {
                            fakeSearchNode.respondWithUsedCommits(primaryTermAndGeneration, commits);
                        }
                    }
                    PrimaryTermAndGeneration uploaded = latestUpload.get();
                    if (uploaded != null) {
                        fakeSearchNode.respondWithUsedCommitsToUploadNotify(uploaded, commits.toArray(new PrimaryTermAndGeneration[0]));
                    }
                }

                @Override
                public void run() {
                    safeAwait(startBarrier);
                    for (long i = 0; i < 10 || indexingRoundsCompleted.get() < 10; ++i) {
                        respond(latestCommit.get().primaryTerm());
                        var clusterState = changeClusterState(searchState);

                        PlainActionFuture<RegisterCommitResponse> future = new PlainActionFuture<>();

                        var latestUploadedBcc = commitService.getLatestUploadedBcc(shardId);
                        commitService.registerCommitForUnpromotableRecovery(
                            latestUploadedBcc != null ? latestUploadedBcc.primaryTermAndGeneration() : ZERO,
                            latestUploadedBcc != null ? latestUploadedBcc.lastCompoundCommit().primaryTermAndGeneration() : ZERO,
                            shardId,
                            searchState.getRoutingTable().shardRoutingTable(shardId).replicaShards().get(0).currentNodeId(),
                            clusterState,
                            future
                        );
                        PrimaryTermAndGeneration searchRecoveredGeneration;
                        Set<PrimaryTermAndGeneration> usedCommits;
                        try {
                            var recoveryCommit = future.actionGet().getCompoundCommit();
                            searchRecoveredGeneration = recoveryCommit.primaryTermAndGeneration();
                            usedCommits = BatchedCompoundCommit.computeReferencedBCCGenerations(recoveryCommit);
                        } catch (NoShardAvailableActionException e) {
                            // todo: avoid the NoShardAvailableException when not warranted.
                            continue;
                        }

                        respond(searchRecoveredGeneration.generation(), usedCommits);
                        for (var usedCommit : usedCommits) {
                            assertThat(deletedCommits, not(hasItems(new StaleCompoundCommit(shardId, usedCommit, primaryTerm))));
                        }

                        changeClusterState(noSearchState);
                    }
                }

                private ClusterState changeClusterState(ClusterState state) {
                    ClusterState previous = stateRef.get();
                    ClusterState next = ClusterState.builder(state).version(previous.getVersion() + 1).build();
                    stateRef.set(next);
                    commitService.clusterChanged(new ClusterChangedEvent("test search thread", next, previous));
                    return next;
                }
            }, "searcher");

            indexer.start();
            searcher.start();
            safeAwait(startBarrier);

            // Wait for searcher thread to finish, then signal the indexer to stop.
            searcher.join();
            runIndexing.set(false);
            indexer.join();

            PrimaryTermAndGeneration finalPTG = new PrimaryTermAndGeneration(
                latestCommit.get().primaryTerm(),
                latestCommit.get().generation()
            );
            var expectedDeletedCommits = uploadedCommits.stream()
                .filter(pTG -> finalPTG.equals(pTG) == false)
                .map(p -> new StaleCompoundCommit(shardId, p, primaryTerm))
                .collect(Collectors.toSet());

            assertBusy(
                () -> assertThat(
                    Sets.difference(expectedDeletedCommits, deletedCommits).toString(),
                    deletedCommits,
                    equalTo(expectedDeletedCommits)
                )
            );
        }
    }

    public void testRegisterCommitForUnpromotableRecovery() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            ClusterState stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            ClusterState stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            var initialCommits = testHarness.generateIndexCommits(10);
            var commit = initialCommits.get(initialCommits.size() - 1);
            var nodeId = stateWithSearchShards.getRoutingTable().shardRoutingTable(shardId).replicaShards().get(0).currentNodeId();

            commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));
            // Registration sent to an un-initialized shard
            var commitToRegister = new PrimaryTermAndGeneration(commit.getPrimaryTerm(), commit.getGeneration());
            PlainActionFuture<RegisterCommitResponse> registerFuture = new PlainActionFuture<>();
            commitService.registerCommitForUnpromotableRecovery(
                null,
                commitToRegister,
                shardId,
                nodeId,
                stateWithSearchShards,
                registerFuture
            );
            expectThrows(NoShardAvailableActionException.class, registerFuture::actionGet);
            // Registering after initialization is done should work
            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
            }
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit.getGeneration());
            PlainActionFuture<Void> future = new PlainActionFuture<>();
            testHarness.commitService.addListenerForUploadedGeneration(testHarness.shardId, commit.getGeneration(), future);
            future.actionGet();
            registerFuture = new PlainActionFuture<>();
            commitService.registerCommitForUnpromotableRecovery(
                null,
                commitToRegister,
                shardId,
                nodeId,
                stateWithSearchShards,
                registerFuture
            );
            var registrationResponse = registerFuture.get();
            assertThat(registrationResponse, notNullValue());
            assertThat(registrationResponse.getCompoundCommit().primaryTermAndGeneration(), equalTo(commitToRegister));
        }
    }

    public void testRegisterCommitForUnpromotableRecoveryDoesNotGiveCommitAboveMaxGenerationToUpload() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            final var stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            final var nodeId = stateWithSearchShards.getRoutingTable()
                .shardRoutingTable(shardId)
                .replicaShards()
                .getFirst()
                .currentNodeId();
            commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

            final var initialCommits = testHarness.generateIndexCommits(3);
            for (var initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
            }
            final var lastUploadedCommit = initialCommits.getLast();
            commitService.ensureMaxGenerationToUploadForFlush(shardId, lastUploadedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, lastUploadedCommit.getGeneration());

            // Start the relocation handoff
            final var markedRelocating = new PlainActionFuture<Void>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>());
            final var handoffListener = commitService.markRelocating(shardId, lastUploadedCommit.getGeneration(), markedRelocating);
            markedRelocating.actionGet();

            // A background merge creates a commit above maxGenerationToUpload that will never be uploaded.
            final var mergedCommit = testHarness.generateIndexCommits(1, true).getFirst();
            commitService.onCommitCreation(mergedCommit);
            assertThat(mergedCommit.getGeneration(), greaterThan(lastUploadedCommit.getGeneration()));

            final var registerFuture = new PlainActionFuture<RegisterCommitResponse>();
            commitService.registerCommitForUnpromotableRecovery(
                null,
                new PrimaryTermAndGeneration(lastUploadedCommit.getPrimaryTerm(), lastUploadedCommit.getGeneration()),
                shardId,
                nodeId,
                stateWithSearchShards,
                registerFuture
            );

            final var response = registerFuture.actionGet();
            assertThat(
                "a commit created after the relocation handoff started must not be handed to a recovering search shard",
                response.getCompoundCommit().generation(),
                equalTo(lastUploadedCommit.getGeneration())
            );

            handoffListener.onResponse(null);
        }
    }

    public void testRegisterCommitForUnpromotableRecoveryDoesNotGiveCurrentVbccOnceUploadBoundListenerInstalled() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            final var stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            final var nodeId = stateWithSearchShards.getRoutingTable()
                .shardRoutingTable(shardId)
                .replicaShards()
                .getFirst()
                .currentNodeId();
            commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

            final var initialCommits = testHarness.generateIndexCommits(3);
            for (var initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
            }
            final var lastUploadedCommit = initialCommits.getLast();
            commitService.ensureMaxGenerationToUploadForFlush(shardId, lastUploadedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, lastUploadedCommit.getGeneration());

            // Relocation has begun, but the final flush has not happened and no bound is pinned yet.
            final var uploadBoundListener = new SubscribableListener<Long>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, uploadBoundListener);
            assertThat(commitService.getMaxGenerationToUpload(shardId), equalTo(Long.MAX_VALUE));

            // A merge commits in that window, opening a VBCC that markRelocating will leave above the bound.
            final var mergedCommit = testHarness.generateIndexCommits(1, true).getFirst();
            commitService.onCommitCreation(mergedCommit);
            assertThat(mergedCommit.getGeneration(), greaterThan(lastUploadedCommit.getGeneration()));

            final var registerFuture = new PlainActionFuture<RegisterCommitResponse>();
            commitService.registerCommitForUnpromotableRecovery(
                null,
                new PrimaryTermAndGeneration(lastUploadedCommit.getPrimaryTerm(), lastUploadedCommit.getGeneration()),
                shardId,
                nodeId,
                stateWithSearchShards,
                registerFuture
            );

            final var response = registerFuture.actionGet();
            assertThat(
                "a commit created after the relocation started must not be handed to a recovering search shard",
                response.getCompoundCommit().generation(),
                equalTo(lastUploadedCommit.getGeneration())
            );

            // The bound pinned afterwards excludes the merged commit.
            final var markedRelocating = new PlainActionFuture<Void>();
            final var handoffListener = commitService.markRelocating(shardId, lastUploadedCommit.getGeneration(), markedRelocating);
            markedRelocating.actionGet();
            assertThat(commitService.getMaxGenerationToUpload(shardId), lessThan(mergedCommit.getGeneration()));
            assertThat(safeAwait(uploadBoundListener, TimeValue.ZERO), equalTo(commitService.getMaxGenerationToUpload(shardId)));

            handoffListener.onResponse(null);
        }
    }

    public void testRegisterCommitForUnpromotableRecoveryUsesPendingUploadVbccWhenNotRelocating() throws Exception {
        final Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        final var blockedBlobName = new AtomicReference<String>();
        final var blockUpload = new CountDownLatch(1);
        final var uploadBlocked = new CountDownLatch(1);

        // One commit per BCC, so every commit is frozen and handed to the uploader as soon as it is created.
        try (var testHarness = createNode(fileCapture(uploadedBlobs), (blobName, runnable) -> {
            if (blobName.equals(blockedBlobName.get())) {
                uploadBlocked.countDown();
                safeAwait(blockUpload);
            }
            runnable.run();
            uploadedBlobs.add(blobName);
        }, 1)) {
            try {
                final var shardId = testHarness.shardId;
                final var commitService = testHarness.commitService;
                final var stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
                final var stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
                final var nodeId = stateWithSearchShards.getRoutingTable()
                    .shardRoutingTable(shardId)
                    .replicaShards()
                    .getFirst()
                    .currentNodeId();
                commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

                final var commits = testHarness.generateIndexCommits(2);
                final var uploadedCommit = commits.get(0);
                final var pendingCommit = commits.get(1);

                commitService.onCommitCreation(uploadedCommit);
                waitUntilBCCIsUploaded(commitService, shardId, uploadedCommit.getGeneration());

                // Hold the second commit's upload so that it is pending upload and there is no current VBCC.
                blockedBlobName.set(blobNameFromGeneration(pendingCommit.getGeneration()));
                commitService.onCommitCreation(pendingCommit);
                safeAwait(uploadBlocked);
                assertNull(commitService.getCurrentVirtualBcc(shardId));

                final var registerFuture = new PlainActionFuture<RegisterCommitResponse>();
                commitService.registerCommitForUnpromotableRecovery(
                    null,
                    new PrimaryTermAndGeneration(uploadedCommit.getPrimaryTerm(), uploadedCommit.getGeneration()),
                    shardId,
                    nodeId,
                    stateWithSearchShards,
                    registerFuture
                );

                final var response = registerFuture.actionGet();
                assertThat(
                    "registration hands out the pending upload VBCC when no upload bound listener is installed",
                    response.getCompoundCommit().generation(),
                    equalTo(pendingCommit.getGeneration())
                );
            } finally {
                blockUpload.countDown();
            }
        }
    }

    public void testRegisterCommitForUnpromotableRecoveryPrefersPendingUploadBccWithinMaxGenerationToUpload() throws Exception {
        final Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        final var blockedBlobName = new AtomicReference<String>();
        final var blockUpload = new CountDownLatch(1);
        final var uploadBlocked = new CountDownLatch(1);

        // One commit per BCC, so every commit is frozen and handed to the uploader as soon as it is created.
        try (var testHarness = createNode(fileCapture(uploadedBlobs), (blobName, runnable) -> {
            if (blobName.equals(blockedBlobName.get())) {
                uploadBlocked.countDown();
                safeAwait(blockUpload);
            }
            runnable.run();
            uploadedBlobs.add(blobName);
        }, 1)) {
            try {
                final var shardId = testHarness.shardId;
                final var commitService = testHarness.commitService;
                final var stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
                final var stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
                final var nodeId = stateWithSearchShards.getRoutingTable()
                    .shardRoutingTable(shardId)
                    .replicaShards()
                    .getFirst()
                    .currentNodeId();
                commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

                final var commits = testHarness.generateIndexCommits(2);
                final var uploadedCommit = commits.get(0);
                final var pendingCommit = commits.get(1);

                commitService.onCommitCreation(uploadedCommit);
                waitUntilBCCIsUploaded(commitService, shardId, uploadedCommit.getGeneration());

                // Hold the second commit's upload so that it is still pending when the handoff starts.
                blockedBlobName.set(blobNameFromGeneration(pendingCommit.getGeneration()));
                commitService.onCommitCreation(pendingCommit);
                safeAwait(uploadBlocked);

                // maxGenerationToUpload becomes the pending commit's generation
                final var markedRelocating = new PlainActionFuture<Void>();
                when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
                commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>());
                final var handoffListener = commitService.markRelocating(shardId, pendingCommit.getGeneration(), markedRelocating);
                assertFalse("the handoff waits for the pending upload", markedRelocating.isDone());

                // A background merge completes during the handoff, above maxGenerationToUpload.
                final var mergedCommit = testHarness.generateIndexCommits(1, true).getFirst();
                commitService.onCommitCreation(mergedCommit);
                assertThat(mergedCommit.getGeneration(), greaterThan(pendingCommit.getGeneration()));

                final var registerFuture = new PlainActionFuture<RegisterCommitResponse>();
                commitService.registerCommitForUnpromotableRecovery(
                    null,
                    new PrimaryTermAndGeneration(uploadedCommit.getPrimaryTerm(), uploadedCommit.getGeneration()),
                    shardId,
                    nodeId,
                    stateWithSearchShards,
                    registerFuture
                );

                final var response = registerFuture.actionGet();
                assertThat(
                    "the pending-upload commit within the bound is preferred over both the merged commit and the last uploaded BCC",
                    response.getCompoundCommit().generation(),
                    equalTo(pendingCommit.getGeneration())
                );

                blockUpload.countDown();
                markedRelocating.actionGet();
                handoffListener.onResponse(null);
            } finally {
                blockUpload.countDown();
            }
        }
    }

    public void testRegisterCommitUploadedByTargetMatchingPausedBccOnSource() throws Exception {
        final Set<String> uploadedBlobs = Collections.newSetFromMap(new ConcurrentHashMap<>());
        try (var testHarness = createNode(fileCapture(uploadedBlobs), fileCapture(uploadedBlobs), 1)) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            final var stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            final var nodeId = stateWithSearchShards.getRoutingTable()
                .shardRoutingTable(shardId)
                .replicaShards()
                .getFirst()
                .currentNodeId();
            commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

            final var uploadedCommit = testHarness.generateIndexCommits(1).getFirst();
            commitService.onCommitCreation(uploadedCommit);
            waitUntilBCCIsUploaded(commitService, shardId, uploadedCommit.getGeneration());

            final var markedRelocating = new PlainActionFuture<Void>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>());
            final var handoffListener = commitService.markRelocating(shardId, uploadedCommit.getGeneration(), markedRelocating);
            markedRelocating.actionGet();

            // A background merge is frozen into a BCC that stays pending upload, paused above maxGenerationToUpload.
            final var mergedCommit = testHarness.generateIndexCommits(1, true).getFirst();
            commitService.onCommitCreation(mergedCommit);
            assertThat(mergedCommit.getGeneration(), greaterThan(commitService.getMaxGenerationToUpload(shardId)));
            assertNull(commitService.getCurrentVirtualBcc(shardId));
            assertFalse(uploadedBlobs.contains(blobNameFromGeneration(mergedCommit.getGeneration())));

            // The search shard registers with a same-term commit at the paused generation, as uploaded by the relocation target.
            final var registerFuture = new PlainActionFuture<RegisterCommitResponse>();
            commitService.registerCommitForUnpromotableRecovery(
                null,
                new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration()),
                shardId,
                nodeId,
                stateWithSearchShards,
                registerFuture
            );
            expectThrows(RecoveryCommitTooNewException.class, registerFuture::actionGet);

            handoffListener.onResponse(null);
        }
    }

    public void testRegisterCommitForUnpromotableRecoveryAcquiresARefForAllBlobs() throws Exception {
        Set<StaleCompoundCommit> deletedBCCs = ConcurrentCollections.newConcurrentSet();
        var fakeSearchNode = new FakeSearchNode(threadPool);
        var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
                    @Override
                    protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                        deletedBCCs.add(staleCompoundCommit);
                    }
                };
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                return Optional.ofNullable(stateRef.get()).map(s -> s.routingTable().shardRoutingTable(shardId));
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            ClusterState stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            ClusterState stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            var initialCommits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(10);
            var firstBCC = initialCommits.get(0);
            var commit = initialCommits.get(initialCommits.size() - 1);
            var nodeId = stateWithSearchShards.getRoutingTable().shardRoutingTable(shardId).replicaShards().get(0).currentNodeId();

            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
            }
            commitService.ensureMaxGenerationToUploadForFlush(shardId, commit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, commit.getGeneration());

            var mergedCommit = testHarness.generateIndexCommits(1, true).get(0);
            commitService.onCommitCreation(mergedCommit);

            // Ensure that the search shard is in the routing table before the upload finishes, otherwise it might release the
            // last reference before the commit registration and therefore the test would fail.
            stateRef.set(stateWithSearchShards);
            commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, commit.getGeneration());
            var mergedCommitPTG = new PrimaryTermAndGeneration(mergedCommit.getPrimaryTerm(), mergedCommit.getGeneration());

            var registerFuture = new PlainActionFuture<RegisterCommitResponse>();
            commitService.registerCommitForUnpromotableRecovery(
                null,
                mergedCommitPTG,
                shardId,
                nodeId,
                stateWithSearchShards,
                registerFuture
            );
            var registrationResponse = registerFuture.get();
            assertThat(registrationResponse, notNullValue());
            assertThat(registrationResponse.getCompoundCommit().primaryTermAndGeneration(), equalTo(mergedCommitPTG));

            for (StatelessCommitRef initialCommit : initialCommits) {
                commitService.markCommitDeleted(shardId, initialCommit.getGeneration());
            }
            commitService.getIndexEngineLocalReaderListenerForShard(shardId)
                .onLocalReaderClosed(commit.getGeneration(), Set.of(mergedCommitPTG));

            assertThat(deletedBCCs, is(empty()));

            var commitAfterMerge = testHarness.generateIndexCommits(1, false).get(0);
            commitService.onCommitCreation(commitAfterMerge);

            commitService.ensureMaxGenerationToUploadForFlush(shardId, commitAfterMerge.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, commitAfterMerge.getGeneration());

            var commitAfterMergePTG = new PrimaryTermAndGeneration(commitAfterMerge.getPrimaryTerm(), commitAfterMerge.getGeneration());
            fakeSearchNode.getListenerForNewCommitUpload(commitAfterMergePTG)
                .get()
                .onResponse(new NewCommitNotificationResponse(Set.of(mergedCommitPTG, commitAfterMergePTG)));

            final var expectedDeletedBCCs = Set.of(
                new StaleCompoundCommit(
                    shardId,
                    new PrimaryTermAndGeneration(firstBCC.getPrimaryTerm(), firstBCC.getGeneration()),
                    primaryTerm
                )
            );
            assertBusy(() -> assertThat(deletedBCCs, is(equalTo(expectedDeletedBCCs))));
        }
    }

    public void testMarkRelocatingCompletesTheUploadBoundListener() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var commit = uploadSingleCommit(testHarness);

            final var uploadBoundListener = new SubscribableListener<Long>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, uploadBoundListener);
            assertFalse("the bound is undecided until markRelocating runs", uploadBoundListener.isDone());

            final var markedRelocating = new PlainActionFuture<Void>();
            final var handoffListener = commitService.markRelocating(shardId, commit.getGeneration(), markedRelocating);
            markedRelocating.actionGet();
            assertThat(safeAwait(uploadBoundListener, TimeValue.ZERO), equalTo(commitService.getMaxGenerationToUpload(shardId)));

            // Failing the listener once markRelocating has completed it is a no-op, the returned listener owns the outcome
            uploadBoundListener.onFailure(new RuntimeException("ignored"));
            assertThat(safeAwait(uploadBoundListener, TimeValue.ZERO), equalTo(commitService.getMaxGenerationToUpload(shardId)));

            handoffListener.onResponse(null);
            assertTrue(commitService.isShardClosed(shardId));
        }
    }

    public void testMarkRelocatingWithoutAnUndecidedUploadBoundListener() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var commit = uploadSingleCommit(testHarness);

            // installUploadBoundListener was never called
            final var neverStarted = expectThrows(
                AssertionError.class,
                () -> commitService.markRelocating(shardId, commit.getGeneration(), new PlainActionFuture<>())
            );
            assertThat(neverStarted.getMessage(), containsString("upload bound listener [absent]"));
            assertThat(commitService.getMaxGenerationToUpload(shardId), equalTo(Long.MAX_VALUE));

            // The upload bound listener was failed before markRelocating, which clears it
            final var uploadBoundListener = new SubscribableListener<Long>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, uploadBoundListener);
            uploadBoundListener.onFailure(new RuntimeException("simulated abandoned handoff"));
            final var abandoned = expectThrows(
                AssertionError.class,
                () -> commitService.markRelocating(shardId, commit.getGeneration(), new PlainActionFuture<>())
            );
            assertThat(abandoned.getMessage(), containsString("upload bound listener [absent]"));
            assertThat(commitService.getMaxGenerationToUpload(shardId), equalTo(Long.MAX_VALUE));
        }
    }

    public void testInstallUploadBoundListenerRequiresOperationsBlocked() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            final var error = expectThrows(
                AssertionError.class,
                () -> testHarness.commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>())
            );
            assertThat(error.getMessage(), containsString("holding all operation permits"));
        }
    }

    public void testInstallUploadBoundListenerThrowsOnClosedShard() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var commit = uploadSingleCommit(testHarness);
            commitService.closeShard(shardId);

            final var uploadBoundListener = new SubscribableListener<Long>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            expectThrows(
                AlreadyClosedException.class,
                () -> commitService.installUploadBoundListener(testHarness.indexShard, uploadBoundListener)
            );
            assertFalse("the caller owns the upload bound listener and fails it", uploadBoundListener.isDone());

            // markRelocating also throws on a closed shard, without pinning a bound
            expectThrows(
                AlreadyClosedException.class,
                () -> commitService.markRelocating(shardId, commit.getGeneration(), new PlainActionFuture<>())
            );
            assertThat(commitService.getMaxGenerationToUpload(shardId), equalTo(Long.MAX_VALUE));
        }
    }

    public void testNewRelocationAfterUploadBoundListenerFailedBeforeMarkRelocating() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm)) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            final var stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            final var nodeId = stateWithSearchShards.getRoutingTable()
                .shardRoutingTable(shardId)
                .replicaShards()
                .getFirst()
                .currentNodeId();
            commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

            final var uploadedCommit = uploadSingleCommit(testHarness);

            // The first attempt is abandoned before markRelocating pins a bound.
            final var abandonedListener = new SubscribableListener<Long>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, abandonedListener);
            final var newCommit = testHarness.generateIndexCommits(1).getFirst();
            commitService.onCommitCreation(newCommit);
            assertThat(newCommit.getGeneration(), greaterThan(uploadedCommit.getGeneration()));
            abandonedListener.onFailure(new RuntimeException("simulated abandoned handoff"));

            final var registerFuture = new PlainActionFuture<RegisterCommitResponse>();
            commitService.registerCommitForUnpromotableRecovery(
                null,
                new PrimaryTermAndGeneration(uploadedCommit.getPrimaryTerm(), uploadedCommit.getGeneration()),
                shardId,
                nodeId,
                stateWithSearchShards,
                registerFuture
            );
            assertThat(
                "once the abandoned listener is cleared, a recovering search shard gets the current VBCC again",
                registerFuture.actionGet().getCompoundCommit().generation(),
                equalTo(newCommit.getGeneration())
            );

            // A second attempt installs its own listener, which markRelocating completes with the pinned bound.
            final var uploadBoundListener = new SubscribableListener<Long>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, uploadBoundListener);
            final var markedRelocating = new PlainActionFuture<Void>();
            final var handoffListener = commitService.markRelocating(shardId, newCommit.getGeneration(), markedRelocating);
            markedRelocating.actionGet();
            assertThat(commitService.getMaxGenerationToUpload(shardId), greaterThanOrEqualTo(newCommit.getGeneration()));
            assertThat(safeAwait(uploadBoundListener, TimeValue.ZERO), equalTo(commitService.getMaxGenerationToUpload(shardId)));

            handoffListener.onResponse(null);
            assertTrue(commitService.isShardClosed(shardId));
        }
    }

    private StatelessCommitRef uploadSingleCommit(FakeStatelessNode testHarness) throws Exception {
        final var commit = testHarness.generateIndexCommits(1).getFirst();
        testHarness.commitService.onCommitCreation(commit);
        testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit.getGeneration());
        waitUntilBCCIsUploaded(testHarness.commitService, testHarness.shardId, commit.getGeneration());
        return commit;
    }

    public void testNewCommitNotificationWaitsForUploadBound() throws Exception {
        final Set<Long> notifiedNonUploadGenerations = ConcurrentCollections.newConcurrentSet();
        final var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return new NoOpNodeClient(threadPool) {
                    @Override
                    @SuppressWarnings("unchecked")
                    public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                        ActionType<Response> action,
                        Request request,
                        ActionListener<Response> listener
                    ) {
                        assert action == TransportNewCommitNotificationAction.TYPE || action == TransportFetchShardCommitsInUseAction.TYPE
                            : "Unexpected ActionType: " + action;
                        if (request instanceof NewCommitNotificationRequest notificationRequest) {
                            if (notificationRequest.isUploaded() == false) {
                                notifiedNonUploadGenerations.add(notificationRequest.getCompoundCommit().generation());
                            }
                            ((ActionListener<NewCommitNotificationResponse>) listener).onResponse(
                                new NewCommitNotificationResponse(Set.of())
                            );
                        } else {
                            ((ActionListener<FetchShardCommitsInUseAction.Response>) listener).onResponse(
                                new FetchShardCommitsInUseAction.Response(ClusterName.DEFAULT, List.of(), List.of())
                            );
                        }
                    }
                };
            }
        }) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            final var stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(stateWithSearchShards);
            commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

            final var initialCommits = testHarness.generateIndexCommits(2);
            for (var initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
            }
            final var lastUploadedCommit = initialCommits.getLast();
            commitService.ensureMaxGenerationToUploadForFlush(shardId, lastUploadedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, lastUploadedCommit.getGeneration());
            assertThat(notifiedNonUploadGenerations, hasItem(lastUploadedCommit.getGeneration()));

            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, new SubscribableListener<>());
            assertThat(commitService.getMaxGenerationToUpload(shardId), equalTo(Long.MAX_VALUE));

            final var mergeCommit = testHarness.generateIndexCommits(1, true).getFirst();
            commitService.onCommitCreation(mergeCommit);
            assertThat(mergeCommit.getGeneration(), greaterThan(lastUploadedCommit.getGeneration()));

            // The notification must wait on the undecided bound.
            assertFalse(
                "commit created before markRelocating must not be notified before the bound is decided",
                notifiedNonUploadGenerations.contains(mergeCommit.getGeneration())
            );

            final var markedRelocating = new PlainActionFuture<Void>();
            final var handoffListener = commitService.markRelocating(shardId, lastUploadedCommit.getGeneration(), markedRelocating);
            markedRelocating.actionGet();
            assertThat(commitService.getMaxGenerationToUpload(shardId), lessThan(mergeCommit.getGeneration()));

            assertFalse(
                "commit above maxGenerationToUpload must never be notified to search shards",
                notifiedNonUploadGenerations.contains(mergeCommit.getGeneration())
            );
            handoffListener.onResponse(null);
        }
    }

    public void testNewCommitNotificationResumesAfterRelocationAbortedBeforeMarkRelocating() throws Exception {
        final var windowCommitGeneration = new AtomicLong(-1L);
        final var windowCommitNotified = new SubscribableListener<Void>();
        final var stateRef = new AtomicReference<ClusterState>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
                return Optional.of(stateRef.get().routingTable().shardRoutingTable(shardId));
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return new NoOpNodeClient(threadPool) {
                    @Override
                    @SuppressWarnings("unchecked")
                    public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                        ActionType<Response> action,
                        Request request,
                        ActionListener<Response> listener
                    ) {
                        assert action == TransportNewCommitNotificationAction.TYPE || action == TransportFetchShardCommitsInUseAction.TYPE
                            : "Unexpected ActionType: " + action;
                        if (request instanceof NewCommitNotificationRequest notificationRequest) {
                            if (notificationRequest.isUploaded() == false
                                && notificationRequest.getCompoundCommit().generation() == windowCommitGeneration.get()) {
                                windowCommitNotified.onResponse(null);
                            }
                            ((ActionListener<NewCommitNotificationResponse>) listener).onResponse(
                                new NewCommitNotificationResponse(Set.of())
                            );
                        } else {
                            ((ActionListener<FetchShardCommitsInUseAction.Response>) listener).onResponse(
                                new FetchShardCommitsInUseAction.Response(ClusterName.DEFAULT, List.of(), List.of())
                            );
                        }
                    }
                };
            }
        }) {
            final var shardId = testHarness.shardId;
            final var commitService = testHarness.commitService;
            final var stateWithNoSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 0);
            final var stateWithSearchShards = clusterStateWithPrimaryAndSearchShards(shardId, 1);
            stateRef.set(stateWithSearchShards);
            commitService.clusterChanged(new ClusterChangedEvent("test", stateWithSearchShards, stateWithNoSearchShards));

            final var initialCommits = testHarness.generateIndexCommits(2);
            for (var initialCommit : initialCommits) {
                commitService.onCommitCreation(initialCommit);
            }
            final var lastUploadedCommit = initialCommits.getLast();
            commitService.ensureMaxGenerationToUploadForFlush(shardId, lastUploadedCommit.getGeneration());
            waitUntilBCCIsUploaded(commitService, shardId, lastUploadedCommit.getGeneration());

            final var uploadBoundListener = new SubscribableListener<Long>();
            when(testHarness.indexShard.getActiveOperationsCount()).thenReturn(IndexShard.OPERATIONS_BLOCKED);
            commitService.installUploadBoundListener(testHarness.indexShard, uploadBoundListener);

            final var windowCommit = testHarness.generateIndexCommits(1, true).getFirst();
            windowCommitGeneration.set(windowCommit.getGeneration());
            commitService.onCommitCreation(windowCommit);
            assertFalse("commit created before markRelocating must wait for the bound", windowCommitNotified.isDone());

            uploadBoundListener.onFailure(new RuntimeException("relocation aborted before the handoff"));
            assertFalse(commitService.relocationUploadBoundIsInstalled(shardId));

            // An aborted relocation lifts the bound so the waiting commit can notify search shards
            safeAwait(windowCommitNotified);
        }
    }

    public void testScheduledCommitUpload() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    // Short interval to test scheduled upload behaviour
                    .put(StatelessCommitService.STATELESS_UPLOAD_VBCC_MAX_AGE.getKey(), TimeValue.timeValueMillis(50))
                    .put(StatelessCommitService.STATELESS_UPLOAD_MONITOR_INTERVAL.getKey(), TimeValue.timeValueMillis(30))
                    // Disable upload triggered by number of commits and size
                    .put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), Integer.MAX_VALUE)
                    .put(StatelessCommitService.STATELESS_UPLOAD_MAX_SIZE.getKey(), ByteSizeValue.ofGb(1))
                    .build();
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return new NoOpNodeClient(threadPool) {
                    @SuppressWarnings("unchecked")
                    public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                        ActionType<Response> action,
                        Request request,
                        ActionListener<Response> listener
                    ) {
                        assert action == TransportNewCommitNotificationAction.TYPE;
                        ((ActionListener<NewCommitNotificationResponse>) listener).onResponse(new NewCommitNotificationResponse(Set.of()));
                    }
                };
            }
        }) {
            final List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(between(5, 8));
            for (var commitRef : commitRefs) {
                testHarness.commitService.onCommitCreation(commitRef);
                // randomly delay a bit to allow more interleaving between indexing and scheduled upload
                safeSleep(randomLongBetween(10, 30));
            }

            // Assert all commits are uploaded
            assertBusy(() -> {
                assertThat(testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId), nullValue());
                assertThat(testHarness.commitService.hasBccUploadInProgress(testHarness.shardId), is(false));
                final BlobContainer blobContainer = testHarness.objectStoreService.getProjectBlobContainer(
                    testHarness.shardId,
                    primaryTerm
                );
                final List<BatchedCompoundCommit> allBatchedCompoundCommits = blobContainer.listBlobs(OperationPurpose.INDICES)
                    .values()
                    .stream()
                    .filter(blobMetadata -> BccBlob.startsWithBlobPrefix(blobMetadata.name()))
                    .map(blobMetadata -> {
                        try {
                            return BatchedCompoundCommit.readFromStore(
                                blobMetadata.name(),
                                blobMetadata.length(),
                                (blobName, offset, length) -> new InputStreamStreamInput(
                                    blobContainer.readBlob(OperationPurpose.INDICES, blobName, offset, length)
                                ),
                                true
                            );
                        } catch (IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    })
                    .toList();

                assertThat(allBatchedCompoundCommits, not(empty()));
                final List<Long> expectedCcGenerations = commitRefs.stream().map(StatelessCommitRef::getGeneration).toList();
                assertThat(
                    allBatchedCompoundCommits.stream()
                        .flatMap(bcc -> bcc.compoundCommits().stream().map(StatelessCompoundCommit::generation))
                        .toList(),
                    equalTo(expectedCcGenerations)
                );
            });
        }
    }

    public void testShouldUploadVirtualBccWhenDelayedUploadAreEnabledAndMaxCommitsExceeded() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    // todo: reevaluate this
                    .put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
                    .build();
            }
        }) {
            for (StatelessCommitRef commitRef : testHarness.generateIndexCommits(randomIntBetween(1, 4))) {
                testHarness.commitService.onCommitCreation(commitRef);
                assertThat(testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId), nullValue());
                assertBusy(
                    () -> assertTrue(
                        testHarness.getShardContainer()
                            .blobExists(OperationPurpose.INDICES, BccBlob.blobNameFromGeneration(commitRef.getGeneration()))
                    )
                );
            }
        }
    }

    public void testShouldOnlyUploadVirtualBccWhenOverMaxCommitLimit() throws Exception {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder().put(super.nodeSettings()).put("stateless.upload.max_commits", 2).build();
            }
        }) {
            List<StatelessCommitRef> commitRefs = testHarness.generateIndexCommits(2);
            // First commit
            testHarness.commitService.onCommitCreation(commitRefs.get(0));
            final var currentVirtualBcc = testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId);
            assertThat(currentVirtualBcc, notNullValue());
            assertThat(currentVirtualBcc.isFrozen(), is(false));

            // Second commit
            testHarness.commitService.onCommitCreation(commitRefs.get(1));
            assertThat(testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId), nullValue());
            getAndAssertBccWithGenerations(
                testHarness.getShardContainer(),
                commitRefs.get(0).getGeneration(),
                commitRefs.stream().map(StatelessCommitRef::getGeneration).toList()
            );
        }
    }

    public void testShouldOnlyUploadVirtualBccWhenOverMaxSizeLimit() throws Exception {
        long uploadMaxSize = randomLongBetween(1, ByteSizeValue.ofKb(20).getBytes());

        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put("stateless.upload.max_commits", 100)
                    .put("stateless.upload.max_size", uploadMaxSize + "b")
                    .build();
            }
        }) {
            // Add a previous vbcc that may have generational files since this impacts VBCC size calculation.
            // Generational files will only be present if there is more than one commit.
            var commitsWithGenerationalFiles = testHarness.generateCommitsWithGenerationalFiles(randomIntBetween(1, 5));
            for (var commitRef : commitsWithGenerationalFiles) {
                testHarness.commitService.onCommitCreation(commitRef);
            }
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(
                testHarness.shardId,
                commitsWithGenerationalFiles.getLast().getGeneration()
            );

            // Reference that we use to know the size of the uploaded commit.
            var referenceVbcc = new VirtualBatchedCompoundCommit(
                testHarness.shardId,
                "node-id",
                primaryTerm,
                commitsWithGenerationalFiles.getLast().getGeneration() + 1,
                fileName -> testHarness.commitService.getBlobLocation(testHarness.shardId, fileName),
                ESTestCase::randomNonNegativeLong,
                testHarness.sharedCacheService.getRegionSize(),
                randomIntBetween(0, testHarness.sharedCacheService.getRegionSize())
            );

            do {
                VirtualBatchedCompoundCommit currentVbcc = testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId);
                if (currentVbcc != null) {
                    // The VBCC is not uploaded yet so must below the threshold.
                    assertTrue(currentVbcc.sizeInBytesExcludingCopiedGenerationalFiles() < uploadMaxSize);
                    assertTrue(currentVbcc.sizeInBytesExcludingCopiedGenerationalFiles() <= currentVbcc.getTotalSizeInBytes());
                }

                StatelessCommitRef commitRef = testHarness.generateIndexCommits(1).get(0);
                referenceVbcc.appendCommit(
                    commitRef,
                    testHarness.commitService.useReplicatedRanges(),
                    new TimestampFieldValueRange(100, 200)
                );
                testHarness.commitService.onCommitCreation(commitRef);
            } while (testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId) != null);

            // Should upload based on the size excluding copied generational files.
            assertTrue(referenceVbcc.sizeInBytesExcludingCopiedGenerationalFiles() >= uploadMaxSize);
            // `sizeInBytesExcludingCopiedGenerationalFiles` is <= total size so both should be true.
            assertTrue(referenceVbcc.getTotalSizeInBytes() >= uploadMaxSize);
        }
    }

    public void testMarkCommitDeletedWithMultipleCCsPerBCC() throws Exception {
        var fakeSearchNode = new FakeSearchNode(threadPool);
        Set<StaleCompoundCommit> deletedBCCs = ConcurrentCollections.newConcurrentSet();
        int commitsPerBCC = 2;
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
                    @Override
                    protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                        deletedBCCs.add(staleCompoundCommit);
                    }
                };
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }

            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), commitsPerBCC)
                    .build();
            }

        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;
            List<StatelessCommitRef> nonMergedCommits = new ArrayList<>();
            List<PrimaryTermAndGeneration> bccsWithNonMergedCommits = new ArrayList<>();

            var numberOfBCCs = randomIntBetween(2, 3);
            for (int i = 0; i < numberOfBCCs; i++) {
                List<StatelessCommitRef> commits = testHarness.generateIndexCommitsWithoutMergeOrDeletion(commitsPerBCC);
                nonMergedCommits.addAll(commits);

                commitService.onCommitCreation(commits.get(0));
                final var currentVirtualBcc = testHarness.commitService.getCurrentVirtualBcc(shardId);
                assertThat(currentVirtualBcc, notNullValue());
                assertThat(currentVirtualBcc.isFrozen(), is(false));
                bccsWithNonMergedCommits.add(currentVirtualBcc.getPrimaryTermAndGeneration());

                commitService.onCommitCreation(commits.get(1));
                assertThat(commitService.getCurrentVirtualBcc(shardId), nullValue());

                waitUntilBCCIsUploaded(commitService, shardId, currentVirtualBcc.getPrimaryTermAndGeneration().generation());
            }

            // Force merge so we can delete all previous commits
            var mergedCommit = testHarness.generateIndexCommits(1, true, false, generation -> {}).get(0);
            commitService.onCommitCreation(mergedCommit);
            commitService.ensureMaxGenerationToUploadForFlush(shardId, mergedCommit.getGeneration());

            waitUntilBCCIsUploaded(commitService, shardId, mergedCommit.getGeneration());

            assertThat(deletedBCCs, is(empty()));

            for (StatelessCommitRef commit : nonMergedCommits) {
                commitService.markCommitDeleted(shardId, commit.getGeneration());
                if (randomBoolean()) {
                    commitService.markCommitDeleted(shardId, commit.getGeneration());
                }
            }

            assertThat(deletedBCCs, is(empty()));

            var indexEngineLocalReaderListenerForShard = commitService.getIndexEngineLocalReaderListenerForShard(shardId);
            PrimaryTermAndGeneration mergePrimaryTermAndGeneration = new PrimaryTermAndGeneration(
                primaryTerm,
                mergedCommit.getGeneration()
            );
            indexEngineLocalReaderListenerForShard.onLocalReaderClosed(
                bccsWithNonMergedCommits.get(bccsWithNonMergedCommits.size() - 1).generation(),
                Set.of(mergePrimaryTermAndGeneration)
            );
            fakeSearchNode.respondWithUsedCommitsToUploadNotify(mergePrimaryTermAndGeneration, mergePrimaryTermAndGeneration);

            // We need assertBusy as we do an incRef for the BlobReference before we start the BCC upload
            // (in StatelessCommitService#createAndRunCommitUpload) and decRef once the BCC is uploaded,
            // a new commit notification is sent and the listener finishes, even-though we wait until the
            // new commit notification is sent, there's still a slight chance of the upload decRef running
            // after we call commitService.unregister.
            var expectedDeletedBCCs = bccsWithNonMergedCommits.stream()
                .map(bccGeneration -> new StaleCompoundCommit(shardId, bccGeneration, primaryTerm))
                .collect(Collectors.toSet());
            assertBusy(() -> assertThat(deletedBCCs, is(equalTo(expectedDeletedBCCs))));
        }
    }

    public void testMarkCommitDeletedIsIdempotent() throws Exception {
        var fakeSearchNode = new FakeSearchNode(threadPool);
        Set<StaleCompoundCommit> deletedCommits = ConcurrentCollections.newConcurrentSet();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected StatelessCommitCleaner createCommitCleaner(
                StatelessClusterConsistencyService consistencyService,
                ThreadPool threadPool,
                ObjectStoreService objectStoreService
            ) {
                return new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)) {
                    @Override
                    protected void deleteCommit(StaleCompoundCommit staleCompoundCommit) {
                        deletedCommits.add(staleCompoundCommit);
                    }
                };
            }

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return fakeSearchNode;
            }
        }) {
            var shardId = testHarness.shardId;
            var commitService = testHarness.commitService;

            var numberOfCommits = randomIntBetween(2, 4);
            List<StatelessCommitRef> commits = testHarness.generateIndexCommits(numberOfCommits, randomBoolean());

            for (StatelessCommitRef commitRef : commits) {
                commitService.onCommitCreation(commitRef);
                commitService.ensureMaxGenerationToUploadForFlush(shardId, commitRef.getGeneration());
                waitUntilBCCIsUploaded(commitService, shardId, commitRef.getGeneration());

                // Wait until the new commit notification is sent
                fakeSearchNode.getListenerForNewCommitUpload(
                    new PrimaryTermAndGeneration(commitRef.getPrimaryTerm(), commitRef.getGeneration())
                ).get();

                if (randomBoolean()) {
                    // Call at least 3 times, ensuring that we do not decRef more than once and delete the blob accidentally
                    var numberOfCalls = randomIntBetween(3, 5);
                    for (int i = 0; i < numberOfCalls; i++) {
                        commitService.markCommitDeleted(shardId, commitRef.getGeneration());
                    }
                }
            }

            assertThat(deletedCommits, is(empty()));

            commitService.markIndexDeleting(List.of(testHarness.shardId));
            commitService.delete(shardId);
            commitService.closeShard(testHarness.shardId);
            commitService.unregister(shardId);

            // We need assertBusy as we do an incRef for the BlobReference before we start the BCC upload
            // (in StatelessCommitService#createAndRunCommitUpload) and decRef once the BCC is uploaded,
            // a new commit notification is sent and the listener finishes, even-though we wait until the
            // new commit notification is sent, there's still a slight chance of the upload decRef running
            // after we call commitService.unregister.
            assertBusy(() -> assertThat(deletedCommits, is(equalTo(staleCommits(commits, shardId)))));
        }
    }

    public void testReadVirtualBatchedCompoundCommitChunkWillWorkForHugeVBCC() throws IOException {
        final VirtualBatchedCompoundCommit virtualBcc = mock(VirtualBatchedCompoundCommit.class);
        final long vbccSize = randomLongBetween(Long.MAX_VALUE / 2, Long.MAX_VALUE);
        when(virtualBcc.getTotalSizeInBytes()).thenReturn(vbccSize);
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected StatelessCommitService createCommitService() {
                return new StatelessCommitService(
                    nodeSettings,
                    clusterService,
                    objectStoreService,
                    indicesService,
                    () -> clusterService.localNode().getEphemeralId(),
                    this::getShardRoutingTable,
                    clusterService.threadPool(),
                    client,
                    new StatelessCommitCleaner(null, null, mock(ObjectStoreService.class)),
                    sharedCacheService,
                    warmingService,
                    telemetryProvider,
                    featureService
                ) {
                    @Override
                    protected ShardCommitState createShardCommitState(
                        ShardId shardId,
                        long primaryTerm,
                        BooleanSupplier inititalizingNoSearchSupplier,
                        Supplier<MappingLookup> mappingLookupSupplier,
                        TriConsumer<
                            Long,
                            GlobalCheckpointListeners.GlobalCheckpointListener,
                            TimeValue> addGlobalCheckpointListenerFunction,
                        Runnable triggerTranslogReplicator
                    ) {
                        return new ShardCommitState(
                            shardId,
                            primaryTerm,
                            inititalizingNoSearchSupplier,
                            mappingLookupSupplier,
                            addGlobalCheckpointListenerFunction,
                            triggerTranslogReplicator
                        ) {
                            @Override
                            public VirtualBatchedCompoundCommit getVirtualBatchedCompoundCommit(
                                PrimaryTermAndGeneration primaryTermAndGeneration
                            ) {
                                return virtualBcc;
                            }
                        };
                    }
                };
            }
        }) {
            final long primaryTerm = randomLongBetween(1, 42);
            final long generation = randomLongBetween(1, 9999);
            final long offset = randomLongBetween(0, Long.MAX_VALUE / 2);
            final int length = randomNonNegativeInt();
            final var request = new GetVirtualBatchedCompoundCommitChunkRequest(
                testHarness.shardId,
                primaryTerm,
                generation,
                offset,
                length,
                "_na_"
            );
            final StreamOutput output = mock(StreamOutput.class);
            testHarness.commitService.readVirtualBatchedCompoundCommitChunk(request, output);

            final long effectiveLength;
            final long availableVbccSize = vbccSize - offset;
            if (availableVbccSize > Integer.MAX_VALUE) {
                effectiveLength = length;
            } else {
                effectiveLength = length < availableVbccSize ? length : availableVbccSize;
            }
            verify(virtualBcc, times(1)).getBytesByRange(eq(offset), eq(effectiveLength), eq(output));
        }
    }

    private BatchedCompoundCommit getAndAssertBccWithGenerations(BlobContainer shardContainer, long bccGeneration, List<Long> ccGenerations)
        throws Exception {
        assert bccGeneration == ccGenerations.get(0);
        final AtomicReference<BatchedCompoundCommit> bccRef = new AtomicReference<>();
        assertBusy(() -> {
            final String expectedBccBlobName = blobNameFromGeneration(bccGeneration);
            final BlobMetadata blobMedata = shardContainer.listBlobs(OperationPurpose.INDICES)
                .values()
                .stream()
                .filter(blobMetadata -> blobMetadata.name().equals(expectedBccBlobName))
                .findFirst()
                .orElseThrow(() -> new AssertionError("commit blob not found"));
            final var batchedCompoundCommit = BatchedCompoundCommit.readFromStore(
                expectedBccBlobName,
                blobMedata.length(),
                (blobName, offset, length) -> new InputStreamStreamInput(
                    shardContainer.readBlob(OperationPurpose.INDICES, blobName, offset, length)
                ),
                true
            );
            assertThat(
                batchedCompoundCommit.compoundCommits().stream().map(StatelessCompoundCommit::generation).toList(),
                equalTo(ccGenerations)
            );
            bccRef.set(batchedCompoundCommit);
        });
        return bccRef.get();
    }

    public void testDoesNotCloseCommitReferenceOnceAppended() throws IOException {
        final var expectedException = new AssertionError("failure after append");
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {

            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                return new NodeClient(nodeSettings, threadPool, TestProjectResolvers.alwaysThrow()) {
                    @Override
                    public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                        ActionType<Response> action,
                        Request request,
                        ActionListener<Response> listener
                    ) {
                        throw expectedException;
                    }
                };
            }
        }) {
            final StatelessCommitRef commitRef = spy(testHarness.generateIndexCommits(1).get(0));
            assertThat(
                expectThrows(AssertionError.class, () -> testHarness.commitService.onCommitCreation(commitRef)),
                sameInstance(expectedException)
            );
            final var virtualBcc = testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId);
            assertThat(virtualBcc.getLastPendingCompoundCommit().getCommitReference(), sameInstance(commitRef));
            verify(commitRef, never()).close();
        }
    }

    public void testOldestPendingUploadCommitCalculation() throws IOException {
        var time = new AtomicLong(1000);

        var commitUploadStarted = new CyclicBarrier(2);
        var commitUploadBlocked = new CyclicBarrier(2);

        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                class WrappedBlobContainer extends FilterBlobContainer {
                    WrappedBlobContainer(BlobContainer delegate) {
                        super(delegate);
                    }

                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return new WrappedBlobContainer(child);
                    }

                    @Override
                    public void writeBlobAtomic(
                        OperationPurpose purpose,
                        String blobName,
                        InputStream inputStream,
                        long blobSize,
                        boolean failIfAlreadyExists
                    ) throws IOException {
                        assertTrue(blobName, BccBlob.startsWithBlobPrefix(blobName));
                        safeAwait(commitUploadStarted);
                        safeAwait(commitUploadBlocked);
                        super.writeBlobAtomic(purpose, blobName, inputStream, blobSize, failIfAlreadyExists);
                    }
                }

                return new WrappedBlobContainer(innerContainer);
            }

            @Override
            protected ThreadPool createThreadPool(Settings nodeSettings) {
                return new TestThreadPool("test", nodeSettings, StatelessPlugin.statelessExecutorBuilders(nodeSettings, true)) {
                    @Override
                    public long relativeTimeInMillis() {
                        return time.get();
                    }
                };
            }

            @Override
            protected Settings nodeSettings() {
                // Disable commit uploads unless we trigger them in the test.
                return Settings.builder().put(super.nodeSettings()).put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 100).build();
            }
        }) {
            time.set(10);

            StatelessCommitRef commit1Ref = testHarness.generateIndexCommits(1).get(0);
            testHarness.commitService.onCommitCreation(commit1Ref);
            testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit1Ref.getGeneration());

            safeAwait(commitUploadStarted);

            // There is only one pending upload commit so it is also the oldest.
            var shardStatsCommit1Pending = testHarness.commitService.getShardCommitStats().findFirst().get();
            assertEquals(Long.valueOf(10), shardStatsCommit1Pending.oldestCommitUploadStartTimeRelativeMillis());

            safeAwait(commitUploadBlocked);
            waitUntilBCCIsUploaded(testHarness.commitService, testHarness.shardId, commit1Ref.getGeneration());

            // Since there are no commits pending upload, the oldest commit is now undefined.
            var shardStatsCommit1Uploaded = testHarness.commitService.getShardCommitStats().findFirst().get();
            assertEquals(null, shardStatsCommit1Uploaded.oldestCommitUploadStartTimeRelativeMillis());

            time.set(20);

            StatelessCommitRef commit2Ref = testHarness.generateIndexCommits(1).get(0);
            testHarness.commitService.onCommitCreation(commit2Ref);
            testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit2Ref.getGeneration());

            // Same idea as above
            safeAwait(commitUploadStarted);
            var shardStatsCommit2Pending = testHarness.commitService.getShardCommitStats().findFirst().get();
            assertEquals(Long.valueOf(20), shardStatsCommit2Pending.oldestCommitUploadStartTimeRelativeMillis());

            // But now we'll create another commit that should become the oldest after upload of previous generation.
            time.set(30);

            StatelessCommitRef commit3Ref = testHarness.generateIndexCommits(1).get(0);
            testHarness.commitService.onCommitCreation(commit3Ref);
            testHarness.commitService.getCurrentVirtualBcc(testHarness.shardId);
            testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit3Ref.getGeneration());

            safeAwait(commitUploadBlocked);
            waitUntilBCCIsUploaded(testHarness.commitService, testHarness.shardId, commit2Ref.getGeneration());

            // Commit3 should now be the oldest
            var shardStatsCommit2Uploaded = testHarness.commitService.getShardCommitStats().findFirst().get();
            assertEquals(Long.valueOf(30), shardStatsCommit2Uploaded.oldestCommitUploadStartTimeRelativeMillis());

            // Unblock commit3 upload.
            safeAwait(commitUploadStarted);
            safeAwait(commitUploadBlocked);

            testHarness.commitService.closeShard(testHarness.shardId);
            var shardStatsAfterClose = testHarness.commitService.getShardCommitStats().findFirst();
            // No stats for closed shards.
            assertTrue(shardStatsAfterClose.isEmpty());
        }
    }

    private Set<StaleCompoundCommit> staleCommits(List<StatelessCommitRef> commits, ShardId shardId) {
        return commits.stream().map(commit -> staleCommit(shardId, commit)).collect(Collectors.toSet());
    }

    private StaleCompoundCommit staleCommit(ShardId shardId, StatelessCommitRef commit) {
        return staleCommit(shardId, new PrimaryTermAndGeneration(primaryTerm, commit.getGeneration()));
    }

    private StaleCompoundCommit staleCommit(ShardId shardId, PrimaryTermAndGeneration bccTermAndGeneration) {
        return new StaleCompoundCommit(shardId, bccTermAndGeneration, primaryTerm);
    }

    private static BlobLocation blobLocation(PrimaryTermAndGeneration bccTermAndGeneration, long offset, long fileLength) {
        return new BlobLocation(new BccBlob(bccTermAndGeneration), offset, fileLength);
    }

    private static class FakeSearchNode extends NoOpNodeClient {

        record NotificationFuture(
            PlainActionFuture<ActionListener<NewCommitNotificationResponse>> notification,
            PlainActionFuture<ActionListener<NewCommitNotificationResponse>> upload
        ) {}

        private final Map<PrimaryTermAndGeneration, NotificationFuture> generationPendingListeners = ConcurrentCollections
            .newConcurrentMap();
        private final Map<PrimaryTermAndGeneration, StatelessCompoundCommit> notifiedCommits = ConcurrentCollections.newConcurrentMap();
        private DiscoveryNode searchDiscoveryNode = null;
        private boolean doNotReturnCommitsOnNewNotification = false;

        FakeSearchNode(ThreadPool threadPool) {
            super(threadPool);
        }

        /**
         * The {@link TransportFetchShardCommitsInUseAction} needs the {@link DiscoveryNode} to create a response instance.
         */
        private void setSearchDiscoveryNode(DiscoveryNode searchDiscoveryNode) {
            this.searchDiscoveryNode = searchDiscoveryNode;
        }

        /**
         * Ignores any {@link #generationPendingListeners} and instead returns an empty set of commits for any
         * TransportNewCommitNotificationAction.
         */
        private void doNotReturnCommitsOnNewNotification(boolean val) {
            this.doNotReturnCommitsOnNewNotification = val;
        }

        void respondWithUsedCommits(PrimaryTermAndGeneration primaryTermAndGeneration, PrimaryTermAndGeneration... usedCommits) {
            // Ensure that the fake search node has been notified with all the commits, so we're able to resolve their BCC dependencies
            // and use them to notify back the index node
            getListenerForNewCommitNotification(primaryTermAndGeneration).actionGet();
            for (PrimaryTermAndGeneration usedCommit : usedCommits) {
                getListenerForNewCommitNotification(usedCommit).actionGet();
            }
            Set<PrimaryTermAndGeneration> allOpenBCCs = Arrays.stream(usedCommits)
                .map(notifiedCommits::get)
                .flatMap(statelessCompoundCommit -> {
                    Objects.requireNonNull(statelessCompoundCommit);
                    return BatchedCompoundCommit.computeReferencedBCCGenerations(statelessCompoundCommit).stream();
                })
                .collect(Collectors.toSet());
            respondWithUsedCommits(primaryTermAndGeneration, allOpenBCCs);
        }

        void respondWithUsedCommits(PrimaryTermAndGeneration primaryTermAndGeneration, Set<PrimaryTermAndGeneration> usedCommits) {
            getListenerForNewCommitNotification(primaryTermAndGeneration).actionGet()
                .onResponse(new NewCommitNotificationResponse(usedCommits));
        }

        void respondWithUsedCommitsToUploadNotify(
            PrimaryTermAndGeneration primaryTermAndGeneration,
            PrimaryTermAndGeneration... usedCommits
        ) {
            // Ensure that the fake search node has been notified with all the commits, so we're able to resolve their BCC dependencies
            // and use them to notify back the index node
            getListenerForNewCommitNotification(primaryTermAndGeneration).actionGet();
            for (PrimaryTermAndGeneration usedCommit : usedCommits) {
                getListenerForNewCommitNotification(usedCommit).actionGet();
            }
            Set<PrimaryTermAndGeneration> allOpenBCCs = Arrays.stream(usedCommits)
                .map(notifiedCommits::get)
                .flatMap(statelessCompoundCommit -> {
                    Objects.requireNonNull(statelessCompoundCommit);
                    return BatchedCompoundCommit.computeReferencedBCCGenerations(statelessCompoundCommit).stream();
                })
                .collect(Collectors.toSet());
            getListenerForNewCommitUpload(primaryTermAndGeneration).actionGet().onResponse(new NewCommitNotificationResponse(allOpenBCCs));
        }

        private PlainActionFuture<ActionListener<NewCommitNotificationResponse>> getListenerForNewCommitNotification(
            PrimaryTermAndGeneration primaryTermAndGeneration
        ) {
            return getNotificationFuture(primaryTermAndGeneration).notification;
        }

        private PlainActionFuture<ActionListener<NewCommitNotificationResponse>> getListenerForNewCommitUpload(
            PrimaryTermAndGeneration primaryTermAndGeneration
        ) {
            return getNotificationFuture(primaryTermAndGeneration).upload;
        }

        private NotificationFuture getNotificationFuture(PrimaryTermAndGeneration primaryTermAndGeneration) {
            return generationPendingListeners.computeIfAbsent(
                primaryTermAndGeneration,
                unused -> new NotificationFuture(new PlainActionFuture<>(), new PlainActionFuture<>())
            );
        }

        synchronized void onNewNotification(NewCommitNotificationRequest request, ActionListener<NewCommitNotificationResponse> listener) {
            if (doNotReturnCommitsOnNewNotification) {
                listener.onResponse(new NewCommitNotificationResponse(Set.of()));
                return;
            }

            notifiedCommits.putIfAbsent(request.getCompoundCommit().primaryTermAndGeneration(), request.getCompoundCommit());
            getNotificationFuture(request.getCompoundCommit().primaryTermAndGeneration()).notification.onResponse(listener);

            if (request.isUploaded()) {
                PrimaryTermAndGeneration bccPTG = new PrimaryTermAndGeneration(
                    request.getCompoundCommit().primaryTerm(),
                    request.getBatchedCompoundCommitGeneration()
                );
                ActionListener<NewCommitNotificationResponse> runOnce = ActionListener.notifyOnce(listener);
                for (PrimaryTermAndGeneration commit : notifiedCommits.keySet()) {
                    if (commit.onOrBefore(request.getCompoundCommit().primaryTermAndGeneration()) && commit.onOrAfter(bccPTG)) {
                        // The commit notification listener is added for every commit uploaded. However, the actual notification is only
                        // sent once. So limit to notifying back only once.
                        getNotificationFuture(commit).upload.onResponse(runOnce);
                    }
                }
            }
        }

        /**
         * Handles canned (preset) responses to any {@link TransportNewCommitNotificationAction} and
         * {@link TransportFetchShardCommitsInUseAction} requests.
         */
        @Override
        @SuppressWarnings("unchecked")
        public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
            ActionType<Response> action,
            Request request,
            ActionListener<Response> listener
        ) {
            assert action == TransportNewCommitNotificationAction.TYPE || action == TransportFetchShardCommitsInUseAction.TYPE
                : "Unexpected ActionType: " + action;
            if (request instanceof NewCommitNotificationRequest) {
                onNewNotification((NewCommitNotificationRequest) request, (ActionListener<NewCommitNotificationResponse>) listener);
            } else {
                assert request instanceof FetchShardCommitsInUseAction.Request : "Unexpected request type: " + request.getClass().getName();
                assert searchDiscoveryNode != null;

                // Always return an empty commits-in-use response.
                ((ActionListener<FetchShardCommitsInUseAction.Response>) listener).onResponse(
                    new FetchShardCommitsInUseAction.Response(
                        ClusterName.DEFAULT,
                        List.of(new FetchShardCommitsInUseAction.NodeResponse(searchDiscoveryNode, Set.of())),
                        List.of()
                    )
                );
            }

        }
    }

    public static void waitUntilBCCIsUploaded(StatelessCommitService commitService, ShardId shardId, long bccGeneration) {
        PlainActionFuture<Void> future = new PlainActionFuture<>();
        commitService.addListenerForUploadedGeneration(shardId, bccGeneration, future);
        future.actionGet();
    }

    public static ClusterState clusterStateWithPrimaryAndSearchShards(ShardId shardId, int searchNodes) {
        var indexNode = DiscoveryNodeUtils.create(
            "index_node",
            buildNewFakeTransportAddress(),
            Map.of(),
            Set.of(DiscoveryNodeRole.INDEX_ROLE, DiscoveryNodeRole.MASTER_ROLE)
        );

        var primaryShard = newShardRouting(shardId, indexNode.getId(), true, ShardRoutingState.STARTED);

        var discoveryNodes = DiscoveryNodes.builder().add(indexNode).localNodeId(indexNode.getId()).masterNodeId(indexNode.getId());
        // Every node supports the features of the stateless plugin, as the cluster state tracks them per node
        var nodeFeatures = new StatelessFeatures().getFeatures().stream().map(NodeFeature::id).collect(Collectors.toUnmodifiableSet());
        var clusterState = ClusterState.builder(ClusterName.DEFAULT).putNodeFeatures(indexNode.getId(), nodeFeatures);

        var indexRoutingTable = IndexRoutingTable.builder(shardId.getIndex()).addShard(primaryShard);

        for (int i = 0; i < searchNodes; i++) {
            var searchNode = DiscoveryNodeUtils.create(
                "search_node" + i,
                buildNewFakeTransportAddress(),
                Map.of(),
                Set.of(DiscoveryNodeRole.SEARCH_ROLE)
            );
            discoveryNodes.add(searchNode);
            clusterState.putNodeFeatures(searchNode.getId(), nodeFeatures);

            indexRoutingTable.addShard(
                shardRoutingBuilder(shardId, searchNode.getId(), false, ShardRoutingState.STARTED).withRole(ShardRouting.Role.SEARCH_ONLY)
                    .build()
            );
        }

        return clusterState.nodes(discoveryNodes.build())
            .metadata(
                Metadata.builder()
                    .put(
                        IndexMetadata.builder(shardId.getIndex().getName())
                            .settings(
                                Settings.builder()
                                    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 1)
                                    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 1)
                                    .put(IndexMetadata.SETTING_VERSION_CREATED, IndexVersion.current())
                            )
                    )
                    .build()
            )
            .routingTable(RoutingTable.builder().add(indexRoutingTable).build())
            .build();
    }

    /// A compaction ratio that no blob of these tests satisfies
    private static final double NEVER_COMPACT_RATIO = 1_000_000d;

    private static void setGenerationalFilesCompactionRatio(FakeStatelessNode testHarness, double ratio) {
        testHarness.clusterSettings.applySettings(
            Settings.builder().put(STATELESS_GENERATIONAL_FILES_COMPACTION_RATIO.getKey(), ratio).build()
        );
    }

    private static void setNodeFeatures(FakeStatelessNode testHarness, Map<String, Set<String>> nodeFeatures) {
        ClusterServiceUtils.setState(
            testHarness.clusterService,
            ClusterState.builder(testHarness.clusterService.state()).nodeFeatures(nodeFeatures).build()
        );
    }

    /// Returns the single generational file added by the commit
    private static String generationalFileAddedBy(StatelessCommitRef commit) {
        var generationalFiles = commit.getAdditionalFiles().stream().filter(StatelessCompoundCommit::isGenerationalFile).toList();
        assertThat(generationalFiles, hasSize(1));
        return generationalFiles.getFirst();
    }

    /// Returns a hollow version of the commit
    private static StatelessCommitRef hollow(StatelessCommitRef commit) {
        return new StatelessCommitRef(
            commit.getShardId(),
            new Engine.IndexCommitRef(commit.getIndexCommit(), () -> {}),
            commit.getAdditionalFiles(),
            commit.getPrimaryTerm(),
            HOLLOW_TRANSLOG_RECOVERY_START_FILE,
            -1L
        );
    }

    /// Appends the commit and uploads it in a BCC of its own
    private static void uploadInOwnBcc(FakeStatelessNode testHarness, StatelessCommitRef commit) {
        testHarness.commitService.onCommitCreation(commit);
        testHarness.commitService.ensureMaxGenerationToUploadForFlush(testHarness.shardId, commit.getGeneration());
        waitUntilBCCIsUploaded(testHarness.commitService, testHarness.shardId, commit.getGeneration());
    }

    /// Reads the first compound commit of the BCC blob of the given generation from the object store
    private StatelessCompoundCommit readFirstCompoundCommit(FakeStatelessNode testHarness, long bccGeneration) throws IOException {
        var blobContainer = testHarness.objectStoreService.getProjectBlobContainer(testHarness.shardId, primaryTerm);
        try (InputStream inputStream = blobContainer.readBlob(OperationPurpose.INDICES, blobNameFromGeneration(bccGeneration))) {
            return StatelessCompoundCommit.readFromStore(new InputStreamStreamInput(inputStream));
        }
    }

    /// Returns the generation of the BCC blob the compound commit references the file at
    private static long blobGeneration(StatelessCompoundCommit compoundCommit, String fileName) {
        return compoundCommit.commitFiles().get(fileName).getBatchedCompoundCommitTermAndGeneration().generation();
    }

    /// Returns the generation of the BCC blob the node reads the file from
    private static long readerBlobGeneration(FakeStatelessNode testHarness, String fileName) {
        return testHarness.commitService.getBlobLocation(testHarness.shardId, fileName)
            .getBatchedCompoundCommitTermAndGeneration()
            .generation();
    }

    private ArrayList<String> returnInternalFiles(FakeStatelessNode testHarness, List<String> compoundCommitFiles) throws IOException {
        ArrayList<String> filesOnObjectStore = new ArrayList<>();
        for (String commitFile : compoundCommitFiles) {
            BlobContainer blobContainer = testHarness.objectStoreService.getProjectBlobContainer(testHarness.shardId, primaryTerm);
            try (InputStream inputStream = blobContainer.readBlob(randomFrom(OperationPurpose.values()), commitFile)) {
                StatelessCompoundCommit compoundCommit = StatelessCompoundCommit.readFromStore(new InputStreamStreamInput(inputStream));
                compoundCommit.commitFiles()
                    .entrySet()
                    .stream()
                    .filter(e -> e.getValue().blobName().equals(commitFile))
                    .forEach(e -> filesOnObjectStore.add(e.getKey()));

            }
        }
        return filesOnObjectStore;
    }

    private static CheckedBiConsumer<String, CheckedRunnable<IOException>, IOException> fileCapture(Set<String> uploadedFiles) {
        return (s, r) -> {
            r.run();
            uploadedFiles.add(s);
        };
    }

    private FakeStatelessNode createNode(
        CheckedBiConsumer<String, CheckedRunnable<IOException>, IOException> commitFileConsumer,
        CheckedBiConsumer<String, CheckedRunnable<IOException>, IOException> compoundCommitFileConsumer
    ) throws IOException {
        int maxCommits = randomBoolean() ? STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getDefault(Settings.EMPTY) : randomIntBetween(1, 10);
        return createNode(commitFileConsumer, compoundCommitFileConsumer, maxCommits);
    }

    private FakeStatelessNode createNode(
        CheckedBiConsumer<String, CheckedRunnable<IOException>, IOException> commitFileConsumer,
        CheckedBiConsumer<String, CheckedRunnable<IOException>, IOException> compoundCommitFileConsumer,
        int maxCommits
    ) throws IOException {
        return new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {

                class WrappedBlobContainer extends FilterBlobContainer {
                    WrappedBlobContainer(BlobContainer delegate) {
                        super(delegate);
                    }

                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return new WrappedBlobContainer(child);
                    }

                    @Override
                    public void writeBlob(
                        OperationPurpose purpose,
                        String blobName,
                        InputStream inputStream,
                        long blobSize,
                        boolean failIfAlreadyExists
                    ) throws IOException {
                        assertFalse(blobName, blobName.startsWith(IndexFileNames.SEGMENTS));
                        commitFileConsumer.accept(
                            blobName,
                            () -> super.writeBlob(purpose, blobName, inputStream, blobSize, failIfAlreadyExists)
                        );
                    }

                    @Override
                    public void writeMetadataBlob(
                        OperationPurpose purpose,
                        String blobName,
                        boolean failIfAlreadyExists,
                        boolean atomic,
                        CheckedConsumer<OutputStream, IOException> writer
                    ) throws IOException {
                        throw new AssertionError("writeMetadataBlob should not be called");
                    }

                    @Override
                    public void writeBlobAtomic(
                        OperationPurpose purpose,
                        String blobName,
                        InputStream inputStream,
                        long blobSize,
                        boolean failIfAlreadyExists
                    ) throws IOException {
                        assertTrue(blobName, BccBlob.startsWithBlobPrefix(blobName));
                        compoundCommitFileConsumer.accept(
                            blobName,
                            () -> super.writeBlobAtomic(purpose, blobName, inputStream, blobSize, failIfAlreadyExists)
                        );
                    }

                    @Override
                    public void writeBlobAtomic(
                        OperationPurpose purpose,
                        String blobName,
                        BytesReference bytes,
                        boolean failIfAlreadyExists
                    ) {
                        throw new AssertionError("writeBlobAtomic with BytesReference should not be called");
                    }
                }

                return new WrappedBlobContainer(innerContainer);
            }

            @Override
            protected Settings nodeSettings() {
                return Settings.builder().put(super.nodeSettings()).put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), maxCommits).build();
            }
        };
    }

    public static void markDeletedAndLocalUnused(
        List<StatelessCommitRef> usedCommits,
        List<StatelessCommitRef> unusedCommits,
        StatelessCommitService commitService,
        ShardId shardId
    ) {
        markLocalUnusedAndMaybeDeleted(usedCommits, unusedCommits, commitService, shardId, true);
    }

    public static void markLocalUnused(
        List<StatelessCommitRef> usedCommits,
        List<StatelessCommitRef> unusedCommits,
        StatelessCommitService commitService,
        ShardId shardId
    ) {
        markLocalUnusedAndMaybeDeleted(usedCommits, unusedCommits, commitService, shardId, false);
    }

    private static void markLocalUnusedAndMaybeDeleted(
        List<StatelessCommitRef> usedCommits,
        List<StatelessCommitRef> unusedCommits,
        StatelessCommitService commitService,
        ShardId shardId,
        boolean markDeleted
    ) {
        var indexEngineLocalReaderListenerForShard = commitService.getIndexEngineLocalReaderListenerForShard(shardId);
        Map<Long, Set<PrimaryTermAndGeneration>> openReaders = Stream.concat(usedCommits.stream(), unusedCommits.stream())
            .collect(
                Collectors.toMap(
                    FilterIndexCommit::getGeneration,
                    commit -> resolveBCCDependenciesForCommit(commitService, shardId, getPrimaryTermAndGenerationForCommit(commit))
                )
            );

        for (StatelessCommitRef indexCommit : unusedCommits) {
            var referencedBCCs = openReaders.remove(indexCommit.getGeneration());
            assert referencedBCCs.isEmpty() == false;

            Set<PrimaryTermAndGeneration> openLocalBCCs = openReaders.values()
                .stream()
                .flatMap(Collection::stream)
                .collect(Collectors.toSet());
            long bccHoldingCommit = referencedBCCs.stream().max(PrimaryTermAndGeneration::compareTo).get().generation();

            boolean deleteFirst = markDeleted && randomBoolean();
            if (deleteFirst == false) {
                indexEngineLocalReaderListenerForShard.onLocalReaderClosed(bccHoldingCommit, openLocalBCCs);
            }
            if (markDeleted) {
                commitService.markCommitDeleted(shardId, indexCommit.getGeneration());
            }
            if (deleteFirst || randomBoolean()) {
                indexEngineLocalReaderListenerForShard.onLocalReaderClosed(bccHoldingCommit, openLocalBCCs);
            }
        }
    }

    private static PrimaryTermAndGeneration getPrimaryTermAndGenerationForCommit(StatelessCommitRef initialCommit) {
        return new PrimaryTermAndGeneration(initialCommit.getPrimaryTerm(), initialCommit.getGeneration());
    }

    private static Set<PrimaryTermAndGeneration> resolveBCCDependenciesForCommit(
        StatelessCommitService commitService,
        ShardId shardId,
        PrimaryTermAndGeneration commit
    ) {
        return commitService.getCommitBCCResolverForShard(shardId).resolveReferencedBCCsForCommit(commit.generation());
    }

    private void randomlyUseInitializingEmpty(FakeStatelessNode testHarness) {
        if (randomBoolean()) {
            testHarness.commitService.closeShard(testHarness.shardId);
            testHarness.commitService.unregister(testHarness.shardId);
            testHarness.commitService.register(
                testHarness.shardId,
                primaryTerm,
                () -> true,
                () -> MappingLookup.EMPTY,
                (checkpoint, gcpListener, timeout) -> {
                    gcpListener.accept(Long.MAX_VALUE, null);
                },
                () -> {}
            );
        }
    }

    public static ObjectStoreService.IndexingShardState readIndexingShardState(FakeStatelessNode node, long primaryTerm) {
        var future = new PlainActionFuture<ObjectStoreService.IndexingShardState>();
        ObjectStoreService.readIndexingShardState(
            IndexBlobStoreCacheDirectory.unwrapDirectory(node.indexingDirectory),
            IOContext.DEFAULT,
            node.objectStoreService.getProjectBlobContainer(node.shardId),
            primaryTerm,
            node.threadPool,
            randomBoolean(),
            node.threadPool.generic(),
            true,
            null,
            future
        );
        return safeGet(future);
    }

    /**
     * A {@link FakeStatelessNode} subclass shared by copy-blocking tests. It intercepts blob writes and
     * copies to allow tests to observe and control copy timing without duplicating the anonymous-class
     * boilerplate.
     *
     * <p>Fields the test body can configure (before calling {@code onCommitCreation}):
     * <ul>
     *   <li>{@link #bccWrittenRef} — set to the blob name to watch; {@link #bccWrittenLatch} counts
     *       down once that blob is written atomically.</li>
     *   <li>{@link #copyBlockedNameRef} — set to the blob name whose copy should block on
     *       {@link #copyBlocker} until it is counted down. {@link #copyStartedLatch} counts down when
     *       that copy enters {@code copyBlob} (i.e. after the VBCC has been published), and
     *       {@link #copyFinishedLatch} counts down once it returns.</li>
     * </ul>
     */
    private class SplitCopyObservingNode extends FakeStatelessNode {
        final AtomicReference<String> bccWrittenRef = new AtomicReference<>();
        final CountDownLatch bccWrittenLatch = new CountDownLatch(1);
        final AtomicReference<String> copyBlockedNameRef = new AtomicReference<>();
        final CountDownLatch copyBlocker = new CountDownLatch(1);
        final CountDownLatch copyStartedLatch = new CountDownLatch(1);
        final CountDownLatch copyFinishedLatch = new CountDownLatch(1);

        SplitCopyObservingNode() throws IOException {
            super(
                StatelessCommitServiceTests.this::newEnvironment,
                StatelessCommitServiceTests.this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm
            );
        }

        @Override
        public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
            class WrappedContainer extends FilterBlobContainer {
                WrappedContainer(BlobContainer delegate) {
                    super(delegate);
                }

                @Override
                protected BlobContainer wrapChild(BlobContainer child) {
                    return new WrappedContainer(child);
                }

                @Override
                public void writeBlobAtomic(
                    OperationPurpose purpose,
                    String blobName,
                    InputStream inputStream,
                    long blobSize,
                    boolean failIfAlreadyExists
                ) throws IOException {
                    super.writeBlobAtomic(purpose, blobName, inputStream, blobSize, failIfAlreadyExists);
                    if (blobName.equals(bccWrittenRef.get())) {
                        bccWrittenLatch.countDown();
                    }
                }

                @Override
                public void writeBlobAtomic(OperationPurpose purpose, String blobName, BytesReference bytes, boolean failIfAlreadyExists) {
                    throw new AssertionError("writeBlobAtomic with BytesReference should not be called");
                }

                @Override
                public void copyBlob(
                    OperationPurpose purpose,
                    BlobContainer sourceBlobContainer,
                    String sourceBlobName,
                    String blobName,
                    long blobSize,
                    @Nullable Executor executor
                ) throws IOException {
                    if (blobName.equals(copyBlockedNameRef.get())) {
                        copyStartedLatch.countDown();
                        try {
                            safeAwait(copyBlocker);
                            super.copyBlob(purpose, sourceBlobContainer, sourceBlobName, blobName, blobSize, executor);
                        } finally {
                            copyFinishedLatch.countDown();
                        }
                    } else {
                        super.copyBlob(purpose, sourceBlobContainer, sourceBlobName, blobName, blobSize, executor);
                    }
                }
            }
            return new WrappedContainer(innerContainer);
        }

        @Override
        protected Settings nodeSettings() {
            return Settings.builder().put(super.nodeSettings()).put(STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1).build();
        }
    }
}
