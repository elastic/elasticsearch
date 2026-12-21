/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.objectstore;

import org.apache.logging.log4j.Level;
import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.SegmentCommitInfo;
import org.apache.lucene.index.SegmentInfos;
import org.apache.lucene.index.Term;
import org.apache.lucene.search.IndexSearcher;
import org.apache.lucene.search.TermQuery;
import org.apache.lucene.store.IOContext;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.blobcache.shared.SharedBlobCacheService;
import org.elasticsearch.blobcache.shared.SharedBytes;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.GlobalRoutingTable;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.fs.FsBlobContainer;
import org.elasticsearch.common.blobstore.fs.FsBlobStore;
import org.elasticsearch.common.blobstore.support.FilterBlobContainer;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.collect.Iterators;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.RepositoryException;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.repositories.fs.FsRepository;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.tasks.TaskCancelHelper;
import org.elasticsearch.tasks.TaskCancelledException;
import org.elasticsearch.tasks.TaskId;
import org.elasticsearch.telemetry.InstrumentType;
import org.elasticsearch.telemetry.Measurement;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationRequest;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationResponse;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.commits.BatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BccUploadMetrics;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.StaleCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.VirtualBatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.LuceneSegmentsMetadata;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.ObjectStoreType;
import org.elasticsearch.xpack.stateless.test.FakeStatelessNode;
import org.elasticsearch.xpack.stateless.utils.TransferableCloseables;

import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.elasticsearch.env.Environment.PATH_REPO_SETTING;
import static org.elasticsearch.xpack.stateless.commits.MergeBlobTests.randomMergeBlobName;
import static org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommitTestUtils.randomNonZeroPositiveLong;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.BUCKET_SETTING;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.OBJECT_STORE_FILE_DELETION_DELAY;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.ObjectStoreType.AZURE;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.ObjectStoreType.FS;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.ObjectStoreType.GCS;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.ObjectStoreType.MOCK;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.ObjectStoreType.S3;
import static org.hamcrest.Matchers.aMapWithSize;
import static org.hamcrest.Matchers.anEmptyMap;
import static org.hamcrest.Matchers.contains;
import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.hasKey;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.lessThan;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.hamcrest.Matchers.startsWith;

@LuceneTestCase.SuppressFileSystems(value = "ExtrasFS")
public class ObjectStoreServiceTests extends ESTestCase {

    public void testNoBucket() {
        ObjectStoreType type = randomFrom(ObjectStoreType.values());
        Settings.Builder builder = Settings.builder();
        builder.put(ObjectStoreService.TYPE_SETTING.getKey(), type.name());
        expectThrows(IllegalArgumentException.class, () -> ObjectStoreService.TYPE_SETTING.get(builder.build()));
    }

    public void testObjectStoreSettingsNoClient() {
        ObjectStoreType type = randomFrom(S3, GCS, AZURE);
        Settings.Builder builder = Settings.builder();
        builder.put(ObjectStoreService.TYPE_SETTING.getKey(), type.name());
        builder.put(BUCKET_SETTING.getKey(), randomAlphaOfLength(5));
        expectThrows(IllegalArgumentException.class, () -> ObjectStoreService.TYPE_SETTING.get(builder.build()));
    }

    public void testFSSettings() {
        String bucket = randomAlphaOfLength(5);
        String basePath = randomBoolean() ? randomAlphaOfLength(5) : null;

        Settings.Builder builder = Settings.builder();
        builder.put(ObjectStoreService.TYPE_SETTING.getKey(), FS.name());
        builder.put(ObjectStoreService.BUCKET_SETTING.getKey(), bucket);
        if (basePath != null) {
            builder.put(ObjectStoreService.BASE_PATH_SETTING.getKey(), basePath);
        }
        // no throw
        ObjectStoreType objectStoreType = ObjectStoreService.TYPE_SETTING.get(builder.build());
        Settings settings = objectStoreType.createRepositorySettings(bucket, randomAlphaOfLength(5), basePath, null);
        assertThat(settings.keySet().size(), equalTo(1));
        assertThat(settings.get("location"), equalTo(basePath != null ? PathUtils.get(bucket, basePath).toString() : bucket));
    }

    public void testObjectStoreSettings() {
        validateObjectStoreSettings(S3, "bucket");
        validateObjectStoreSettings(GCS, "bucket");
        validateObjectStoreSettings(AZURE, "container");
    }

    private void validateObjectStoreSettings(ObjectStoreType type, String bucketName) {
        String bucket = randomAlphaOfLength(5);
        String client = randomAlphaOfLength(5);
        String basePath = randomBoolean() ? randomAlphaOfLength(5) : null;

        Settings.Builder builder = Settings.builder();
        builder.put(ObjectStoreService.TYPE_SETTING.getKey(), type.name());
        builder.put(ObjectStoreService.BUCKET_SETTING.getKey(), bucket);
        builder.put(ObjectStoreService.CLIENT_SETTING.getKey(), client);
        if (basePath != null) {
            builder.put(ObjectStoreService.BASE_PATH_SETTING.getKey(), basePath);
        }
        // check no throw
        ObjectStoreType objectStoreType = ObjectStoreService.TYPE_SETTING.get(builder.build());
        Settings settings = objectStoreType.createRepositorySettings(bucket, client, basePath, null);
        assertThat(
            settings.keySet().size(),
            equalTo(2 + (basePath == null ? 0 : 1) + (objectStoreType == S3 ? 1 /* add_purpose_custom_query_parameter */ : 0))
        );
        assertThat(settings.get(bucketName), equalTo(bucket));
        assertThat(settings.get("client"), equalTo(client));
        assertThat(settings.get("base_path"), equalTo(basePath));

        // when threshold is not set, the per-type key must be absent
        List<String> multiPartUploadSettings = switch (type) {
            case S3 -> List.of(ObjectStoreService.S3_MULTIPART_THRESHOLD_SETTING_KEY);
            case GCS -> List.of(ObjectStoreService.GCS_MULTIPART_THRESHOLD_SETTING_KEY);
            case AZURE -> List.of(
                ObjectStoreService.AZURE_MULTIPART_THRESHOLD_SETTING_KEY,
                ObjectStoreService.AZURE_MULTIPART_PART_SIZE_SETTING_KEY
            );
            default -> throw new AssertionError("unexpected type: " + type);
        };
        for (var setting : multiPartUploadSettings) {
            assertNull(settings.get(setting));
        }

        // when threshold is set, the per-type key must be present with the right value and the key count grows by one
        ByteSizeValue threshold = randomBoolean() ? ByteSizeValue.ofMb(between(5, 100)) : null;
        Settings settingsWithThreshold = objectStoreType.createRepositorySettings(bucket, client, basePath, threshold);
        if (threshold == null) {
            for (var setting : multiPartUploadSettings) {
                assertThat(settingsWithThreshold.get(setting), is(nullValue()));
            }
        } else {
            for (var setting : multiPartUploadSettings) {
                assertThat(settingsWithThreshold.get(setting), equalTo(threshold.getStringRep()));
            }
        }
    }

    public void testMultiPartThresholdValidation() {
        // below minimum (5 MB) should throw
        IllegalArgumentException e = expectThrows(
            IllegalArgumentException.class,
            () -> ObjectStoreService.OBJECT_STORE_MULTIPART_THRESHOLD.get(
                Settings.builder().put(ObjectStoreService.OBJECT_STORE_MULTIPART_THRESHOLD.getKey(), "4mb").build()
            )
        );
        assertThat(e.getMessage(), containsString("4mb"));

        // at minimum should succeed
        ByteSizeValue atMin = ObjectStoreService.OBJECT_STORE_MULTIPART_THRESHOLD.get(
            Settings.builder().put(ObjectStoreService.OBJECT_STORE_MULTIPART_THRESHOLD.getKey(), "5mb").build()
        );
        assertThat(atMin, equalTo(ByteSizeValue.ofMb(5)));

        // at maximum (5 GB) should succeed
        ByteSizeValue atMax = ObjectStoreService.OBJECT_STORE_MULTIPART_THRESHOLD.get(
            Settings.builder().put(ObjectStoreService.OBJECT_STORE_MULTIPART_THRESHOLD.getKey(), "5gb").build()
        );
        assertThat(atMax, equalTo(ByteSizeValue.ofGb(5)));

        // above maximum should throw
        IllegalArgumentException eMax = expectThrows(
            IllegalArgumentException.class,
            () -> ObjectStoreService.OBJECT_STORE_MULTIPART_THRESHOLD.get(
                Settings.builder().put(ObjectStoreService.OBJECT_STORE_MULTIPART_THRESHOLD.getKey(), "6gb").build()
            )
        );
        assertThat(eMax.getMessage(), containsString("6gb"));
    }

    public void testMultiPartThresholdInjectedPerType() {
        ByteSizeValue threshold = ByteSizeValue.ofMb(between(5, 100));
        assertThat(
            S3.createRepositorySettings("b", "c", null, threshold).get(ObjectStoreService.S3_MULTIPART_THRESHOLD_SETTING_KEY),
            equalTo(threshold.getStringRep())
        );
        assertThat(
            GCS.createRepositorySettings("b", "c", null, threshold).get(ObjectStoreService.GCS_MULTIPART_THRESHOLD_SETTING_KEY),
            equalTo(threshold.getStringRep())
        );
        assertThat(
            AZURE.createRepositorySettings("b", "c", null, threshold).get(ObjectStoreService.AZURE_MULTIPART_THRESHOLD_SETTING_KEY),
            equalTo(threshold.getStringRep())
        );
        assertThat(
            AZURE.createRepositorySettings("b", "c", null, threshold).get(ObjectStoreService.AZURE_MULTIPART_PART_SIZE_SETTING_KEY),
            equalTo(threshold.getStringRep())
        );
    }

    public void testMultiPartThresholdNotInjectedWhenNull() {
        assertNull(S3.createRepositorySettings("b", "c", null, null).get(ObjectStoreService.S3_MULTIPART_THRESHOLD_SETTING_KEY));
        assertNull(GCS.createRepositorySettings("b", "c", null, null).get(ObjectStoreService.GCS_MULTIPART_THRESHOLD_SETTING_KEY));
        assertNull(AZURE.createRepositorySettings("b", "c", null, null).get(ObjectStoreService.AZURE_MULTIPART_THRESHOLD_SETTING_KEY));
        assertNull(AZURE.createRepositorySettings("b", "c", null, null).get(ObjectStoreService.AZURE_MULTIPART_PART_SIZE_SETTING_KEY));
        assertNull(FS.createRepositorySettings("b", "c", null, null).get(ObjectStoreService.S3_MULTIPART_THRESHOLD_SETTING_KEY));
    }

    public void testMultiPartThresholdClampedForAzure() {
        var settings = AZURE.createRepositorySettings("b", "c", null, ByteSizeValue.ofMb(200));
        assertEquals(ByteSizeValue.ofMb(200).getStringRep(), settings.get(ObjectStoreService.AZURE_MULTIPART_THRESHOLD_SETTING_KEY));
        assertEquals(ByteSizeValue.ofMb(100).getStringRep(), settings.get(ObjectStoreService.AZURE_MULTIPART_PART_SIZE_SETTING_KEY));
    }

    /**
     * When the object store service is closed while an upload is still in flight, enqueueing the upload must notify its listener
     * rather than throwing, so the caller can release the references it holds (e.g. commit refs) instead of leaking them.
     */
    public void testEnqueueAfterCloseNotifiesListener() throws IOException {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry())) {
            final var objectStoreService = testHarness.objectStoreService;

            objectStoreService.close();
            assertThat(objectStoreService.lifecycleState(), equalTo(Lifecycle.State.CLOSED));

            final var future = new PlainActionFuture<Void>();
            objectStoreService.uploadTranslogFile("translog-1", new BytesArray(new byte[] { 1, 2, 3 }), () -> false, () -> {}, future);

            // The listener must be failed (not stranded by a thrown error) so the caller can release its references.
            final var e = expectThrows(IllegalStateException.class, future::actionGet);
            assertThat(e.getMessage(), startsWith("Object store service is not running"));
        }
    }

    /**
     * On node shutdown the service is stopped before the shards are closed, and closing shards may still depend on uploads completing.
     * So uploads must still go through while the service is {@link Lifecycle.State#STOPPED}; it only rejects them once closed, after
     * waiting for the in-flight ones.
     */
    public void testEnqueueWhileStoppedStillUploads() throws IOException {
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry())) {
            final var objectStoreService = testHarness.objectStoreService;

            objectStoreService.stop();
            assertThat(objectStoreService.lifecycleState(), equalTo(Lifecycle.State.STOPPED));

            final var future = new PlainActionFuture<Void>();
            objectStoreService.uploadTranslogFile("translog-1", new BytesArray(new byte[] { 1, 2, 3 }), () -> false, () -> {}, future);
            future.actionGet();
        }
    }

    public void testStartingShardRetrievesSegmentsFromOneCommit() throws IOException {
        final var mergesEnabled = randomBoolean();
        final var indexWriterConfig = mergesEnabled
            ? new IndexWriterConfig(new KeywordAnalyzer())
            : Lucene.indexWriterConfigWithNoMerging(new KeywordAnalyzer());

        final var permittedFiles = new HashSet<String>();
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {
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
                    public InputStream readBlob(OperationPurpose purpose, String blobName) throws IOException {
                        assert BccBlob.startsWithBlobPrefix(blobName) || permittedFiles.contains(blobName)
                            : blobName + " in " + permittedFiles;
                        return super.readBlob(purpose, blobName);
                    }
                }

                return new WrappedBlobContainer(innerContainer);
            }

            @Override
            protected Settings nodeSettings() {
                // the future wait below assumes every commit is released immediately, not true when delayed.
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
                    .build();
            }
        }) {
            var commitCount = between(0, 5);

            try (
                var indexWriter = new IndexWriter(testHarness.indexingStore.directory(), indexWriterConfig);
                var closeables = new TransferableCloseables()
            ) {

                Set<String> previousCommitFiles = Collections.emptySet();
                for (int commit = 0; commit < commitCount; commit++) {
                    indexWriter.addDocument(List.of());
                    indexWriter.forceMerge(1);
                    indexWriter.commit();
                    final var indexReader = closeables.add(DirectoryReader.open(indexWriter));
                    final var indexCommit = indexReader.getIndexCommit();
                    final var commitFiles = testHarness.indexingStore.getMetadata(indexCommit).fileMetadataMap().keySet();
                    final var additionalFiles = Sets.difference(commitFiles, previousCommitFiles);
                    previousCommitFiles = commitFiles;
                    if (commit == 0 || mergesEnabled == false) {
                        final var segmentCommitInfos = SegmentInfos.readCommit(
                            testHarness.indexingDirectory,
                            indexCommit.getSegmentsFileName()
                        );
                        assertEquals(commit + 1, segmentCommitInfos.size());
                        for (SegmentCommitInfo segmentCommitInfo : segmentCommitInfos) {
                            assertTrue(segmentCommitInfo.info.getUseCompoundFile());
                        }
                    }

                    permittedFiles.clear();
                    permittedFiles.addAll(indexCommit.getFileNames());

                    final var commitCloseLatch = new CountDownLatch(1);
                    testHarness.commitService.onCommitCreation(
                        new StatelessCommitRef(
                            testHarness.shardId,
                            new Engine.IndexCommitRef(indexCommit, commitCloseLatch::countDown),
                            additionalFiles,
                            1,
                            0,
                            0
                        )
                    );
                    safeAwait(commitCloseLatch);
                }
            }

            assertEquals(
                commitCount,
                testHarness.objectStoreService.getProjectBlobContainer(testHarness.shardId, 1)
                    .listBlobs(randomFrom(OperationPurpose.values()))
                    .keySet()
                    .stream()
                    .filter(BccBlob::startsWithBlobPrefix)
                    .count()
            );

            final var dir = SearchDirectory.unwrapDirectory(testHarness.searchStore.directory());
            BatchedCompoundCommit commit = testHarness.objectStoreService.readSearchShardState(
                testHarness.objectStoreService.getProjectBlobContainer(testHarness.shardId),
                dir,
                dir.createMetadataReadDirectory(false),
                1
            );
            if (commit != null) {
                dir.updateLatestUploadedBcc(commit.primaryTermAndGeneration());
                dir.updateLatestCommitInfo(commit.primaryTermAndGeneration(), testHarness.clusterService.localNode().getId());
                dir.updateCommit(commit.lastCompoundCommit());
            }

            if (commitCount > 0) {
                assertEquals(permittedFiles, Set.of(dir.listAll()));
            }

            try (var indexReader = DirectoryReader.open(testHarness.searchStore.directory())) {
                assertEquals(commitCount, indexReader.numDocs());
            }
        }
    }

    public void testReadLatestCommit() throws Exception {
        final Map<String, BlobLocation> uploadedBlobLocations = ConcurrentCollections.newConcurrentMap();
        final var notifiedCompoundCommits = new ConcurrentLinkedQueue<StatelessCompoundCommit>();
        final long primaryTerm = randomLongBetween(1, 42);

        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry(), primaryTerm) {
            @Override
            protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
                // Intercept the client call in order to
                // (1) We can be sure that a CC has been uploaded to the object store
                // (2) Capture the uploaded StatelessCompoundCommit to build BlobLocations that can be used by BCCs
                return new NoOpNodeClient(threadPool) {
                    @SuppressWarnings("unchecked")
                    public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                        ActionType<Response> action,
                        Request request,
                        ActionListener<Response> listener
                    ) {
                        assert action == TransportNewCommitNotificationAction.TYPE;
                        notifiedCompoundCommits.add(((NewCommitNotificationRequest) request).getCompoundCommit());
                        ((ActionListener<NewCommitNotificationResponse>) listener).onResponse(new NewCommitNotificationResponse(Set.of()));
                    }
                };
            }

            @Override
            protected Settings nodeSettings() {
                // expect 1 commit per bcc below
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
                    .build();
            }
        }) {
            final BlobContainer shardBlobContainer = testHarness.objectStoreService.getProjectBlobContainer(
                testHarness.shardId,
                primaryTerm
            );
            final AtomicReference<StatelessCompoundCommit> expectedNewestCompoundCommit = new AtomicReference<>();

            // The node may already have existing CCs
            final int ccCount = between(0, 4);
            for (var indexCommit : testHarness.generateIndexCommits(ccCount)) {
                testHarness.commitService.onCommitCreation(indexCommit);
                assertBusy(() -> {
                    Optional<StatelessCompoundCommit> optionalCompoundCommit = notifiedCompoundCommits.stream()
                        .filter(c -> c.primaryTerm() == indexCommit.getPrimaryTerm() && c.generation() == indexCommit.getGeneration())
                        .findFirst();
                    assertTrue(optionalCompoundCommit.isPresent());
                    var compoundCommit = optionalCompoundCommit.get();
                    // Update the blobLocations so that BCCs can use them later
                    uploadedBlobLocations.putAll(compoundCommit.commitFiles());
                    expectedNewestCompoundCommit.set(compoundCommit);
                });
            }

            // Should find the latest compound commit from a list of pure CCs
            if (ccCount > 0) {
                var waitForUploadLatch = new CountDownLatch(1);
                testHarness.commitService.addListenerForUploadedGeneration(
                    testHarness.shardId,
                    expectedNewestCompoundCommit.get().generation(),
                    ActionListener.releasing(waitForUploadLatch::countDown)
                );
                safeAwait(waitForUploadLatch);
                assertThat(
                    ObjectStoreService.readBatchedCompoundCommitFromStore(
                        shardBlobContainer,
                        ObjectStoreService.getLatestBlob(shardBlobContainer).v2()
                    ),
                    equalTo(
                        new BatchedCompoundCommit(
                            expectedNewestCompoundCommit.get().primaryTermAndGeneration(),
                            List.of(expectedNewestCompoundCommit.get())
                        )
                    )
                );
            }

            // Add BCCs after the existing CCs
            final int bccCount = between(1, 4);
            final AtomicReference<BatchedCompoundCommit> expectedNewestBatchedCompoundCommit = new AtomicReference<>();

            for (int i = 0; i < bccCount; i++) {
                final int ccPerBcc = between(1, 4);
                var indexCommits = testHarness.generateIndexCommits(ccPerBcc);
                long firstCommitGeneration = indexCommits.get(0).getGeneration();
                try (
                    var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                        testHarness.shardId,
                        testHarness.indexingStore.directory(),
                        "node-id",
                        primaryTerm,
                        firstCommitGeneration,
                        uploadedBlobLocations::get,
                        ESTestCase::randomNonNegativeLong,
                        testHarness.sharedCacheService.getRegionSize(),
                        randomIntBetween(0, testHarness.sharedCacheService.getRegionSize())
                    )
                ) {
                    for (StatelessCommitRef statelessCommitRef : indexCommits) {
                        assertTrue(
                            virtualBatchedCompoundCommit.appendCommit(statelessCommitRef, randomBoolean(), LuceneSegmentsMetadata.EMPTY)
                        );
                    }
                    virtualBatchedCompoundCommit.freeze();
                    try (var vbccInputStream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                        shardBlobContainer.writeBlobAtomic(
                            OperationPurpose.INDICES,
                            virtualBatchedCompoundCommit.getBlobName(),
                            vbccInputStream,
                            virtualBatchedCompoundCommit.getTotalSizeInBytes(),
                            true
                        );
                    }
                    final BatchedCompoundCommit batchedCompoundCommit = virtualBatchedCompoundCommit.getFrozenBatchedCompoundCommit();
                    for (var compoundCommit : batchedCompoundCommit.compoundCommits()) {
                        uploadedBlobLocations.putAll(compoundCommit.commitFiles());
                    }
                    expectedNewestBatchedCompoundCommit.set(batchedCompoundCommit);
                }
            }

            // Should find the newest commit in a list of CCs and BCCs
            assertThat(
                ObjectStoreService.readBatchedCompoundCommitFromStore(
                    shardBlobContainer,
                    ObjectStoreService.getLatestBlob(shardBlobContainer).v2()
                ),
                equalTo(expectedNewestBatchedCompoundCommit.get())
            );
        }
    }

    public void testReadLatestBccPopulatesCache() throws Exception {
        final Map<String, BlobLocation> uploadedBlobs = ConcurrentCollections.newConcurrentMap();
        var primaryTerm = randomLongBetween(1, 42);
        var useReplicatedRanges = randomBoolean();

        long latestBccLength = 0L;
        var cacheSize = ByteSizeValue.ofMb(1L);
        var regionSize = ByteSizeValue.ofBytes((long) randomIntBetween(1, 3) * SharedBytes.PAGE_SIZE);
        AtomicBoolean allowBlobRead = new AtomicBoolean(true);
        try (
            var testHarness = new FakeStatelessNode(
                TestEnvironment::newEnvironment,
                settings -> new NodeEnvironment(settings, TestEnvironment.newEnvironment(settings)),
                xContentRegistry(),
                primaryTerm
            ) {
                @Override
                protected Settings nodeSettings() {
                    return Settings.builder()
                        .put(super.nodeSettings())
                        .put(Environment.PATH_HOME_SETTING.getKey(), createTempDir())
                        .putList(Environment.PATH_DATA_SETTING.getKey(), createTempDir().toAbsolutePath().toString())
                        .put(SharedBlobCacheService.SHARED_CACHE_SIZE_SETTING.getKey(), cacheSize)
                        .put(SharedBlobCacheService.SHARED_CACHE_REGION_SIZE_SETTING.getKey(), regionSize)
                        .put(SharedBlobCacheService.SHARED_CACHE_RANGE_SIZE_SETTING.getKey(), regionSize)
                        .put(SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP.getKey(), regionSize)
                        .put(ObjectStoreService.CACHE_SEARCH_RECOVERY_BCC_ENABLED_SETTING.getKey(), true)
                        .put(StatelessCommitService.STATELESS_COMMIT_USE_INTERNAL_FILES_REPLICATED_CONTENT.getKey(), useReplicatedRanges)
                        .build();
                }

                @Override
                protected BlobContainer getBlobContainer(ObjectStoreService objectStoreService, ShardId shardId, long term) {
                    return new FilterBlobContainer(super.getBlobContainer(objectStoreService, shardId, term)) {
                        @Override
                        protected BlobContainer wrapChild(BlobContainer child) {
                            throw new UnsupportedOperationException();
                        }

                        @Override
                        public InputStream readBlob(OperationPurpose purpose, String blobName) throws IOException {
                            if (allowBlobRead.get()) {
                                return super.readBlob(purpose, blobName);
                            }
                            throw new AssertionError("Unexpected blob read call after caching");
                        }

                        @Override
                        public InputStream readBlob(OperationPurpose purpose, String blobName, long position, long length)
                            throws IOException {
                            if (allowBlobRead.get()) {
                                return super.readBlob(purpose, blobName, position, length);
                            }
                            throw new AssertionError("Unexpected blob read call after caching");
                        }
                    };
                }
            }
        ) {
            BatchedCompoundCommit latestBcc = null;
            var nbBlobs = randomIntBetween(0, 10);
            for (int i = 0; i < nbBlobs; i++) {
                int nbCommits = randomIntBetween(1, 10);
                // generate commits larger than the region size to ensure that the header and the padding are located in different regions
                var indexCommits = testHarness.generateIndexCommitsWithMinSegmentSize(nbCommits, regionSize.getBytes() + 1L);
                try (
                    var virtualBatchedCompoundCommit = new VirtualBatchedCompoundCommit(
                        testHarness.shardId,
                        testHarness.indexingStore.directory(),
                        "node-id",
                        primaryTerm,
                        indexCommits.getFirst().getGeneration(),
                        uploadedBlobs::get,
                        ESTestCase::randomNonNegativeLong,
                        testHarness.sharedCacheService.getRegionSize(),
                        randomIntBetween(0, testHarness.sharedCacheService.getRegionSize())
                    )
                ) {
                    for (var indexCommit : indexCommits) {
                        assertTrue(
                            virtualBatchedCompoundCommit.appendCommit(indexCommit, useReplicatedRanges, LuceneSegmentsMetadata.EMPTY)
                        );
                        assertThat(getCommitSize(indexCommit), greaterThan(regionSize.getBytes()));
                    }
                    virtualBatchedCompoundCommit.freeze();

                    try (var stream = virtualBatchedCompoundCommit.getFrozenInputStreamForUpload()) {
                        var shardContainer = testHarness.objectStoreService.getProjectBlobContainer(testHarness.shardId, primaryTerm);
                        shardContainer.writeBlobAtomic(
                            OperationPurpose.INDICES,
                            virtualBatchedCompoundCommit.getBlobName(),
                            stream,
                            virtualBatchedCompoundCommit.getTotalSizeInBytes(),
                            true
                        );
                    }
                    latestBcc = virtualBatchedCompoundCommit.getFrozenBatchedCompoundCommit();
                    latestBcc.compoundCommits().forEach(compoundCommit -> uploadedBlobs.putAll(compoundCommit.commitFiles()));
                    latestBccLength = virtualBatchedCompoundCommit.getTotalSizeInBytes();
                }
            }
            final BatchedCompoundCommit finalLatestBcc = latestBcc;

            var directory = IndexBlobStoreCacheDirectory.unwrapDirectory(testHarness.indexingDirectory);
            var blobs = ObjectStoreService.listBlobs(primaryTerm, directory.getBlobContainer(primaryTerm));
            assertThat(blobs.size(), equalTo(nbBlobs));

            var cacheStats = testHarness.sharedCacheService.getStats();
            assertThat(cacheStats.writeBytes(), equalTo(0L));
            assertThat(cacheStats.writeCount(), equalTo(0L));
            assertThat(cacheStats.missCount(), equalTo(0L));
            assertThat(cacheStats.evictCount(), equalTo(0L));

            CheckedRunnable<IOException> readLatestBcc = () -> {
                if (randomBoolean()) {
                    assertThat(
                        testHarness.objectStoreService.readSearchShardState(
                            testHarness.objectStoreService.getProjectBlobContainer(testHarness.shardId),
                            SearchDirectory.unwrapDirectory(testHarness.searchStore.directory()),
                            SearchDirectory.unwrapDirectory(testHarness.searchStore.directory()).createMetadataReadDirectory(false),
                            finalLatestBcc != null ? finalLatestBcc.primaryTermAndGeneration().primaryTerm() : 1
                        ),
                        equalTo(finalLatestBcc)
                    );
                } else {
                    assertThat(ObjectStoreService.readLatestBccUsingCache(directory, IOContext.DEFAULT, blobs), equalTo(finalLatestBcc));
                }
            };
            readLatestBcc.run();

            long writeCount = computeCacheWriteCounts(finalLatestBcc, latestBccLength, regionSize.getBytes());
            assertTrue(TestThreadPool.terminate(testHarness.threadPool, 10L, TimeUnit.SECONDS));

            cacheStats = testHarness.sharedCacheService.getStats();
            assertThat(cacheStats.writeBytes(), equalTo(writeCount * regionSize.getBytes()));
            assertThat(cacheStats.writeCount(), equalTo(writeCount));
            assertThat(cacheStats.missCount(), equalTo(writeCount));
            assertThat(cacheStats.evictCount(), equalTo(0L));

            if (0L < latestBccLength) {
                assertThat(cacheStats.writeBytes(), lessThan(latestBccLength));
            }

            // read again (from cache)
            allowBlobRead.set(false);
            readLatestBcc.run();
            var cacheStats2 = testHarness.sharedCacheService.getStats();
            assertThat(cacheStats2.writeBytes(), equalTo(cacheStats.writeBytes()));
            assertThat(cacheStats2.writeCount(), equalTo(cacheStats.writeCount()));
            assertThat(cacheStats2.missCount(), equalTo(cacheStats.missCount()));
            assertThat(cacheStats2.evictCount(), equalTo(cacheStats.evictCount()));
        }
    }

    public void testProjectObjectStores() throws IOException {
        final long primaryTerm = randomLongBetween(1, 42);
        try (
            var testHarness = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.allProjects()
            )
        ) {
            final var objectStoreService = testHarness.objectStoreService;
            final String blobName = "test_blob";

            final BlobStoreRepository clusterObjectStore = objectStoreService.getClusterObjectStore();
            assertNull(clusterObjectStore.getProjectId());
            assertThat(
                objectStoreService.getProjectObjectStores(),
                equalTo(Map.of(ProjectId.DEFAULT, objectStoreService.getClusterObjectStore()))
            );
            assertThat(objectStoreService.getProjectObjectStore(ProjectId.DEFAULT), sameInstance(clusterObjectStore));

            clusterObjectStore.blobStore()
                .blobContainer(BlobPath.EMPTY)
                .writeBlob(randomFrom(OperationPurpose.values()), blobName, new BytesArray("cluster"), true);

            // create some projects
            final List<ProjectId> projectIds = randomList(1, 3, ESTestCase::randomUniqueProjectId);
            final Map<ProjectId, BlobStoreRepository> projectObjectStores = new HashMap<>();
            for (int i = 0; i < projectIds.size(); i++) {
                final ProjectId projectId = projectIds.get(i);
                assertProjectObjectStoreNotFound(objectStoreService, projectId);
                final var projectSettingsBuilder = Settings.builder()
                    .put("stateless.object_store.bucket", "bucket_" + projectId)
                    .put("stateless.object_store.base_path", "base_path");
                if (randomBoolean()) {
                    projectSettingsBuilder.put("stateless.object_store.type", "fs");
                }

                ClusterState state = testHarness.clusterService.state();
                ClusterServiceUtils.setState(
                    testHarness.clusterService,
                    ClusterState.builder(state)
                        .putCustom(
                            ProjectStateRegistry.TYPE,
                            ProjectStateRegistry.builder(state).putProjectSettings(projectId, projectSettingsBuilder.build()).build()
                        )
                        .putProjectMetadata(ProjectMetadata.builder(projectId))
                        .build()
                );
                // We should always have the default project object store (i.e., 1)
                // plus the number of object stores equal to the number of created projects (i.e., i + 1)
                assertThat(objectStoreService.getProjectObjectStores(), aMapWithSize(1 + i + 1));

                final BlobStoreRepository projectObjectStore = objectStoreService.getProjectObjectStore(projectId);
                assertNotNull(projectObjectStore);
                assertThat(projectObjectStore.getProjectId(), equalTo(projectId));
                assertThat(projectObjectStore.getMetadata().type(), equalTo("fs"));
                assertThat(
                    projectObjectStore.getMetadata().settings().get("location"),
                    equalTo(PathUtils.get("bucket_" + projectId, "base_path").toString())
                );
                assertThat(projectObjectStore.lifecycleState(), equalTo(Lifecycle.State.STARTED));

                // Write the blob of the same name should succeed since the base path is different
                projectObjectStore.blobStore()
                    .blobContainer(BlobPath.EMPTY)
                    .writeBlob(randomFrom(OperationPurpose.values()), blobName, new BytesArray(projectId.id()), true);

                projectObjectStores.put(projectId, projectObjectStore);
            }

            // Delete the projects
            for (int i = 0; i < projectIds.size(); i++) {
                final ProjectId projectId = projectIds.get(i);
                final ClusterState state = testHarness.clusterService.state();
                ClusterServiceUtils.setState(
                    testHarness.clusterService,
                    ClusterState.builder(state)
                        .metadata(Metadata.builder(state.metadata()).removeProject(projectId))
                        .routingTable(GlobalRoutingTable.builder(state.globalRoutingTable()).removeProject(projectId).build())
                        .build()
                );
                // We should always have the default project object store (i.e., 1)
                // plus the number of object stores equal to the number of existing projects (i.e., projectIds.size() - i - 1)
                assertThat(objectStoreService.getProjectObjectStores(), aMapWithSize(1 + projectIds.size() - i - 1));
                assertThat(objectStoreService.getProjectObjectStores(), not(hasKey(projectId)));
                assertProjectObjectStoreNotFound(objectStoreService, projectId);
                assertThat(projectObjectStores.get(projectId).lifecycleState(), equalTo(Lifecycle.State.CLOSED));
            }
        }
    }

    public void testProjectObjectStoreExceptions() throws IOException {
        final long primaryTerm = randomLongBetween(1, 42);
        final ProjectId projectId = randomUniqueProjectId();
        final var expectedException = randomBoolean() ? new RepositoryException(StatelessPlugin.NAME, "boom") : new RuntimeException("ugh");
        try (
            var testHarness = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.allProjects()
            ) {
                @Override
                protected RepositoriesService createRepositoryService(NamedXContentRegistry xContentRegistry) {
                    return new RepositoriesService(nodeSettings, clusterService, Map.of(FsRepository.TYPE, (projectId, metadata) -> {
                        if (metadata.settings().get("location").contains("bucket_" + projectId)) {
                            throw expectedException;
                        } else {
                            return createFsRepository(xContentRegistry, projectId, metadata);
                        }
                    }), Map.of(), threadPool, client, List.of());
                }
            }
        ) {
            final var objectStoreService = testHarness.objectStoreService;

            final var projectSettingsBuilder = Settings.builder()
                .put("stateless.object_store.bucket", "bucket_" + projectId)
                .put("stateless.object_store.base_path", "base_path");
            if (randomBoolean()) {
                projectSettingsBuilder.put("stateless.object_store.type", "fs");
            }

            ClusterState state = testHarness.clusterService.state();
            Settings settings = projectSettingsBuilder.build();
            ClusterServiceUtils.setState(
                testHarness.clusterService,
                ClusterState.builder(state)
                    .putCustom(
                        ProjectStateRegistry.TYPE,
                        ProjectStateRegistry.builder(state).putProjectSettings(projectId, settings).build()
                    )
                    .putProjectMetadata(ProjectMetadata.builder(projectId))
                    .build()
            );

            assertThat(objectStoreService.getProjectObjectStores().keySet(), contains(ProjectId.DEFAULT));
            assertNotNull(objectStoreService.getProjectObjectStores());
            assertThat(objectStoreService.getProjectObjectStoreExceptions().keySet(), contains(projectId));

            final var e = expectThrows(RepositoryException.class, () -> objectStoreService.getProjectObjectStore(projectId));
            assertThat(e.getCause(), is(expectedException));

            // Delete the project
            state = testHarness.clusterService.state();
            ClusterServiceUtils.setState(
                testHarness.clusterService,
                ClusterState.builder(state)
                    .metadata(Metadata.builder(state.metadata()).removeProject(projectId))
                    .routingTable(GlobalRoutingTable.builder(state.globalRoutingTable()).removeProject(projectId).build())
                    .build()
            );
            assertThat(objectStoreService.getProjectObjectStoreExceptions(), anEmptyMap());
            assertProjectObjectStoreNotFound(objectStoreService, projectId);
        }
    }

    public void testCopyShard() throws IOException {
        var primaryTerm = randomLongBetween(1, 42);

        // We build two nodes that share physical location of object store
        // to have a clean state when reading destination shard after a copy.
        var tempDir = createTempDir().toAbsolutePath();
        var node1 = new FakeStatelessNode(
            this::newEnvironment,
            this::newNodeEnvironment,
            xContentRegistry(),
            primaryTerm,
            TestProjectResolvers.allProjects()
        ) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(PATH_REPO_SETTING.getKey(), tempDir)
                    .put(BUCKET_SETTING.getKey(), "testCopyIndexingShardState")
                    // the wait on commitCloseLatch below assumes every commit is released immediately, not true when delayed.
                    .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
                    .build();
            }
        };
        final Optional<CountDownLatch> releaseCopyThreads = maybeBlockCopyThreads(node1);

        var node2 = new FakeStatelessNode(
            this::newEnvironment,
            this::newNodeEnvironment,
            xContentRegistry(),
            primaryTerm,
            TestProjectResolvers.allProjects()
        ) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(PATH_REPO_SETTING.getKey(), tempDir)
                    .put(BUCKET_SETTING.getKey(), "testCopyIndexingShardState")
                    .build();
            }
        };

        try (node1; node2) {
            ShardId sourceShardId = node1.shardId;
            ObjectStoreService objectStoreService = node1.objectStoreService;

            var commitCount = between(1, 5);
            var commitCloseLatch = new CountDownLatch(commitCount);

            var commits = node1.generateIndexCommits(commitCount, randomBoolean(), false, ignored -> commitCloseLatch.countDown());
            for (var indexCommit : commits) {
                node1.commitService.onCommitCreation(indexCommit);
            }
            safeAwait(commitCloseLatch);

            var destinationShardId = new ShardId(sourceShardId.getIndex(), node1.shardId.getId() + 1);

            var task = new CancellableTask(0, "test", "test", "test", TaskId.EMPTY_TASK_ID, Map.of());
            objectStoreService.copyShard(
                task,
                sourceShardId,
                destinationShardId,
                new PrimaryTermAndGeneration(primaryTerm, Long.MAX_VALUE)
            );

            // Shards should now have the same data, let's read from destination shard.
            var dir = SearchDirectory.unwrapDirectory(node2.searchStore.directory());
            BatchedCompoundCommit commit = node2.objectStoreService.readSearchShardState(
                node2.objectStoreService.getProjectBlobContainer(destinationShardId),
                dir,
                dir.createMetadataReadDirectory(false),
                primaryTerm
            );
            if (commit != null) {
                dir.updateLatestUploadedBcc(commit.primaryTermAndGeneration());
                dir.updateLatestCommitInfo(commit.primaryTermAndGeneration(), node2.clusterService.localNode().getId());
                dir.updateCommit(commit.lastCompoundCommit());
            }

            try (var indexReader = DirectoryReader.open(node2.searchStore.directory())) {
                assertEquals(commitCount, indexReader.numDocs());
                // Make sure shard data is actually usable with a deeper check.
                var indexSearcher = new IndexSearcher(indexReader);
                // See implementation of generateIndexCommits().
                assertEquals(commitCount, indexSearcher.search(new TermQuery(new Term("field0", "term")), 100).totalHits.value());
            }

            releaseCopyThreads.ifPresent(CountDownLatch::countDown);
        }
    }

    public void testCopyShardCancel() throws IOException {
        final var primaryTerm = randomLongBetween(1, 42);
        final int numCopyThreads = 4;
        final var commitCount = between(10, 15);
        final var blobsToCopyBeforeCancel = between(1, commitCount - 1 - numCopyThreads);
        final var blobCopyCount = new AtomicInteger(0);
        final var task = new CancellableTask(0, "test", "test", "test", TaskId.EMPTY_TASK_ID, Map.of());

        var node = new FakeStatelessNode(
            this::newEnvironment,
            this::newNodeEnvironment,
            xContentRegistry(),
            primaryTerm,
            TestProjectResolvers.allProjects()
        ) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    // the wait on commitCloseLatch below assumes every commit is released immediately, not true when delayed.
                    .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {

                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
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
                        blobCopyCount.updateAndGet(count -> {
                            count++;
                            if (count == blobsToCopyBeforeCancel) {
                                // cancel task, no more blobs should be copied from here on
                                TaskCancelHelper.cancel(task, "cancel copy");
                            }
                            return count;
                        });
                    }
                };
            }
        };
        final Optional<CountDownLatch> releaseCopyThreads = maybeBlockCopyThreads(node);

        try (node) {
            ShardId sourceShardId = node.shardId;
            ObjectStoreService objectStoreService = node.objectStoreService;
            var commitCloseLatch = new CountDownLatch(commitCount);
            var commits = node.generateIndexCommits(commitCount, randomBoolean(), false, ignored -> commitCloseLatch.countDown());
            for (var indexCommit : commits) {
                node.commitService.onCommitCreation(indexCommit);
            }
            safeAwait(commitCloseLatch);

            var destinationShardId = new ShardId(sourceShardId.getIndex(), node.shardId.getId() + 1);
            assertThrows(
                TaskCancelledException.class,
                () -> objectStoreService.copyShard(
                    task,
                    sourceShardId,
                    destinationShardId,
                    new PrimaryTermAndGeneration(primaryTerm, Long.MAX_VALUE)
                )
            );
            // Some threads might have already passed the cancellation check at the time of cancel
            if (blobCopyCount.get() > blobsToCopyBeforeCancel + numCopyThreads) {
                fail("Cancelled copy task but copy still ongoing");
            }

            releaseCopyThreads.ifPresent(CountDownLatch::countDown);
        }
    }

    public void testCopyShardSkipsCommitsUploadedAfterLatestCommitToCopy() throws IOException {
        final var primaryTerm = randomLongBetween(1, 42);
        final var commitCount = between(3, 8);
        final var copiedBlobs = new ConcurrentLinkedQueue<String>();
        final var task = new CancellableTask(0, "test", "test", "test", TaskId.EMPTY_TASK_ID, Map.of());

        var node = new FakeStatelessNode(
            this::newEnvironment,
            this::newNodeEnvironment,
            xContentRegistry(),
            primaryTerm,
            TestProjectResolvers.allProjects()
        ) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    // the wait on commitCloseLatch below assumes every commit is released immediately, not true when delayed.
                    .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {

                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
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
                        copiedBlobs.add(blobName);
                    }
                };
            }
        };

        try (node) {
            var commitCloseLatch = new CountDownLatch(commitCount);
            var commits = node.generateIndexCommits(commitCount, randomBoolean(), false, ignored -> commitCloseLatch.countDown());
            for (var indexCommit : commits) {
                node.commitService.onCommitCreation(indexCommit);
            }
            safeAwait(commitCloseLatch);

            var uploadedBlobs = node.objectStoreService.getProjectBlobContainer(node.shardId, primaryTerm)
                .listBlobs(OperationPurpose.INDICES)
                .keySet()
                .stream()
                .sorted(Comparator.comparingLong(BccBlob::parseGenerationFromBlobName))
                .toList();
            assertThat(uploadedBlobs.size(), greaterThan(1));
            var latestToCopyIndex = randomIntBetween(0, uploadedBlobs.size() - 2);
            var latestCommitToCopy = new PrimaryTermAndGeneration(
                primaryTerm,
                BccBlob.parseGenerationFromBlobName(uploadedBlobs.get(latestToCopyIndex))
            );

            // Test commits with newer terms aren't copied
            final var newerTermContainer = node.objectStoreService.getProjectBlobContainer(node.shardId, primaryTerm + 1);
            newerTermContainer.writeBlob(
                OperationPurpose.INDICES,
                BccBlob.blobNameFromGeneration(latestCommitToCopy.generation() - 1),
                randomBytesReference(between(1, 100)),
                true
            );

            var destinationShardId = new ShardId(node.shardId.getIndex(), node.shardId.getId() + 1);
            node.objectStoreService.copyShard(task, node.shardId, destinationShardId, latestCommitToCopy);

            assertThat(new ArrayList<>(copiedBlobs), containsInAnyOrder(uploadedBlobs.subList(0, latestToCopyIndex + 1).toArray()));
        }
    }

    public void testCopyShardFailure() throws IOException {
        var primaryTerm = randomLongBetween(1, 42);
        var commitCount = between(2, 15);
        var task = new CancellableTask(0, "test", "test", "test", TaskId.EMPTY_TASK_ID, Map.of());
        final boolean throwIOE = randomBoolean();
        final var blobsToCopy = new AtomicInteger();

        var node = new FakeStatelessNode(
            this::newEnvironment,
            this::newNodeEnvironment,
            xContentRegistry(),
            primaryTerm,
            TestProjectResolvers.allProjects()
        ) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    // the wait on commitCloseLatch below assumes every commit is released immediately, not true when delayed.
                    .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {

                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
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
                        // always fail last blob
                        if (blobsToCopy.decrementAndGet() == 0 || randomBoolean()) {
                            if (throwIOE) {
                                throw new IOException("Fail copy");
                            } else {
                                throw new RuntimeException("Fail copy");
                            }
                        }
                        innerContainer.copyBlob(purpose, sourceBlobContainer, sourceBlobName, blobName, blobSize, executor);
                    }
                };
            }
        };
        final Optional<CountDownLatch> releaseCopyThreads = maybeBlockCopyThreads(node);

        try (node) {
            ShardId sourceShardId = node.shardId;
            ObjectStoreService objectStoreService = node.objectStoreService;
            var commitCloseLatch = new CountDownLatch(commitCount);
            var commits = node.generateIndexCommits(commitCount, randomBoolean(), false, ignored -> commitCloseLatch.countDown());
            for (var indexCommit : commits) {
                node.commitService.onCommitCreation(indexCommit);
            }
            safeAwait(commitCloseLatch);
            blobsToCopy.set(commits.size());

            var destinationShardId = new ShardId(sourceShardId.getIndex(), node.shardId.getId() + 1);

            var failure = assertThrows(
                Exception.class,
                () -> objectStoreService.copyShard(
                    task,
                    sourceShardId,
                    destinationShardId,
                    new PrimaryTermAndGeneration(primaryTerm, Long.MAX_VALUE)
                )
            );
            assertThat(failure, instanceOf(throwIOE ? IOException.class : RuntimeException.class));
            assertThat(failure.getMessage(), equalTo("Fail copy"));

            releaseCopyThreads.ifPresent(CountDownLatch::countDown);
        }
    }

    public void testDeletingShardFileSkipsNotFoundProject() throws Exception {
        final long primaryTerm = randomLongBetween(10, 42);

        final Set<String> deletedShardFiles = ConcurrentCollections.newConcurrentSet();

        try (
            var testHarness = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                primaryTerm,
                TestProjectResolvers.allProjects()
            ) {
                @Override
                protected Settings nodeSettings() {
                    if (randomBoolean()) {
                        return super.nodeSettings();
                    } else {
                        return Settings.builder()
                            .put(super.nodeSettings())
                            .put(OBJECT_STORE_FILE_DELETION_DELAY.getKey(), TimeValue.timeValueMillis(between(10, 100)))
                            .build();
                    }
                }

                @Override
                public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                    return new FilterBlobContainer(innerContainer) {

                        @Override
                        protected BlobContainer wrapChild(BlobContainer child) {
                            return child;
                        }

                        @Override
                        public void deleteBlobsIgnoringIfNotExists(OperationPurpose purpose, Iterator<String> blobNames)
                            throws IOException {
                            deletedShardFiles.addAll(Iterators.toList(blobNames));
                        }
                    };
                }
            }
        ) {
            final var objectStoreService = testHarness.objectStoreService;

            // Block shard file deletions
            final int maxDeletionThreads = testHarness.threadPool.info(StatelessThreadPools.SHARD_WRITE_THREAD_POOL).getMax();
            final var startBarrier = new CyclicBarrier(maxDeletionThreads + 1);
            final var deletionBarrier = new CyclicBarrier(maxDeletionThreads + 1);
            for (int i = 0; i < maxDeletionThreads; i++) {
                testHarness.threadPool.executor(StatelessThreadPools.SHARD_WRITE_THREAD_POOL).submit(() -> {
                    safeAwait(startBarrier);
                    safeAwait(deletionBarrier);
                });
            }
            safeAwait(startBarrier);

            // create a new project and an index
            final ProjectId projectId = randomUniqueProjectId();
            final var projectSettingsBuilder = Settings.builder()
                .put("stateless.object_store.bucket", "bucket_" + projectId)
                .put("stateless.object_store.base_path", "base_path");
            if (randomBoolean()) {
                projectSettingsBuilder.put("stateless.object_store.type", "fs");
            }
            final var indexMetadata = IndexMetadata.builder("index")
                .settings(
                    Settings.builder()
                        .put(IndexMetadata.SETTING_INDEX_UUID, randomUUID())
                        .put(IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), 1)
                        .put(IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING.getKey(), 0)
                        .put(IndexMetadata.SETTING_INDEX_VERSION_CREATED.getKey(), Version.CURRENT)
                )
                .build();
            ClusterState state = testHarness.clusterService.state();
            Settings settings = projectSettingsBuilder.build();
            ClusterServiceUtils.setState(
                testHarness.clusterService,
                ClusterState.builder(state)
                    .putCustom(
                        ProjectStateRegistry.TYPE,
                        ProjectStateRegistry.builder(state).putProjectSettings(projectId, settings).build()
                    )
                    .putProjectMetadata(ProjectMetadata.builder(projectId).put(indexMetadata, false))
                    .build()
            );
            final BlobStoreRepository projectObjectStore = objectStoreService.getProjectObjectStore(projectId);
            assertNotNull(projectObjectStore);

            // 1. Delete a shard file of an index that is not found in any project
            objectStoreService.asyncDeleteShardFile(
                new StaleCompoundCommit(
                    new ShardId(new Index(randomIdentifier(), randomUUID()), between(0, 3)),
                    new PrimaryTermAndGeneration(primaryTerm, randomNonZeroPositiveLong()),
                    primaryTerm
                )
            );
            // 2. Delete another shard file of an index that is found when deletion task is initially created but remove when it runs
            objectStoreService.asyncDeleteShardFile(
                new StaleCompoundCommit(
                    new ShardId(new Index(indexMetadata.getIndex().getName(), indexMetadata.getIndexUUID()), 0),
                    new PrimaryTermAndGeneration(primaryTerm, randomNonZeroPositiveLong()),
                    primaryTerm
                )
            );
            // 3. Delete a normal shard file
            objectStoreService.asyncDeleteShardFile(
                new StaleCompoundCommit(
                    testHarness.shardId,
                    new PrimaryTermAndGeneration(primaryTerm, randomNonZeroPositiveLong()),
                    primaryTerm
                )
            );

            // Delete the project
            state = testHarness.clusterService.state();
            ClusterServiceUtils.setState(
                testHarness.clusterService,
                ClusterState.builder(state)
                    .metadata(Metadata.builder(state.metadata()).removeProject(projectId))
                    .routingTable(GlobalRoutingTable.builder(state.globalRoutingTable()).removeProject(projectId).build())
                    .build()
            );

            // Unblock the shard file deletions
            safeAwait(deletionBarrier);

            // Shard file deletion is called for the remaining project and skipped for any project that is not found
            assertBusy(() -> {
                assertThat(deletedShardFiles.size(), equalTo(1));
                assertThat(deletedShardFiles.iterator().next(), startsWith("indices/" + testHarness.shardId.getIndex().getUUID()));
            });

        }
    }

    @TestLogging(
        reason = "test that non-slow and slow translog uploads log at DEBUG and WARN level respectively",
        value = "org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService:DEBUG"
    )
    public void testTranslogUploadTimesLogLevels() throws Exception {
        var time = new AtomicLong(0);
        AtomicBoolean exceedThreshold = new AtomicBoolean(false);
        final TimeValue slowTranslogUploadLogThreshold = TimeValue.timeValueMillis(10);

        final long fastUploadDuration = randomLongBetween(0, slowTranslogUploadLogThreshold.millis() - 1);
        final long slowUploadDuration = randomLongBetween(
            slowTranslogUploadLogThreshold.millis() + 1,
            slowTranslogUploadLogThreshold.millis() + 100
        );

        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {
            @Override
            protected Settings nodeSettings() {
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(
                        ObjectStoreService.OBJECT_STORE_SLOW_TRANSLOG_UPLOAD_LOG_THRESHOLD_SETTING.getKey(),
                        slowTranslogUploadLogThreshold
                    )
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {
                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
                    }

                    @Override
                    public void writeBlobAtomic(
                        OperationPurpose purpose,
                        String blobName,
                        BytesReference bytes,
                        boolean failIfAlreadyExists
                    ) throws IOException {
                        if (purpose == OperationPurpose.TRANSLOG) {
                            if (exceedThreshold.get()) {
                                time.addAndGet(slowUploadDuration);
                            } else {
                                time.addAndGet(fastUploadDuration);
                            }
                        }
                        super.writeBlobAtomic(purpose, blobName, bytes, failIfAlreadyExists);
                    }
                };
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
        }) {
            var objectStoreService = testHarness.objectStoreService;

            // In case of no-delay, translog upload is fast and hence we log at DEBUG level
            var future1 = new PlainActionFuture<Void>();
            MockLog.assertThatLogger(() -> {
                objectStoreService.uploadTranslogFile("translog-1", new BytesArray(new byte[] { 1 }), () -> false, () -> {}, future1);
                safeGet(future1);
            },
                ObjectStoreService.class,
                new MockLog.SeenEventExpectation(
                    "slow translog debug",
                    ObjectStoreService.class.getCanonicalName(),
                    Level.DEBUG,
                    "*translog file*uploaded in*ms*"
                ),
                new MockLog.UnseenEventExpectation(
                    "slow translog warn",
                    ObjectStoreService.class.getCanonicalName(),
                    Level.WARN,
                    "*translog file*uploaded in*ms*"
                )
            );

            exceedThreshold.set(true);

            // In case of a delay that exceeds the slow translog upload threshold we log at WARN level
            var future2 = new PlainActionFuture<Void>();
            MockLog.assertThatLogger(() -> {
                objectStoreService.uploadTranslogFile("translog-2", new BytesArray(new byte[] { 2 }), () -> false, () -> {}, future2);
                safeGet(future2);
            },
                ObjectStoreService.class,
                new MockLog.UnseenEventExpectation(
                    "slow translog debug",
                    ObjectStoreService.class.getCanonicalName(),
                    Level.DEBUG,
                    "*translog file*uploaded in*ms*"
                ),
                new MockLog.SeenEventExpectation(
                    "slow translog warn",
                    ObjectStoreService.class.getCanonicalName(),
                    Level.WARN,
                    "*translog file*uploaded in*ms*"
                )
            );
        }
    }

    public void testTranslogUploadRecordsDurationAndSize() throws Exception {
        final var time = new AtomicLong(0);
        final var meterRegistry = new RecordingMeterRegistry();
        final long uploadDuration = randomLongBetween(0, 1_000_000);

        try (
            var testHarness = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                1,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                meterRegistry
            ) {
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
                public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                    return new FilterBlobContainer(innerContainer) {
                        @Override
                        protected BlobContainer wrapChild(BlobContainer child) {
                            return child;
                        }

                        @Override
                        public void writeBlobAtomic(
                            OperationPurpose purpose,
                            String blobName,
                            BytesReference bytes,
                            boolean failIfAlreadyExists
                        ) throws IOException {
                            if (purpose == OperationPurpose.TRANSLOG) {
                                time.addAndGet(uploadDuration);
                            }
                            super.writeBlobAtomic(purpose, blobName, bytes, failIfAlreadyExists);
                        }
                    };
                }
            }
        ) {
            final var bytes = new BytesArray(randomByteArrayOfLength(between(1, 64) * 1024));
            final var future = new PlainActionFuture<Void>();
            testHarness.objectStoreService.uploadTranslogFile("translog", bytes, () -> false, () -> {}, future);
            safeGet(future);

            assertThat(
                meterRegistry.getRecorder()
                    .getMeasurements(InstrumentType.LONG_HISTOGRAM, ObjectStoreService.TRANSLOG_UPLOAD_DURATION_HISTOGRAM)
                    .stream()
                    .map(Measurement::getLong)
                    .toList(),
                equalTo(List.of(uploadDuration))
            );
            assertThat(
                meterRegistry.getRecorder()
                    .getMeasurements(InstrumentType.LONG_HISTOGRAM, ObjectStoreService.TRANSLOG_UPLOAD_SIZE_HISTOGRAM)
                    .stream()
                    .map(Measurement::getLong)
                    .toList(),
                equalTo(List.of(ByteSizeUnit.BYTES.toKB(bytes.length())))
            );
        }
    }

    public void testTranslogUploadCallsOnBeforeUploadOnlyWhenItStarts() throws Exception {
        final var firstUploadStarted = new CountDownLatch(1);
        final var releaseFirstUpload = new CountDownLatch(1);
        final List<String> events = Collections.synchronizedList(new ArrayList<>());
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {
            @Override
            protected Settings nodeSettings() {
                // a single translog-upload slot
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(StatelessThreadPools.TRANSLOG_THREAD_POOL_SETTING + ".core", 1)
                    .put(StatelessThreadPools.TRANSLOG_THREAD_POOL_SETTING + ".max", 1)
                    .build();
            }

            @Override
            protected ThreadPool createThreadPool(Settings nodeSettings) {
                return new TestThreadPool("test", nodeSettings, StatelessPlugin.statelessExecutorBuilders(nodeSettings, true));
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {
                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
                    }

                    @Override
                    public void writeBlobAtomic(
                        OperationPurpose purpose,
                        String blobName,
                        BytesReference bytes,
                        boolean failIfAlreadyExists
                    ) throws IOException {
                        if (purpose == OperationPurpose.TRANSLOG) {
                            if (blobName.equals("translog-1")) {
                                firstUploadStarted.countDown();
                                safeAwait(releaseFirstUpload);
                            }
                            events.add("write " + blobName);
                        }
                        super.writeBlobAtomic(purpose, blobName, bytes, failIfAlreadyExists);
                    }
                };
            }
        }) {
            final var objectStoreService = testHarness.objectStoreService;
            final var firstFuture = new PlainActionFuture<Void>();
            objectStoreService.uploadTranslogFile(
                "translog-1",
                new BytesArray(new byte[] { 1 }),
                () -> false,
                () -> events.add("before translog-1"),
                firstFuture
            );
            safeAwait(firstUploadStarted);

            // the first upload holds the single slot, so the second upload waits in the task runner's queue
            // but does NOT call onBeforeUpload yet because it has not yet started running
            final var secondFuture = new PlainActionFuture<Void>();
            objectStoreService.uploadTranslogFile(
                "translog-2",
                new BytesArray(new byte[] { 2 }),
                () -> false,
                () -> events.add("before translog-2"),
                secondFuture
            );
            assertFalse(secondFuture.isDone());
            // the second queued upload has not been notified because the first upload is holding the lock
            assertThat(events, equalTo(List.of("before translog-1")));

            releaseFirstUpload.countDown();
            safeGet(firstFuture);
            safeGet(secondFuture);
            assertThat(events, equalTo(List.of("before translog-1", "write translog-1", "before translog-2", "write translog-2")));
        }
    }

    // test that a translog upload waiting in the task runner's queue is skipped if, when it is time to upload its translog was
    // already uploaded by some other upload
    public void testTranslogUploadIsSkippedWhenAlreadyUploadedWhileQueued() throws Exception {
        final var firstUploadStarted = new CountDownLatch(1);
        final var releaseFirstUpload = new CountDownLatch(1);
        final List<String> events = Collections.synchronizedList(new ArrayList<>());
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {
            @Override
            protected Settings nodeSettings() {
                // a single translog-upload slot
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(StatelessThreadPools.TRANSLOG_THREAD_POOL_SETTING + ".core", 1)
                    .put(StatelessThreadPools.TRANSLOG_THREAD_POOL_SETTING + ".max", 1)
                    .build();
            }

            @Override
            protected ThreadPool createThreadPool(Settings nodeSettings) {
                return new TestThreadPool("test", nodeSettings, StatelessPlugin.statelessExecutorBuilders(nodeSettings, true));
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {
                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
                    }

                    @Override
                    public void writeBlobAtomic(
                        OperationPurpose purpose,
                        String blobName,
                        BytesReference bytes,
                        boolean failIfAlreadyExists
                    ) throws IOException {
                        if (purpose == OperationPurpose.TRANSLOG) {
                            if (blobName.equals("translog-1")) {
                                firstUploadStarted.countDown();
                                safeAwait(releaseFirstUpload);
                            }
                            events.add("write " + blobName);
                        }
                        super.writeBlobAtomic(purpose, blobName, bytes, failIfAlreadyExists);
                    }
                };
            }
        }) {
            final var objectStoreService = testHarness.objectStoreService;
            final var firstFuture = new PlainActionFuture<Void>();
            objectStoreService.uploadTranslogFile(
                "translog-1",
                new BytesArray(new byte[] { 1 }),
                () -> false,
                () -> events.add("before translog-1"),
                firstFuture
            );
            safeAwait(firstUploadStarted);

            // the first upload holds the single slot, so the second upload waits in the task runner's queue
            final var translogAlreadyUploaded = new AtomicBoolean(false);
            final var secondFuture = new PlainActionFuture<Void>();
            objectStoreService.uploadTranslogFile(
                "translog-2",
                new BytesArray(new byte[] { 2 }),
                translogAlreadyUploaded::get,
                () -> events.add("before translog-2"),
                secondFuture
            );
            assertFalse(secondFuture.isDone());
            // while the second upload waits in the queue, its translog gets uploaded by some other upload
            translogAlreadyUploaded.set(true);

            releaseFirstUpload.countDown();
            safeGet(firstFuture);
            safeGet(secondFuture);
            // the second upload was not notified
            assertThat(events, equalTo(List.of("before translog-1", "write translog-1")));
        }
    }

    public void testTranslogUploadsRunInTheOrderTheyAreRequested() throws Exception {
        final var firstUploadStarted = new CountDownLatch(1);
        final var releaseFirstUpload = new CountDownLatch(1);
        final List<String> written = Collections.synchronizedList(new ArrayList<>());
        try (var testHarness = new FakeStatelessNode(this::newEnvironment, this::newNodeEnvironment, xContentRegistry()) {
            @Override
            protected Settings nodeSettings() {
                // a single translog-upload slot
                return Settings.builder()
                    .put(super.nodeSettings())
                    .put(StatelessThreadPools.TRANSLOG_THREAD_POOL_SETTING + ".core", 1)
                    .put(StatelessThreadPools.TRANSLOG_THREAD_POOL_SETTING + ".max", 1)
                    .build();
            }

            @Override
            public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                return new FilterBlobContainer(innerContainer) {
                    @Override
                    protected BlobContainer wrapChild(BlobContainer child) {
                        return child;
                    }

                    @Override
                    public void writeBlob(OperationPurpose purpose, String blobName, BytesReference bytes, boolean failIfAlreadyExists)
                        throws IOException {
                        if (purpose == OperationPurpose.TRANSLOG) {
                            if (blobName.equals("translog-0")) {
                                firstUploadStarted.countDown();
                                safeAwait(releaseFirstUpload);
                            }
                            written.add(blobName);
                        }
                        super.writeBlob(purpose, blobName, bytes, failIfAlreadyExists);
                    }
                };
            }
        }) {
            final var objectStoreService = testHarness.objectStoreService;
            final int uploads = between(4, 10);
            final var futures = new ArrayList<PlainActionFuture<Void>>();
            final var requested = new ArrayList<String>();
            try {
                for (int i = 0; i < uploads; i++) {
                    final var future = new PlainActionFuture<Void>();
                    futures.add(future);
                    requested.add("translog-" + i);
                    objectStoreService.uploadTranslogFile(
                        "translog-" + i,
                        new BytesArray(new byte[] { (byte) i }),
                        () -> false,
                        () -> {},
                        future
                    );
                    if (i == 0) {
                        // the first upload holds the single slot, so the next ones wait in the task runner's queue
                        safeAwait(firstUploadStarted);
                    }
                }
                for (var future : futures) {
                    assertFalse(future.isDone());
                }
                assertThat(written, equalTo(List.of()));
            } finally {
                releaseFirstUpload.countDown();
            }
            for (var future : futures) {
                safeGet(future);
            }
            assertThat(written, equalTo(requested));
        }
    }

    public void testBccMultipartUploadRecordsBccMultipartUploadPartStartLatency() throws Exception {
        final var time = new AtomicLong(0);
        final var meterRegistry = new RecordingMeterRegistry();

        final boolean isMultipart = randomBoolean();
        // A retry of an upload-part request should not record the metric: only the first upload-part request should record.
        // We retry each part at least once to assert that at the end we only recorded the metric once per part.
        final int retriesPerPart = randomIntBetween(1, 5);

        final var waitForUploadLatch = new CountDownLatch(1);

        try (
            var testHarness = new FakeStatelessNode(
                this::newEnvironment,
                this::newNodeEnvironment,
                xContentRegistry(),
                1,
                TestProjectResolvers.DEFAULT_PROJECT_ONLY,
                meterRegistry
            ) {
                @Override
                protected Settings nodeSettings() {
                    // upload every commit right away instead of batching it with other commits
                    return Settings.builder()
                        .put(super.nodeSettings())
                        .put(StatelessCommitService.STATELESS_UPLOAD_MAX_AMOUNT_COMMITS.getKey(), 1)
                        .build();
                }

                @Override
                protected ThreadPool createThreadPool(Settings nodeSettings) {
                    return new TestThreadPool("test", nodeSettings, StatelessPlugin.statelessExecutorBuilders(nodeSettings, true)) {
                        @Override
                        public long relativeTimeInNanos() {
                            return time.get();
                        }
                    };
                }

                @Override
                public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
                    return new FilterBlobContainer(innerContainer) {
                        @Override
                        protected BlobContainer wrapChild(BlobContainer child) {
                            return child;
                        }

                        @Override
                        public boolean supportsConcurrentMultipartUploads() {
                            return true;
                        }

                        @Override
                        public void writeBlobAtomic(
                            OperationPurpose purpose,
                            String blobName,
                            long blobSize,
                            BlobMultiPartInputStreamProvider provider,
                            boolean failIfAlreadyExists,
                            Executor executor
                        ) throws IOException {
                            // A single upload asks for the whole blob (i.e., `blobSize`) at once while a multipart upload asks for
                            // one part at a time advancing the clock by 10, 20 and 30 milliseconds before each request.
                            final int parts = isMultipart ? 3 : 1;
                            final long partSize = blobSize / parts;

                            for (int part = 1; part <= parts; part++) {
                                time.addAndGet(TimeUnit.MILLISECONDS.toNanos(10L * part));

                                final long offset = (part - 1) * partSize;
                                final long length = part == parts ? blobSize - offset : partSize;

                                provider.apply(offset, length).close();
                                for (int retry = 0; retry < retriesPerPart; retry++) {
                                    provider.apply(offset, length).close();
                                }
                            }
                        }
                    };
                }
            }
        ) {
            final var indexCommit = testHarness.generateIndexCommits(1).get(0);
            testHarness.commitService.onCommitCreation(indexCommit);
            testHarness.commitService.addListenerForUploadedGeneration(
                testHarness.shardId,
                indexCommit.getGeneration(),
                ActionListener.releasing(waitForUploadLatch::countDown)
            );
            safeAwait(waitForUploadLatch);

            final var measurements = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, ObjectStoreService.BCC_MULTIPART_UPLOAD_PART_START_LATENCY_HISTOGRAM);
            // time since the start of the upload is 10, 10 + 20 (=30), and 10 + 20 + 30 (=60) milliseconds
            assertThat(
                measurements.stream().map(Measurement::getLong).toList(),
                equalTo(isMultipart ? List.of(10L, 30L, 60L) : List.of(10L))
            );
            assertThat(
                measurements.stream().map(m -> m.attributes().get("multipart")).toList(),
                equalTo(isMultipart ? List.of(true, true, true) : List.of(false))
            );

            final var partDurations = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, ObjectStoreService.BCC_UPLOAD_PART_DURATION_HISTOGRAM);
            assertThat(partDurations.size(), equalTo((isMultipart ? 3 : 1) * (1 + retriesPerPart)));
            assertTrue(partDurations.stream().allMatch(m -> m.getLong() >= 0L));
            assertThat(
                partDurations.stream().map(m -> m.attributes().get("multipart")).distinct().toList(),
                equalTo(isMultipart ? List.of(true) : List.of(false))
            );

            final var objectStoreUploads = meterRegistry.getRecorder()
                .getMeasurements(InstrumentType.LONG_HISTOGRAM, BccUploadMetrics.BCC_OBJECT_STORE_UPLOAD_DURATION_HISTOGRAM_METRIC);
            assertThat(objectStoreUploads.size(), equalTo(1));
            assertThat(objectStoreUploads.getFirst().getLong(), greaterThanOrEqualTo(0L));
            assertThat(objectStoreUploads.getFirst().attributes().get(ObjectStoreService.UPLOAD_SUCCESS_ATTRIBUTE_KEY), equalTo(true));
            assertThat(objectStoreUploads.getFirst().attributes().get(BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY), notNullValue());
        }
    }

    public void testConnectionPoolSettings() {
        var config = new StatelessThreadPools.ThreadPoolConfig(10, 0, 10, 0, 10, 0, 10, 0, 10, 0, 10, 10, 0, 10, 0, 10);
        // This is what the `config` above should produce plus buffer added inside `connectionPoolSettings`.
        int expected = 6 * 10 + 6;

        var s3Settings = Settings.builder()
            .put(ObjectStoreService.TYPE_SETTING.getKey(), S3)
            .put(ObjectStoreService.CLIENT_SETTING.getKey(), "my_client")
            .put(ObjectStoreService.BUCKET_SETTING.getKey(), "bucket")
            .build();
        var s3ConnectionPoolsSettings = ObjectStoreService.connectionPoolSettings(s3Settings, config);
        assertEquals(Integer.toString(expected), s3ConnectionPoolsSettings.get("s3.client.my_client.max_connections"));

        var azureSettings = Settings.builder()
            .put(ObjectStoreService.TYPE_SETTING.getKey(), AZURE)
            .put(ObjectStoreService.CLIENT_SETTING.getKey(), "my_client")
            .put(ObjectStoreService.BUCKET_SETTING.getKey(), "bucket")
            .build();
        var azureConnectionPoolsSettings = ObjectStoreService.connectionPoolSettings(azureSettings, config);
        assertEquals(Integer.toString(expected), azureConnectionPoolsSettings.get("azure.client.my_client.max_connections"));

        var gcsSettings = Settings.builder()
            .put(ObjectStoreService.TYPE_SETTING.getKey(), GCS)
            .put(ObjectStoreService.CLIENT_SETTING.getKey(), "my_client")
            .put(ObjectStoreService.BUCKET_SETTING.getKey(), "bucket")
            .build();
        var gcsConnectionPoolsSettings = ObjectStoreService.connectionPoolSettings(gcsSettings, config);
        assertTrue(gcsConnectionPoolsSettings.isEmpty());

        var fsSettings = Settings.builder()
            .put(ObjectStoreService.TYPE_SETTING.getKey(), FS)
            .put(ObjectStoreService.BUCKET_SETTING.getKey(), "bucket")
            .build();
        var fsConnectionPoolsSettings = ObjectStoreService.connectionPoolSettings(fsSettings, config);
        assertTrue(fsConnectionPoolsSettings.isEmpty());

        var mockSettings = Settings.builder()
            .put(ObjectStoreService.TYPE_SETTING.getKey(), MOCK)
            .put(ObjectStoreService.BUCKET_SETTING.getKey(), "bucket")
            .build();
        var mockConnectionPoolsSettings = ObjectStoreService.connectionPoolSettings(mockSettings, config);
        assertTrue(mockConnectionPoolsSettings.isEmpty());
    }

    public void testListBlobsIgnoresMergeBlobsWithoutWarning() throws Exception {
        final var blobStorePath = PathUtils.get(createTempDir().toString());
        final var blobContainer = new FsBlobContainer(
            new FsBlobStore(randomIntBetween(1, 8) * 1024, blobStorePath, false),
            BlobPath.EMPTY,
            blobStorePath
        );
        final long primaryTerm = randomLongBetween(1L, 100L);
        final var bccGenerations = new HashSet<Long>();
        for (int i = randomIntBetween(1, 5); i > 0; i--) {
            bccGenerations.add(randomLongBetween(1L, 1000L));
        }
        for (long generation : bccGenerations) {
            writeRandomBlob(blobContainer, BccBlob.blobNameFromGeneration(generation));
        }
        final long maxBccGeneration = bccGenerations.stream().mapToLong(Long::longValue).max().getAsLong();
        // a merge blob must neither be listed nor be the latest blob
        final String mergeBlobName = randomMergeBlobName();
        writeRandomBlob(blobContainer, mergeBlobName);
        final String junkBlobName = randomAlphaOfLength(10);
        writeRandomBlob(blobContainer, junkBlobName);

        MockLog.assertThatLogger(() -> {
            try {
                final var blobs = ObjectStoreService.listBlobs(primaryTerm, blobContainer);
                assertThat(blobs, aMapWithSize(bccGenerations.size()));
                for (long generation : bccGenerations) {
                    assertThat(blobs, hasKey(new PrimaryTermAndGeneration(primaryTerm, generation)));
                }

                final var latestBlob = ObjectStoreService.getLatestBlob(blobContainer);
                assertThat(latestBlob, notNullValue());
                assertThat(latestBlob.v1(), equalTo(maxBccGeneration));
                assertThat(latestBlob.v2().name(), equalTo(BccBlob.blobNameFromGeneration(maxBccGeneration)));
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        },
            ObjectStoreService.class,
            new MockLog.UnseenEventExpectation(
                "no warning for merge blob",
                ObjectStoreService.class.getCanonicalName(),
                Level.WARN,
                "*" + mergeBlobName + "*"
            ),
            new MockLog.SeenEventExpectation(
                "warning for unknown blob",
                ObjectStoreService.class.getCanonicalName(),
                Level.WARN,
                "*" + junkBlobName + "*"
            )
        );
    }

    private static void writeRandomBlob(BlobContainer blobContainer, String blobName) throws IOException {
        blobContainer.writeBlob(OperationPurpose.INDICES, blobName, new BytesArray(randomByteArrayOfLength(between(1, 64))), true);
    }

    private void assertProjectObjectStoreNotFound(ObjectStoreService objectStoreService, ProjectId projectId) {
        final var e = expectThrows(RepositoryException.class, () -> objectStoreService.getProjectObjectStore(projectId));
        assertThat(e.getMessage(), equalTo("[" + StatelessPlugin.NAME + "] project [" + projectId + "] object store not found"));
    }

    private record CacheWriteCount(int writeCount, int regionStart, int regionEnd) {}

    /**
     * Computes the expected number of writes operations in cache that are required to fully read the bcc.
     */
    private static long computeCacheWriteCounts(BatchedCompoundCommit latestBcc, long latestBccSizeInBytes, long regionSizeInBytes) {
        CacheWriteCount result = new CacheWriteCount(0, 0, -1);
        if (latestBcc != null) {
            long offset = 0L;
            for (var compoundCommit : latestBcc.compoundCommits()) {
                assert offset == BlobCacheUtils.toPageAlignedSize(offset);

                // compute the number of writes in cache required
                result = getCacheWriteCount(offset, compoundCommit.headerSizeInBytes(), regionSizeInBytes, result);
                offset += compoundCommit.sizeInBytes();
                if (offset < latestBccSizeInBytes) {
                    long compoundCommitSizePageAligned = BlobCacheUtils.toPageAlignedSize(compoundCommit.sizeInBytes());
                    int paddingLength = Math.toIntExact(compoundCommitSizePageAligned - compoundCommit.sizeInBytes());

                    // When assertions are enabled, extra reads are executed to assert that padding bytes at the end of the compound commit
                    // are effectively zeros (see BatchedCompoundCommit#assertPaddingComposedOfZeros). Those reads trigger more cache misses
                    // and populates the cache for regions that do not include headers, so we must account for them in this test.
                    if (Assertions.ENABLED && 0 < paddingLength) {
                        result = getCacheWriteCount(offset, paddingLength, regionSizeInBytes, result);
                    }
                    offset += paddingLength;
                }
            }
        }
        return result.writeCount;
    }

    /**
     * Computes the expected number of writes operations in cache that are required to read {@code length} bytes at {@code offset}.
     */
    private static CacheWriteCount getCacheWriteCount(long offset, long length, long regionSizeInBytes, CacheWriteCount previous) {
        int writeCount = 0;
        // region where the read operation starts
        int regionStart = (int) (offset / regionSizeInBytes);
        if (regionStart != previous.regionEnd) {
            writeCount += 1;
        }
        // offset & region where the read operation completes
        long endOffset = offset + length;
        int regionEnd;
        if (endOffset % regionSizeInBytes == 0) {
            regionEnd = (int) ((endOffset - 1L) / regionSizeInBytes);
        } else {
            regionEnd = (int) (endOffset / regionSizeInBytes);
        }
        // number of regions over which the read operation spans
        writeCount += (regionEnd - regionStart);
        return new CacheWriteCount(Math.addExact(writeCount, previous.writeCount), regionStart, regionEnd);
    }

    private static long getCommitSize(StatelessCommitRef commitRef) throws IOException {
        long sizeInBytes = 0L;
        for (var additionalFile : commitRef.getAdditionalFiles()) {
            sizeInBytes += commitRef.getDirectory().fileLength(additionalFile);
        }
        return sizeInBytes;
    }

    private Optional<CountDownLatch> maybeBlockCopyThreads(FakeStatelessNode node) {
        if (randomBoolean()) {
            return Optional.empty();
        }
        final int numCopyThreads = node.threadPool.info(StatelessThreadPools.BLOB_COPY_THREAD_POOL).getMax();
        final var releaseThreadsLatch = new CountDownLatch(1);
        for (int i = 0; i < numCopyThreads; i++) {
            node.threadPool.executor(StatelessThreadPools.BLOB_COPY_THREAD_POOL).execute(() -> { safeAwait(releaseThreadsLatch); });
        }
        return Optional.of(releaseThreadsLatch);
    }
}
