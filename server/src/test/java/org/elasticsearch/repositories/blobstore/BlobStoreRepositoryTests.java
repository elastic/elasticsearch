/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the "Elastic License
 * 2.0", the "GNU Affero General Public License v3.0 only", and the "Server Side
 * Public License v 1"; you may not use this file except in compliance with, at
 * your election, the "Elastic License 2.0", the "GNU Affero General Public
 * License v3.0 only", or the "Server Side Public License, v 1".
 */

package org.elasticsearch.repositories.blobstore;

import org.apache.logging.log4j.Level;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.admin.cluster.repositories.delete.DeleteRepositoryRequest;
import org.elasticsearch.action.admin.cluster.repositories.delete.TransportDeleteRepositoryAction;
import org.elasticsearch.action.admin.cluster.repositories.put.PutRepositoryRequest;
import org.elasticsearch.action.admin.cluster.repositories.put.TransportPutRepositoryAction;
import org.elasticsearch.action.admin.cluster.snapshots.create.CreateSnapshotRequest;
import org.elasticsearch.action.admin.cluster.snapshots.create.CreateSnapshotResponse;
import org.elasticsearch.action.admin.cluster.snapshots.create.TransportCreateSnapshotAction;
import org.elasticsearch.action.admin.cluster.snapshots.get.GetSnapshotsRequest;
import org.elasticsearch.action.admin.cluster.snapshots.get.TransportGetSnapshotsAction;
import org.elasticsearch.action.support.ActionTestUtils;
import org.elasticsearch.action.support.PlainActionFuture;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.action.support.master.AcknowledgedResponse;
import org.elasticsearch.client.internal.Client;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.ClusterStateUpdateTask;
import org.elasticsearch.cluster.SnapshotsInProgress;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.IndexReshardingMetadata;
import org.elasticsearch.cluster.metadata.Metadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.RepositoriesMetadata;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.Numbers;
import org.elasticsearch.common.Strings;
import org.elasticsearch.common.UUIDs;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.bytes.BytesArray;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.MockBigArrays;
import org.elasticsearch.common.util.concurrent.EsExecutors;
import org.elasticsearch.core.CheckedRunnable;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.TestEnvironment;
import org.elasticsearch.index.IndexVersion;
import org.elasticsearch.index.IndexVersions;
import org.elasticsearch.index.snapshots.blobstore.BlobStoreIndexShardSnapshot;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.repositories.FinalizeSnapshotContext;
import org.elasticsearch.repositories.FinalizeSnapshotContext.UpdatedShardGenerations;
import org.elasticsearch.repositories.IndexId;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.RepositoryData;
import org.elasticsearch.repositories.RepositoryException;
import org.elasticsearch.repositories.RepositoryMissingException;
import org.elasticsearch.repositories.ShardGeneration;
import org.elasticsearch.repositories.ShardGenerations;
import org.elasticsearch.repositories.ShardSnapshotResult;
import org.elasticsearch.repositories.SnapshotShardContext;
import org.elasticsearch.repositories.fs.FsRepository;
import org.elasticsearch.snapshots.AbstractSnapshotIntegTestCase;
import org.elasticsearch.snapshots.Snapshot;
import org.elasticsearch.snapshots.SnapshotException;
import org.elasticsearch.snapshots.SnapshotId;
import org.elasticsearch.snapshots.SnapshotInfo;
import org.elasticsearch.snapshots.SnapshotState;
import org.elasticsearch.test.ESIntegTestCase;
import org.elasticsearch.test.ESSingleNodeTestCase;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.MockLog;
import org.elasticsearch.test.junit.annotations.TestLogging;
import org.elasticsearch.threadpool.ThreadPool;
import org.junit.After;

import java.io.IOException;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;

import static org.elasticsearch.cluster.metadata.IndexMetadata.SETTING_VERSION_CREATED;
import static org.elasticsearch.repositories.RepositoryDataTests.generateRandomRepoData;
import static org.elasticsearch.repositories.blobstore.BlobStoreRepository.INDEX_FILE_PREFIX;
import static org.elasticsearch.repositories.blobstore.BlobStoreRepository.MAX_HEAP_SIZE_FOR_SNAPSHOT_DELETION_SETTING;
import static org.elasticsearch.repositories.blobstore.BlobStoreRepository.METADATA_BLOB_NAME_SUFFIX;
import static org.elasticsearch.repositories.blobstore.BlobStoreRepository.METADATA_PREFIX;
import static org.elasticsearch.repositories.blobstore.BlobStoreRepository.SNAPSHOT_PREFIX;
import static org.elasticsearch.test.hamcrest.ElasticsearchAssertions.assertAcked;
import static org.hamcrest.Matchers.allOf;
import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.empty;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.greaterThanOrEqualTo;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.lessThanOrEqualTo;
import static org.hamcrest.Matchers.nullValue;

/**
 * Tests for the {@link BlobStoreRepository} and its subclasses.
 */
public class BlobStoreRepositoryTests extends ESSingleNodeTestCase {

    static final String REPO_TYPE = "fs";
    private static final String TEST_REPO_NAME = "test-repo";

    public void testRetrieveSnapshots() {
        final Client client = client();
        final Path location = ESIntegTestCase.randomRepoPath(node().settings());

        logger.info("-->  creating repository");
        AcknowledgedResponse putRepositoryResponse = client.admin()
            .cluster()
            .preparePutRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, TEST_REPO_NAME)
            .setType(REPO_TYPE)
            .setSettings(Settings.builder().put(node().settings()).put("location", location))
            .get();
        assertThat(putRepositoryResponse.isAcknowledged(), equalTo(true));

        logger.info("--> creating an index and indexing documents");
        final String indexName = "test-idx";
        createIndex(indexName);
        ensureGreen();
        int numDocs = randomIntBetween(10, 20);
        for (int i = 0; i < numDocs; i++) {
            String id = Integer.toString(i);
            prepareIndex(indexName).setId(id).setSource("text", "sometext").get();
        }
        indicesAdmin().prepareFlush(indexName).get();

        logger.info("--> create first snapshot");
        CreateSnapshotResponse createSnapshotResponse = client.admin()
            .cluster()
            .prepareCreateSnapshot(TEST_REQUEST_TIMEOUT, TEST_REPO_NAME, "test-snap-1")
            .setWaitForCompletion(true)
            .setIndices(indexName)
            .get();
        final SnapshotId snapshotId1 = createSnapshotResponse.getSnapshotInfo().snapshotId();

        logger.info("--> create second snapshot");
        createSnapshotResponse = client.admin()
            .cluster()
            .prepareCreateSnapshot(TEST_REQUEST_TIMEOUT, TEST_REPO_NAME, "test-snap-2")
            .setWaitForCompletion(true)
            .setIndices(indexName)
            .get();
        final SnapshotId snapshotId2 = createSnapshotResponse.getSnapshotInfo().snapshotId();

        logger.info("--> make sure the node's repository can resolve the snapshots");
        final RepositoriesService repositoriesService = getInstanceFromNode(RepositoriesService.class);
        final BlobStoreRepository repository = (BlobStoreRepository) repositoriesService.repository(TEST_REPO_NAME);
        final List<SnapshotId> originalSnapshots = Arrays.asList(snapshotId1, snapshotId2);

        List<SnapshotId> snapshotIds = ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository)
            .getSnapshotIds()
            .stream()
            .sorted((s1, s2) -> s1.getName().compareTo(s2.getName()))
            .toList();
        assertThat(snapshotIds, equalTo(originalSnapshots));
    }

    public void testReadAndWriteSnapshotsThroughIndexFile() throws Exception {
        final BlobStoreRepository repository = setupRepo();
        final long pendingGeneration = repository.metadata.pendingGeneration();
        // write to and read from a index file with no entries
        assertThat(ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository).getSnapshotIds().size(), equalTo(0));
        final RepositoryData emptyData = RepositoryData.EMPTY;
        writeIndexGen(repository, emptyData, emptyData.getGenId());
        RepositoryData repoData = ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository);
        assertEquals(repoData, emptyData);
        assertEquals(repoData.getIndices().size(), 0);
        assertEquals(repoData.getSnapshotIds().size(), 0);
        assertEquals(pendingGeneration + 1L, repoData.getGenId());

        // write to and read from an index file with snapshots but no indices
        repoData = addRandomSnapshotsToRepoData(repoData, false);
        writeIndexGen(repository, repoData, repoData.getGenId());
        assertEquals(repoData, ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository));

        // write to and read from a index file with random repository data
        repoData = addRandomSnapshotsToRepoData(ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), true);
        writeIndexGen(repository, repoData, repoData.getGenId());
        assertEquals(repoData, ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository));
    }

    public void testWriteLegacyIndexGenReturnsNoShardGenerations() {
        final BlobStoreRepository repository = setupRepo();
        final IndexId indexId = new IndexId("index", UUIDs.randomBase64UUID());
        final SnapshotId snapshotId = new SnapshotId("snapshot", UUIDs.randomBase64UUID());
        final IndexVersion version = IndexVersions.V_7_5_0;
        final var details = new RepositoryData.SnapshotDetails(SnapshotState.SUCCESS, version, 1L, 2L, "");
        final var updatedShardGenerations = new UpdatedShardGenerations(
            ShardGenerations.builder().put(indexId, 0, new ShardGeneration(0L)).build(),
            ShardGenerations.EMPTY
        );
        final RepositoryData repositoryData = RepositoryData.EMPTY.addSnapshot(snapshotId, details, updatedShardGenerations, null, null);
        assertEquals(updatedShardGenerations.liveIndices(), repositoryData.shardGenerations());
        final RepositoryData written = safeAwait(
            listener -> repository.writeIndexGen(repositoryData, repositoryData.getGenId(), version, Function.identity(), listener)
        );

        assertEquals(ShardGenerations.EMPTY, written.shardGenerations());
        assertEquals(List.of(snapshotId), written.getSnapshots(indexId));
    }

    public void testIndexGenerationalFiles() throws Exception {
        final BlobStoreRepository repository = setupRepo();
        assertEquals(ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), RepositoryData.EMPTY);

        final long pendingGeneration = repository.metadata.pendingGeneration();

        // write to index generational file
        RepositoryData repositoryData = generateRandomRepoData();
        writeIndexGen(repository, repositoryData, RepositoryData.EMPTY_REPO_GEN);
        assertThat(ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), equalTo(repositoryData));
        final long expectedGeneration = pendingGeneration + 1L;
        assertThat(repository.latestIndexBlobId(), equalTo(expectedGeneration));
        assertThat(repository.readSnapshotIndexLatestBlob(), equalTo(expectedGeneration));

        // adding more and writing to a new index generational file
        repositoryData = addRandomSnapshotsToRepoData(ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), true);
        writeIndexGen(repository, repositoryData, repositoryData.getGenId());
        assertEquals(ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), repositoryData);
        assertThat(repository.latestIndexBlobId(), equalTo(expectedGeneration + 1L));
        assertThat(repository.readSnapshotIndexLatestBlob(), equalTo(expectedGeneration + 1L));

        // removing a snapshot and writing to a new index generational file
        repositoryData = ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository)
            .removeSnapshots(Collections.singleton(repositoryData.getSnapshotIds().iterator().next()), ShardGenerations.EMPTY);
        writeIndexGen(repository, repositoryData, repositoryData.getGenId());
        assertEquals(ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), repositoryData);
        assertThat(repository.latestIndexBlobId(), equalTo(expectedGeneration + 2L));
        assertThat(repository.readSnapshotIndexLatestBlob(), equalTo(expectedGeneration + 2L));

        // adding more snapshots to check that writeIndexGen checks the actual repo metadata and fails on a readonly repository
        final var newRepositoryData = addRandomSnapshotsToRepoData(ESBlobStoreRepositoryIntegTestCase.getRepositoryData(repository), true);
        final var barrier = new CyclicBarrier(2);
        final var setReadonlyPromise = blockAndSetRepositoryReadOnly(repository.getMetadata().name(), barrier);
        safeAwait(barrier); // wait for set-readonly task to start executing
        safeAwait(l -> {
            repository.writeIndexGen(
                newRepositoryData,
                newRepositoryData.getGenId(),
                IndexVersion.current(),
                Function.identity(),
                ActionTestUtils.assertNoSuccessListener(e -> {
                    assertThat(
                        asInstanceOf(RepositoryException.class, e).getMessage(),
                        containsString("[test-repo] Failed to execute cluster state update [set pending repository generation")
                    );
                    assertThat(
                        asInstanceOf(IllegalArgumentException.class, e.getCause()).getMessage(),
                        containsString("[test-repo] repository is readonly, cannot update root blob")
                    );
                    l.onResponse(null);
                })
            );
            safeAwait(barrier); // allow set-readonly task to proceed now that the set-pending-generation task is enqueued
        });
        safeAwait(setReadonlyPromise);
    }

    /**
     * Submits a cluster state update which blocks on the {@code barrier} twice and then marks the given repository as readonly.
     * @return a promise that is completed when the cluster state update finishes.
     */
    private SubscribableListener<Void> blockAndSetRepositoryReadOnly(String repositoryName, CyclicBarrier barrier) {
        return SubscribableListener.newForked(
            l -> getInstanceFromNode(ClusterService.class).submitUnbatchedStateUpdateTask(
                "update readonly flag",
                new ClusterStateUpdateTask() {
                    @Override
                    public ClusterState execute(ClusterState currentState) {
                        safeAwait(barrier);
                        safeAwait(barrier);
                        return new ClusterState.Builder(currentState).metadata(
                            Metadata.builder(currentState.metadata())
                                .putCustom(
                                    RepositoriesMetadata.TYPE,
                                    new RepositoriesMetadata(
                                        RepositoriesMetadata.get(currentState)
                                            .repositories()
                                            .stream()
                                            .map(
                                                r -> r.name().equals(repositoryName)
                                                    ? new RepositoryMetadata(
                                                        r.name(),
                                                        r.uuid(),
                                                        r.type(),
                                                        Settings.builder()
                                                            .put(r.settings())
                                                            .put(BlobStoreRepository.READONLY_SETTING_KEY, "true")
                                                            .build(),
                                                        r.generation(),
                                                        r.pendingGeneration()
                                                    )
                                                    : r
                                            )
                                            .toList()
                                    )
                                )
                        ).build();
                    }

                    @Override
                    public void onFailure(Exception e) {
                        l.onFailure(e);
                    }

                    @Override
                    public void clusterStateProcessed(ClusterState initialState, ClusterState newState) {
                        l.onResponse(null);
                    }
                }
            )
        );
    }

    public void testCorruptIndexLatestFile() throws Exception {
        final BlobStoreRepository repository = setupRepo();

        final long generation = randomLong();
        final byte[] generationBytes = Numbers.longToBytes(generation);

        final byte[] buffer = new byte[16];
        System.arraycopy(generationBytes, 0, buffer, 0, 8);

        for (int i = 0; i < 16; i++) {
            repository.blobContainer()
                .writeBlob(OperationPurpose.SNAPSHOT_METADATA, BlobStoreRepository.INDEX_LATEST_BLOB, new BytesArray(buffer, 0, i), false);
            if (i == 8) {
                assertThat(repository.readSnapshotIndexLatestBlob(), equalTo(generation));
            } else {
                assertThat(
                    expectThrows(RepositoryException.class, repository::readSnapshotIndexLatestBlob).getMessage(),
                    allOf(
                        containsString("exception reading blob [index.latest]: expected 8 bytes"),
                        i < 8 ? containsString("blob was " + i + " bytes") : containsString("blob was longer")
                    )
                );
            }
        }
    }

    public void testRepositoryDataConcurrentModificationNotAllowed() {
        final BlobStoreRepository repository = setupRepo();

        // write to index generational file
        RepositoryData repositoryData = generateRandomRepoData();
        final long startingGeneration = repositoryData.getGenId();
        writeIndexGen(repository, repositoryData, startingGeneration);

        // write repo data again to index generational file, errors because we already wrote to the
        // N+1 generation from which this repository data instance was created
        final RepositoryData fresherRepositoryData = repositoryData.withGenId(startingGeneration + 1);

        assertThat(
            safeAwaitFailure(
                RepositoryData.class,
                listener -> repository.writeIndexGen(
                    fresherRepositoryData,
                    repositoryData.getGenId(),
                    IndexVersion.current(),
                    Function.identity(),
                    listener
                )
            ),
            instanceOf(RepositoryException.class)
        );
    }

    public void testBadChunksize() {
        final Client client = client();
        final Path location = ESIntegTestCase.randomRepoPath(node().settings());

        expectThrows(
            RepositoryException.class,
            () -> client.admin()
                .cluster()
                .preparePutRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, TEST_REPO_NAME)
                .setType(REPO_TYPE)
                .setSettings(
                    Settings.builder()
                        .put(node().settings())
                        .put("location", location)
                        .put("chunk_size", randomLongBetween(-10, 0), ByteSizeUnit.BYTES)
                )
                .get()
        );
    }

    public void testRepositoryDataDetails() throws Exception {
        final BlobStoreRepository repository = setupRepo();
        final String repositoryName = repository.getMetadata().name();

        createIndex("green-index");
        ensureGreen("green-index");

        assertAcked(
            indicesAdmin().prepareCreate("red-index")
                .setSettings(
                    Settings.builder()
                        .put(IndexMetadata.INDEX_ROUTING_EXCLUDE_GROUP_SETTING.getConcreteSettingForNamespace("_name").getKey(), "*")
                        .build()
                )
                .setWaitForActiveShards(0)
        );

        final long beforeStartTime = getInstanceFromNode(ThreadPool.class).absoluteTimeInMillis();
        final CreateSnapshotResponse createSnapshotResponse = clusterAdmin().prepareCreateSnapshot(
            TEST_REQUEST_TIMEOUT,
            repositoryName,
            "test-snap-1"
        ).setWaitForCompletion(true).setPartial(true).get();
        final long afterEndTime = System.currentTimeMillis();

        assertThat(createSnapshotResponse.getSnapshotInfo().state(), equalTo(SnapshotState.PARTIAL));
        final SnapshotId snapshotId = createSnapshotResponse.getSnapshotInfo().snapshotId();

        final Consumer<RepositoryData.SnapshotDetails> snapshotDetailsAsserter = snapshotDetails -> {
            assertThat(snapshotDetails.getSnapshotState(), equalTo(SnapshotState.PARTIAL));
            assertThat(snapshotDetails.getVersion(), equalTo(IndexVersion.current()));
            assertThat(snapshotDetails.getStartTimeMillis(), allOf(greaterThanOrEqualTo(beforeStartTime), lessThanOrEqualTo(afterEndTime)));
            assertThat(
                snapshotDetails.getEndTimeMillis(),
                allOf(
                    greaterThanOrEqualTo(beforeStartTime),
                    lessThanOrEqualTo(afterEndTime),
                    greaterThanOrEqualTo(snapshotDetails.getStartTimeMillis())
                )
            );
        };

        final RepositoryData repositoryData = AbstractSnapshotIntegTestCase.getRepositoryData(repository);
        final RepositoryData.SnapshotDetails snapshotDetails = repositoryData.getSnapshotDetails(snapshotId);
        snapshotDetailsAsserter.accept(snapshotDetails);

        // now check the handling of the case where details are missing, by removing the details from the repo data as if from an
        // older repo format and verifing that they are refreshed from the SnapshotInfo when writing the repo data out

        writeIndexGen(
            repository,
            repositoryData.withExtraDetails(
                Collections.singletonMap(
                    snapshotId,
                    new RepositoryData.SnapshotDetails(SnapshotState.PARTIAL, IndexVersion.current(), -1, -1, null)
                )
            ),
            repositoryData.getGenId()
        );

        snapshotDetailsAsserter.accept(AbstractSnapshotIntegTestCase.getRepositoryData(repository).getSnapshotDetails(snapshotId));
    }

    private static void writeIndexGen(BlobStoreRepository repository, RepositoryData repositoryData, long generation) {
        safeAwait(
            (ActionListener<RepositoryData> listener) -> repository.writeIndexGen(
                repositoryData,
                generation,
                IndexVersion.current(),
                Function.identity(),
                listener
            )
        );
    }

    private BlobStoreRepository setupRepo() {
        return setupRepo(Settings.EMPTY);
    }

    private BlobStoreRepository setupRepo(Settings extraSettings) {
        final Client client = client();
        final Path location = ESIntegTestCase.randomRepoPath(node().settings());

        Settings.Builder repoSettings = Settings.builder().put(node().settings()).put("location", location).put(extraSettings);
        boolean compress = randomBoolean();
        if (compress == false) {
            repoSettings.put(BlobStoreRepository.COMPRESS_SETTING.getKey(), false);
        }
        AcknowledgedResponse putRepositoryResponse = client.admin()
            .cluster()
            .preparePutRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, TEST_REPO_NAME)
            .setType(REPO_TYPE)
            .setSettings(repoSettings)
            .setVerify(false) // prevent eager reading of repo data
            .get(TimeValue.timeValueSeconds(10));
        assertThat(putRepositoryResponse.isAcknowledged(), equalTo(true));

        final RepositoriesService repositoriesService = getInstanceFromNode(RepositoriesService.class);
        final BlobStoreRepository repository = (BlobStoreRepository) repositoriesService.repository(TEST_REPO_NAME);
        assertThat("getBlobContainer has to be lazy initialized", repository.getBlobContainer(), nullValue());
        assertEquals("Compress must be set to", compress, repository.isCompress());
        return repository;
    }

    @After
    public void removeRepo() {
        try {
            client().admin()
                .cluster()
                .prepareDeleteRepository(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, TEST_REPO_NAME)
                .get(TimeValue.timeValueSeconds(10));
        } catch (RepositoryMissingException e) {
            // ok, not all tests create the test repo
        }
    }

    private RepositoryData addRandomSnapshotsToRepoData(RepositoryData repoData, boolean inclIndices) {
        int numSnapshots = randomIntBetween(1, 20);
        for (int i = 0; i < numSnapshots; i++) {
            SnapshotId snapshotId = new SnapshotId(randomAlphaOfLength(8), UUIDs.randomBase64UUID());
            int numIndices = inclIndices ? randomIntBetween(0, 20) : 0;
            final ShardGenerations.Builder builder = ShardGenerations.builder();
            for (int j = 0; j < numIndices; j++) {
                builder.put(new IndexId(randomAlphaOfLength(8), UUIDs.randomBase64UUID()), 0, new ShardGeneration(1L));
            }
            final ShardGenerations shardGenerations = builder.build();
            final Map<IndexId, String> indexLookup = shardGenerations.indices()
                .stream()
                .collect(Collectors.toMap(Function.identity(), ind -> randomAlphaOfLength(256)));
            final RepositoryData.SnapshotDetails details = new RepositoryData.SnapshotDetails(
                randomFrom(SnapshotState.SUCCESS, SnapshotState.PARTIAL, SnapshotState.FAILED),
                IndexVersion.current(),
                randomNonNegativeLong(),
                randomNonNegativeLong(),
                randomAlphaOfLength(10)
            );
            repoData = repoData.addSnapshot(
                snapshotId,
                details,
                new UpdatedShardGenerations(shardGenerations, ShardGenerations.EMPTY),
                indexLookup,
                indexLookup.values().stream().collect(Collectors.toMap(Function.identity(), ignored -> UUIDs.randomBase64UUID(random())))
            );
        }
        return repoData;
    }

    public void testEnsureUploadListenerIsResolvedWhenAFileSnapshotTaskFails() throws Exception {
        final ProjectId projectId = randomProjectIdOrDefault();
        Settings settings = Settings.builder().put("location", randomAlphaOfLength(10)).build();
        RepositoryMetadata repositoryMetadata = new RepositoryMetadata(randomAlphaOfLength(10), FsRepository.TYPE, settings);
        final ClusterService clusterService = BlobStoreTestUtil.mockClusterService(projectId, repositoryMetadata);
        final FsRepository repository = new FsRepository(
            projectId,
            repositoryMetadata,
            createEnvironment(),
            xContentRegistry(),
            clusterService,
            MockBigArrays.NON_RECYCLING_INSTANCE,
            new RecoverySettings(Settings.EMPTY, new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))
        ) {
            @Override
            protected void snapshotFile(SnapshotShardContext context, BlobStoreIndexShardSnapshot.FileInfo fileInfo) throws IOException {
                // Randomly fail some file snapshot tasks
                if (randomBoolean()) {
                    throw new IOException("cannot upload file");
                }
            }
        };
        clusterService.addStateApplier(event -> repository.updateState(event.state()));
        // Apply state once to initialize repo properly like RepositoriesService would
        repository.updateState(clusterService.state());
        repository.start();
        // Generate some FileInfo, as the files that get uploaded as part of the shard snapshot
        SnapshotShardContext context = ShardSnapshotTaskRunnerTests.dummyContext();
        int noOfFiles = randomIntBetween(10, 100);
        BlockingQueue<BlobStoreIndexShardSnapshot.FileInfo> files = new LinkedBlockingQueue<>(noOfFiles);
        PlainActionFuture<Void> listenerCalled = new PlainActionFuture<>();
        ActionListener<Collection<Void>> allFilesUploadListener = ActionListener.running(() -> listenerCalled.onResponse(null));
        for (int i = 0; i < noOfFiles; i++) {
            files.add(ShardSnapshotTaskRunnerTests.dummyFileInfo());
        }
        repository.snapshotFiles(context, files, allFilesUploadListener);
        listenerCalled.get(10, TimeUnit.SECONDS);
    }

    public void testGetRepositoryDataThreadContext() {
        final var future = new PlainActionFuture<Void>();
        try (var listeners = new RefCountingListener(future)) {
            final var repo = setupRepo();
            final int threads = between(1, 5);
            final var barrier = new CyclicBarrier(threads);
            final var headerName = "test-header";
            final var threadPool = client().threadPool();
            final var threadContext = threadPool.getThreadContext();
            for (int i = 0; i < threads; i++) {
                final var headerValue = randomAlphaOfLength(10);
                try (var ignored = threadContext.stashContext()) {
                    threadContext.putHeader(headerName, headerValue);
                    threadPool.generic().execute(ActionRunnable.wrap(listeners.acquire(), l -> {
                        safeAwait(barrier);
                        repo.getRepositoryData(EsExecutors.DIRECT_EXECUTOR_SERVICE, l.map(repositoryData -> {
                            assertEquals(headerValue, threadContext.getHeader(headerName));
                            return null;
                        }));
                    }));
                }
            }
        }
        future.actionGet(10, TimeUnit.SECONDS);
    }

    public void testGetRepositoryDataForking() {
        final var forkedListeners = Collections.synchronizedList(new ArrayList<Runnable>());
        final var future = new PlainActionFuture<Void>();
        try (var listeners = new RefCountingListener(future)) {
            final var repo = setupRepo();
            final int threads = between(1, 5);
            final var barrier = new CyclicBarrier(threads);
            final var threadPool = client().threadPool();
            final var testThread = Thread.currentThread();
            final var resultsCountDown = new CountDownLatch(threads);
            for (int i = 0; i < threads; i++) {
                threadPool.generic().execute(ActionRunnable.wrap(listeners.acquire(), l -> {
                    final var callingThread = Thread.currentThread();
                    safeAwait(barrier);
                    repo.getRepositoryData(runnable -> {
                        forkedListeners.add(runnable);
                        resultsCountDown.countDown();
                    }, l.map(repositoryData -> {
                        final var currentThread = Thread.currentThread();
                        if (currentThread == testThread) {
                            assertEquals(0, resultsCountDown.getCount());
                        } else {
                            assertSame(callingThread, currentThread);
                            resultsCountDown.countDown();
                        }
                        return null;
                    }));
                }));
            }
            safeAwait(resultsCountDown);
            forkedListeners.forEach(Runnable::run);
            repo.getRepositoryData(runnable -> fail("should use cached value and not fork"), listeners.acquire(ignored -> {}));
        }
        future.actionGet(10, TimeUnit.SECONDS);
    }

    private Environment createEnvironment() {
        Path home = createTempDir();
        return TestEnvironment.newEnvironment(
            Settings.builder()
                .put(Environment.PATH_HOME_SETTING.getKey(), home.toAbsolutePath())
                .put(Environment.PATH_REPO_SETTING.getKey(), home.resolve("repo").toAbsolutePath())
                .build()
        );
    }

    public void testUuidCreationLogging() {
        final var repo = setupRepo();
        final var repoMetadata = repo.getMetadata();
        final var repoName = repoMetadata.name();
        final var snapshot = randomIdentifier();

        MockLog.assertThatLogger(
            () -> safeGet(
                client().execute(
                    TransportCreateSnapshotAction.TYPE,
                    new CreateSnapshotRequest(TEST_REQUEST_TIMEOUT, repoName, snapshot).waitForCompletion(true)
                )
            ),
            BlobStoreRepository.class,
            new MockLog.SeenEventExpectation(
                "new repo uuid message",
                BlobStoreRepository.class.getCanonicalName(),
                Level.INFO,
                Strings.format("Generated new repository UUID [*] for repository %s in generation [*]", repo.toStringShort())
            )
        );

        MockLog.assertThatLogger(
            // no more "Generated" messages ...
            () -> {
                safeGet(
                    client().execute(
                        TransportDeleteRepositoryAction.TYPE,
                        new DeleteRepositoryRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, repoName)
                    )
                );

                // we get a "Registering" message when re-registering the repository with ?verify=true (the default)
                MockLog.assertThatLogger(
                    () -> safeGet(
                        client().execute(
                            TransportPutRepositoryAction.TYPE,
                            new PutRepositoryRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, repoName).type("fs")
                                .verify(true)
                                .settings(repoMetadata.settings())
                        )
                    ),
                    RepositoriesService.class,
                    new MockLog.SeenEventExpectation(
                        "existing repo uuid message",
                        RepositoriesService.class.getCanonicalName(),
                        Level.INFO,
                        Strings.format("Registering repository %s with repository UUID *", repo.toStringShort())
                    )
                );

                safeGet(
                    client().execute(
                        TransportCreateSnapshotAction.TYPE,
                        new CreateSnapshotRequest(TEST_REQUEST_TIMEOUT, repoName, randomIdentifier()).waitForCompletion(true)
                    )
                );
                assertTrue(
                    safeGet(client().execute(TransportGetSnapshotsAction.TYPE, new GetSnapshotsRequest(TEST_REQUEST_TIMEOUT, repoName)))
                        .getSnapshots()
                        .stream()
                        .anyMatch(snapshotInfo -> snapshotInfo.snapshotId().getName().equals(snapshot))
                );

                safeGet(
                    client().execute(
                        TransportDeleteRepositoryAction.TYPE,
                        new DeleteRepositoryRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, repoName)
                    )
                );

                // No "Registering" message with ?verify=false because we don't read the repo data yet
                MockLog.assertThatLogger(
                    () -> safeGet(
                        client().execute(
                            TransportPutRepositoryAction.TYPE,
                            new PutRepositoryRequest(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT, repoName).type("fs")
                                .verify(false)
                                .settings(repoMetadata.settings())
                        )
                    ),
                    RepositoriesService.class,
                    new MockLog.UnseenEventExpectation(
                        "existing repo uuid message",
                        RepositoriesService.class.getCanonicalName(),
                        Level.INFO,
                        "Registering repository*"
                    )
                );

                // But we do get the "Registering" message the first time we read the repo
                MockLog.assertThatLogger(
                    () -> safeGet(
                        client().execute(
                            TransportCreateSnapshotAction.TYPE,
                            new CreateSnapshotRequest(TEST_REQUEST_TIMEOUT, repoName, randomIdentifier()).waitForCompletion(true)
                        )
                    ),
                    RepositoriesService.class,
                    new MockLog.SeenEventExpectation(
                        "existing repo uuid message",
                        RepositoriesService.class.getCanonicalName(),
                        Level.INFO,
                        Strings.format("Registering repository %s with repository UUID *", repo.toStringShort())
                    )
                );
            },
            BlobStoreRepository.class,
            new MockLog.UnseenEventExpectation(
                "no repo uuid generated messages",
                BlobStoreRepository.class.getCanonicalName(),
                Level.INFO,
                "Generated new repository UUID*"
            )
        );
    }

    /**
     * Tests writing to a {@link BlobStoreRepository.BlobsToDelete} until the configured capacity is exhausted.
     * While there is capacity, the blobs-to-delete are compressed and written to the underlying stream.
     * Once capacity is reached, we continue to write blobs, expecting that they will not be written to the underlying stream.
     * When we read from the stream, we expect only the successful writes to be returned
     */
    @TestLogging(reason = "test includes assertions about logging", value = "org.elasticsearch.repositories.blobstore:WARN")
    public void testBlobsToDeleteCapacity() {
        int heapMemory = randomIntBetween(0, 20000);
        int leakedBlobCount = 0;

        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setPersistentSettings(
                Settings.builder().put("repositories.blobstore.max_heap_size_for_snapshot_deletion", heapMemory + "b").build()
            )
            .get();

        final var repo = setupRepo();
        try (var blobsToDelete = repo.new BlobsToDelete()) {
            try (var mockLog = MockLog.capture(BlobStoreRepository.class)) {
                final var expectedShardGenerations = ShardGenerations.builder();
                final var expectedBlobsToDelete = new HashSet<String>();
                int blobCount = 0;

                // Write while there is capacity, and then bound the number of leaked blobs
                while (leakedBlobCount < 100) {
                    // Generate the next entry to write
                    final var indexId = new IndexId(randomIdentifier(), randomUUID());

                    final List<String> blobNames;
                    final CheckedRunnable<Exception> addResult; // never an empty write, so the test always completes
                    final UnaryOperator<String> blobNameOperator;
                    // randomly choose between shard-level and index-level records
                    if (randomBoolean()) {
                        final var shardId = between(0, 10);
                        final var shardGeneration = new ShardGeneration(randomUUID());
                        expectedShardGenerations.put(indexId, shardId, shardGeneration);
                        blobNames = randomList(
                            1,
                            100,
                            () -> randomFrom(METADATA_PREFIX, INDEX_FILE_PREFIX, SNAPSHOT_PREFIX) + randomUUID() + randomFrom(
                                "",
                                METADATA_BLOB_NAME_SUFFIX
                            )
                        );
                        addResult = () -> blobsToDelete.addShardDeleteResult(indexId, shardId, shardGeneration, blobNames);
                        final var shardPath = repo.basePath()
                            .add("indices")
                            .add(indexId.getId())
                            .add(Integer.toString(shardId))
                            .buildAsString();
                        blobNameOperator = blobName -> shardPath + blobName;
                    } else {
                        blobNames = randomList(1, 100, ESTestCase::randomUUID);
                        addResult = () -> blobsToDelete.addIndexDeleteResult(indexId, blobNames);
                        final var indexPath = repo.basePath().add("indices").add(indexId.getId()).buildAsString();
                        blobNameOperator = blobName -> indexPath + "meta-" + blobName + ".dat";
                    }

                    safeAwait(l -> repo.threadPool().generic().execute(ActionRunnable.run(l, addResult)));

                    // The entire blob was written to memory, so we expect to see it returned
                    if (blobsToDelete.sizeInBytes() < heapMemory && heapMemory != 0) {
                        for (final var blobToDelete : blobNames) {
                            expectedBlobsToDelete.add(blobNameOperator.apply(blobToDelete));
                        }
                        blobCount += blobNames.size();
                    }
                    // We've overflowed the stream with our latest write, and expect to see a WARN log
                    else {
                        leakedBlobCount += blobNames.size();
                    }
                }

                // Since we're guaranteed to have exceeded capacity, we expect a WARN log
                mockLog.addExpectation(
                    new MockLog.SeenEventExpectation(
                        "skipped cleanup warning",
                        BlobStoreRepository.class.getCanonicalName(),
                        Level.WARN,
                        "*Skipped cleanup of "
                            + leakedBlobCount
                            + " dangling snapshot blobs due to memory constraints "
                            + "on the master node. These blobs will be cleaned up automatically by future snapshot deletions. "
                            + "If you routinely delete large snapshots, consider increasing the master node's heap size to allow "
                            + "for more efficient cleanup."
                    )
                );

                assertEquals(expectedShardGenerations.build(), blobsToDelete.getUpdatedShardGenerations());
                blobsToDelete.getBlobPaths().forEachRemaining(s -> assertTrue(s, expectedBlobsToDelete.remove(s)));
                assertThat(expectedBlobsToDelete, empty());
                assertThat(blobsToDelete.sizeInBytes(), lessThanOrEqualTo(Math.max(ByteSizeUnit.KB.toIntBytes(1), 20 * blobCount)));

                mockLog.assertAllExpectationsMatched();
            }
        }

        // reset original default setting
        client().admin()
            .cluster()
            .prepareUpdateSettings(TEST_REQUEST_TIMEOUT, TEST_REQUEST_TIMEOUT)
            .setPersistentSettings(Settings.builder().putNull(MAX_HEAP_SIZE_FOR_SNAPSHOT_DELETION_SETTING.getKey()).build())
            .get();
    }

    public void testAdjustIndexMetadataIfNeeded() {
        IndexId indexWithReshardingMetadata = new IndexId(randomIndexName(), randomUUID());
        var indexMetadataWithReshardingMetadata = IndexMetadata.builder(indexWithReshardingMetadata.getName())
            .settings(Settings.builder().put(SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfShards(2)
            .numberOfReplicas(0)
            .reshardingMetadata(IndexReshardingMetadata.newSplitByMultiple(1, 2))
            .build();

        IndexId indexWithoutReshardingMetadata = new IndexId(randomIndexName(), randomUUID());
        var indexMetadataWithoutReshardingMetadata = IndexMetadata.builder(indexWithoutReshardingMetadata.getName())
            .settings(Settings.builder().put(SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfShards(2)
            .numberOfReplicas(0)
            .build();

        // An index that is not in the metadata, should not break the logic (e.g. the index was deleted during the snapshot).
        String someIndex = randomIndexName();

        // This how snapshot generations would look like during finalization if the snapshot started after resharding.
        // Actual generation/status doesn't matter for this code so we'll have some mix of them.
        var liveShardGenerationsInPostReshardState = ShardGenerations.builder()
            .put(
                indexWithReshardingMetadata,
                0,
                SnapshotsInProgress.ShardSnapshotStatus.success(
                    "node",
                    new ShardSnapshotResult(new ShardGeneration("gen1"), ByteSizeValue.ofBytes(100), 2)
                )
            )
            .put(indexWithReshardingMetadata, 1, SnapshotsInProgress.ShardSnapshotStatus.MISSING)
            .put(indexWithoutReshardingMetadata, 0, SnapshotsInProgress.ShardSnapshotStatus.MISSING)
            .put(indexWithoutReshardingMetadata, 1, new SnapshotsInProgress.ShardSnapshotStatus("node2", new ShardGeneration("gen1")))
            .put(new IndexId(someIndex, randomUUID()), 0, SnapshotsInProgress.ShardSnapshotStatus.MISSING)
            .build();

        // We should strip resharding metadata from the index that has it.
        // But number of shards doesn't change since the snapshot entry has post-reshard number of shards.
        var adjustedIndexMetadataWithReshardingMetadata1 = BlobStoreRepository.adjustIndexMetadataIfNeeded(
            indexWithReshardingMetadata,
            indexMetadataWithReshardingMetadata,
            liveShardGenerationsInPostReshardState
        );
        assertFalse(adjustedIndexMetadataWithReshardingMetadata1.isEmpty());
        assertNull(adjustedIndexMetadataWithReshardingMetadata1.get().getReshardingMetadata());
        assertEquals(2, adjustedIndexMetadataWithReshardingMetadata1.get().getNumberOfShards());

        var adjustedIndexMetadataWithoutReshardingMetadata1 = BlobStoreRepository.adjustIndexMetadataIfNeeded(
            indexWithoutReshardingMetadata,
            indexMetadataWithoutReshardingMetadata,
            liveShardGenerationsInPostReshardState
        );
        // Unaffected since the number of shard matches and there is no resharding metadata.
        assertTrue(adjustedIndexMetadataWithoutReshardingMetadata1.isEmpty());

        // This how an entry would look like if the snapshot started before resharding.
        // Note how shards with id 1 are not present.
        // That is because (emulated here) a resharding operations from 1 to 2 shards started after
        // this snapshot has started.
        var liveShardGenerationsInPreReshardState = ShardGenerations.builder()
            .put(
                indexWithReshardingMetadata,
                0,
                SnapshotsInProgress.ShardSnapshotStatus.success(
                    "node",
                    new ShardSnapshotResult(new ShardGeneration("gen1"), ByteSizeValue.ofBytes(100), 2)
                )
            )
            .put(indexWithoutReshardingMetadata, 0, SnapshotsInProgress.ShardSnapshotStatus.MISSING)
            .put(new IndexId(someIndex, randomUUID()), 0, SnapshotsInProgress.ShardSnapshotStatus.MISSING)
            .build();

        // We should strip resharding metadata from the index that has it.
        // Number of shards also changes for all indices that have different number of shards in the snapshot entry.
        var adjustedIndexMetadataWithReshardingMetadata2 = BlobStoreRepository.adjustIndexMetadataIfNeeded(
            indexWithReshardingMetadata,
            indexMetadataWithReshardingMetadata,
            liveShardGenerationsInPreReshardState
        );
        assertFalse(adjustedIndexMetadataWithReshardingMetadata2.isEmpty());
        assertNull(adjustedIndexMetadataWithReshardingMetadata2.get().getReshardingMetadata());
        assertEquals(1, adjustedIndexMetadataWithReshardingMetadata2.get().getNumberOfShards());

        var adjustedIndexMetadataWithoutReshardingMetadata2 = BlobStoreRepository.adjustIndexMetadataIfNeeded(
            indexWithoutReshardingMetadata,
            indexMetadataWithoutReshardingMetadata,
            liveShardGenerationsInPreReshardState
        );
        assertFalse(adjustedIndexMetadataWithoutReshardingMetadata2.isEmpty());
        assertEquals(1, adjustedIndexMetadataWithoutReshardingMetadata2.get().getNumberOfShards());
    }

    public void testFinalizeAlreadyFinalizedSnapshotSkipsRepositoryWritesAndValidatesConsistency() throws Exception {
        final BlobStoreRepository repository = setupRepo(
            Settings.builder().put(BlobStoreRepository.MAX_SNAPSHOTS_SETTING.getKey(), 1).build()
        );
        final String repoName = repository.getMetadata().name();
        final ProjectId projectId = repository.getProjectId();
        final IndexId indexId = new IndexId("test-idx", UUIDs.randomBase64UUID());
        final ShardGeneration shardGen = ShardGeneration.newGeneration(random());
        final ShardGenerations shardGenerations = ShardGenerations.builder().put(indexId, 0, shardGen).build();
        final UpdatedShardGenerations updatedShardGenerations = new UpdatedShardGenerations(shardGenerations, ShardGenerations.EMPTY);
        final SnapshotId existingSnapId = new SnapshotId("snap-already", UUIDs.randomBase64UUID());
        final Snapshot existingSnapshot = new Snapshot(projectId, repoName, existingSnapId);

        // Seed RepositoryData with existingSnapId at generation 0 without writing snap-${UUID}.dat or meta-${UUID}.dat
        final RepositoryData initialRepoData = RepositoryData.EMPTY.addSnapshot(
            existingSnapId,
            new RepositoryData.SnapshotDetails(SnapshotState.SUCCESS, IndexVersion.current(), 1L, 2L, ""),
            updatedShardGenerations,
            Map.of(indexId, "meta-id-1"),
            Map.of("meta-id-1", UUIDs.randomBase64UUID())
        );
        writeIndexGen(repository, initialRepoData, RepositoryData.EMPTY_REPO_GEN);
        final RepositoryData persistedRepoData = AbstractSnapshotIntegTestCase.getRepositoryData(repository);
        assertEquals(0L, persistedRepoData.getGenId());

        final IndexMetadata indexMetadata = IndexMetadata.builder(indexId.getName())
            .settings(Settings.builder().put(SETTING_VERSION_CREATED, IndexVersion.current()))
            .numberOfShards(1)
            .numberOfReplicas(0)
            .build();
        final Metadata clusterMetadata = Metadata.builder().put(ProjectMetadata.builder(projectId).put(indexMetadata, false)).build();

        // 1. Re-finalizing the already-present snapshot with matching shard generations must NOT write any repository blobs
        // (neither snap-${UUID}.dat / meta-${UUID}.dat nor a new index-(gen+1) blob) and must invoke onDone.
        final CountDownLatch onDoneLatch = new CountDownLatch(1);
        final SnapshotInfo existingSnapshotInfo = new SnapshotInfo(
            existingSnapshot,
            List.of(indexId.getName()),
            Collections.emptyList(),
            Collections.emptyList(),
            null,
            2L,
            1,
            Collections.emptyList(),
            true,
            Collections.emptyMap(),
            1L,
            Collections.emptyMap()
        );
        final RepositoryData afterReFinalize = safeAwait(
            listener -> repository.threadPool()
                .executor(ThreadPool.Names.SNAPSHOT)
                .execute(
                    () -> repository.finalizeSnapshot(
                        new FinalizeSnapshotContext(
                            false,
                            updatedShardGenerations,
                            persistedRepoData.getGenId(),
                            clusterMetadata,
                            existingSnapshotInfo,
                            IndexVersion.current(),
                            listener,
                            onDoneLatch::countDown
                        )
                    )
                )
        );
        assertTrue(onDoneLatch.await(10, TimeUnit.SECONDS));
        assertEquals(persistedRepoData.getGenId(), afterReFinalize.getGenId());
        assertFalse(
            "snap-${UUID}.dat must not be written when snapshot is already finalized",
            repository.getBlobContainer()
                .blobExists(OperationPurpose.SNAPSHOT_METADATA, SNAPSHOT_PREFIX + existingSnapId.getUUID() + METADATA_BLOB_NAME_SUFFIX)
        );
        assertFalse(
            "meta-${UUID}.dat must not be written when snapshot is already finalized",
            repository.getBlobContainer()
                .blobExists(OperationPurpose.SNAPSHOT_METADATA, METADATA_PREFIX + existingSnapId.getUUID() + METADATA_BLOB_NAME_SUFFIX)
        );
        assertFalse(
            "no new index-N blob must be written when snapshot is already finalized",
            repository.getBlobContainer()
                .blobExists(
                    OperationPurpose.SNAPSHOT_METADATA,
                    BlobStoreRepository.getRepositoryDataBlobName(persistedRepoData.getGenId() + 1)
                )
        );

        // 2. Re-finalizing the already-present snapshot with a mismatched shard generation must fail cleanly without writes.
        final UpdatedShardGenerations mismatchedShardGens = new UpdatedShardGenerations(
            ShardGenerations.builder().put(indexId, 0, ShardGeneration.newGeneration(random())).build(),
            ShardGenerations.EMPTY
        );
        final Exception mismatchFailure = safeAwaitFailure(
            RepositoryData.class,
            listener -> repository.threadPool()
                .executor(ThreadPool.Names.SNAPSHOT)
                .execute(
                    () -> repository.finalizeSnapshot(
                        new FinalizeSnapshotContext(
                            false,
                            mismatchedShardGens,
                            persistedRepoData.getGenId(),
                            clusterMetadata,
                            existingSnapshotInfo,
                            IndexVersion.current(),
                            listener,
                            () -> {}
                        )
                    )
                )
        );
        assertThat(mismatchFailure, instanceOf(SnapshotException.class));
        assertThat(mismatchFailure.getCause(), instanceOf(RepositoryException.class));
        assertThat(mismatchFailure.getCause().getMessage(), containsString("does not match"));

        // 3. Finalizing a snapshot with the same name as an existing snapshot but a different UUID must fail cleanly without writes.
        final SnapshotId collidingSnapId = new SnapshotId(existingSnapId.getName(), UUIDs.randomBase64UUID());
        final SnapshotInfo collidingSnapshotInfo = new SnapshotInfo(
            new Snapshot(projectId, repoName, collidingSnapId),
            List.of(indexId.getName()),
            Collections.emptyList(),
            Collections.emptyList(),
            null,
            3L,
            1,
            Collections.emptyList(),
            true,
            Collections.emptyMap(),
            2L,
            Collections.emptyMap()
        );
        final Exception collisionFailure = safeAwaitFailure(
            RepositoryData.class,
            listener -> repository.threadPool()
                .executor(ThreadPool.Names.SNAPSHOT)
                .execute(
                    () -> repository.finalizeSnapshot(
                        new FinalizeSnapshotContext(
                            false,
                            updatedShardGenerations,
                            persistedRepoData.getGenId(),
                            clusterMetadata,
                            collidingSnapshotInfo,
                            IndexVersion.current(),
                            listener,
                            () -> {}
                        )
                    )
                )
        );
        assertThat(collisionFailure, instanceOf(SnapshotException.class));
        assertThat(collisionFailure.getCause(), instanceOf(RepositoryException.class));
        assertThat(collisionFailure.getCause().getMessage(), containsString("different UUID"));
        assertFalse(
            "colliding snapshot must not write snap-${UUID}.dat",
            repository.getBlobContainer()
                .blobExists(OperationPurpose.SNAPSHOT_METADATA, SNAPSHOT_PREFIX + collidingSnapId.getUUID() + METADATA_BLOB_NAME_SUFFIX)
        );
    }
}
