/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.test;

import org.apache.lucene.analysis.core.KeywordAnalyzer;
import org.apache.lucene.document.Field;
import org.apache.lucene.document.KeywordField;
import org.apache.lucene.document.NumericDocValuesField;
import org.apache.lucene.document.StringField;
import org.apache.lucene.index.DirectoryReader;
import org.apache.lucene.index.IndexCommit;
import org.apache.lucene.index.IndexWriter;
import org.apache.lucene.index.IndexWriterConfig;
import org.apache.lucene.index.NoDeletionPolicy;
import org.apache.lucene.index.NoMergePolicy;
import org.apache.lucene.index.Term;
import org.apache.lucene.index.TieredMergePolicy;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.lucene.util.BytesRef;
import org.elasticsearch.Version;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRequest;
import org.elasticsearch.action.ActionResponse;
import org.elasticsearch.action.ActionType;
import org.elasticsearch.client.internal.node.NodeClient;
import org.elasticsearch.cluster.ClusterName;
import org.elasticsearch.cluster.ClusterState;
import org.elasticsearch.cluster.metadata.IndexMetadata;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.node.DiscoveryNodeRole;
import org.elasticsearch.cluster.node.DiscoveryNodeUtils;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.TestProjectResolvers;
import org.elasticsearch.cluster.routing.IndexShardRoutingTable;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.CheckedBiConsumer;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.BlobStore;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.fs.FsBlobStore;
import org.elasticsearch.common.blobstore.support.FilterBlobContainer;
import org.elasticsearch.common.lucene.Lucene;
import org.elasticsearch.common.settings.ClusterSettings;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.BigArrays;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.CheckedFunction;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.env.Environment;
import org.elasticsearch.env.NodeEnvironment;
import org.elasticsearch.features.FeatureService;
import org.elasticsearch.index.IndexService;
import org.elasticsearch.index.IndexSettings;
import org.elasticsearch.index.engine.Engine;
import org.elasticsearch.index.mapper.IdFieldMapper;
import org.elasticsearch.index.mapper.LuceneDocument;
import org.elasticsearch.index.mapper.MappingLookup;
import org.elasticsearch.index.mapper.ParsedDocument;
import org.elasticsearch.index.mapper.Uid;
import org.elasticsearch.index.seqno.SequenceNumbers;
import org.elasticsearch.index.shard.IndexShard;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.shard.ShardPath;
import org.elasticsearch.index.store.FsDirectoryFactory;
import org.elasticsearch.index.store.Store;
import org.elasticsearch.indices.IndicesService;
import org.elasticsearch.indices.recovery.RecoverySettings;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.fs.FsRepository;
import org.elasticsearch.telemetry.RecordingMeterRegistry;
import org.elasticsearch.telemetry.TelemetryProvider;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.test.ClusterServiceUtils;
import org.elasticsearch.test.DummyShardLock;
import org.elasticsearch.test.ESTestCase;
import org.elasticsearch.test.client.NoOpNodeClient;
import org.elasticsearch.test.transport.MockTransport;
import org.elasticsearch.threadpool.TestThreadPool;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.transport.TransportService;
import org.elasticsearch.xcontent.NamedXContentRegistry;
import org.elasticsearch.xpack.stateless.StatelessFeatures;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.TestUtils;
import org.elasticsearch.xpack.stateless.action.FetchShardCommitsInUseAction;
import org.elasticsearch.xpack.stateless.action.NewCommitNotificationResponse;
import org.elasticsearch.xpack.stateless.action.TransportFetchShardCommitsInUseAction;
import org.elasticsearch.xpack.stateless.action.TransportNewCommitNotificationAction;
import org.elasticsearch.xpack.stateless.cache.DefaultWarmingRatioProviderFactory;
import org.elasticsearch.xpack.stateless.cache.SearchRecoveryTimeoutCalculationService;
import org.elasticsearch.xpack.stateless.cache.SharedBlobCacheWarmingService;
import org.elasticsearch.xpack.stateless.cache.StatelessOnlinePrewarmingService;
import org.elasticsearch.xpack.stateless.cache.StatelessSharedBlobCacheService;
import org.elasticsearch.xpack.stateless.cache.WarmingRatioProvider;
import org.elasticsearch.xpack.stateless.cache.reader.AtomicMutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.cache.reader.CacheBlobReaderService;
import org.elasticsearch.xpack.stateless.cache.reader.MutableObjectStoreUploadTracker;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessClusterConsistencyService;
import org.elasticsearch.xpack.stateless.cluster.coordination.StatelessElectionStrategy;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitCleaner;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.lucene.IndexBlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.IndexDirectory;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;
import org.elasticsearch.xpack.stateless.lucene.StatelessCommitRef;
import org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService;
import org.elasticsearch.xpack.stateless.snapshots.SnapshotsCommitService;
import org.elasticsearch.xpack.stateless.utils.TransferableCloseables;

import java.io.Closeable;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.stream.Stream;

import static com.carrotsearch.randomizedtesting.RandomizedTest.randomBoolean;
import static org.elasticsearch.common.settings.ClusterSettings.BUILT_IN_CLUSTER_SETTINGS;
import static org.elasticsearch.env.Environment.PATH_REPO_SETTING;
import static org.elasticsearch.xpack.stateless.objectstore.ObjectStoreService.BUCKET_SETTING;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/**
 * This is a test harness that sets up a collection of stateless components.
 * Tests can use, or add to, what it provides to set up stateless component unit tests.
 */
public class FakeStatelessNode implements Closeable {
    public final DiscoveryNode node;
    public final Path pathHome;
    public final Path repoPath;
    public final Settings nodeSettings;
    public final ClusterSettings clusterSettings;
    public final Environment environment;
    public final IndexMetadata indexMetadata;
    public final ShardId shardId;
    public final IndexShard indexShard;
    public final IndexSettings indexSettings;
    public final MockTransport transport;
    public final ClusterService clusterService;
    /// Declares the features of the stateless plugin, which the cluster state of [#clusterService] marks the node as supporting
    public final FeatureService featureService;
    public final NodeClient client;
    public final ShardPath indexingShardPath;
    public final IndexDirectory indexingDirectory;
    public final Store indexingStore;
    public final ShardPath searchShardPath;
    public final SearchDirectory searchDirectory;
    public final Store searchStore;
    public final TransportService transportService;
    public final RepositoriesService repoService;
    public final ObjectStoreService objectStoreService;
    public final IndicesService indicesService;
    public final StatelessCommitService commitService;
    public final SnapshotsCommitService snapshotsCommitService;
    public final NodeEnvironment nodeEnvironment;
    public final ThreadPool threadPool;

    public final StatelessElectionStrategy electionStrategy;
    public final StatelessSharedBlobCacheService sharedCacheService;
    public final CacheBlobReaderService cacheBlobReaderService;
    public final SharedBlobCacheWarmingService warmingService;
    public final TelemetryProvider telemetryProvider;
    public final StatelessOnlinePrewarmingService onlinePrewarmingService;
    public final RecordingMeterRegistry meterRegistry;
    private final StatelessCommitCleaner commitCleaner;

    private final Closeable closeables;
    private final long primaryTerm;

    public FakeStatelessNode(
        Function<Settings, Environment> environmentSupplier,
        CheckedFunction<Settings, NodeEnvironment, IOException> nodeEnvironmentSupplier,
        NamedXContentRegistry xContentRegistry
    ) throws IOException {
        this(environmentSupplier, nodeEnvironmentSupplier, xContentRegistry, 1);
    }

    public FakeStatelessNode(
        Function<Settings, Environment> environmentSupplier,
        CheckedFunction<Settings, NodeEnvironment, IOException> nodeEnvironmentSupplier,
        NamedXContentRegistry xContentRegistry,
        long primaryTerm
    ) throws IOException {
        this(environmentSupplier, nodeEnvironmentSupplier, xContentRegistry, primaryTerm, TestProjectResolvers.DEFAULT_PROJECT_ONLY);
    }

    public FakeStatelessNode(
        Function<Settings, Environment> environmentSupplier,
        CheckedFunction<Settings, NodeEnvironment, IOException> nodeEnvironmentSupplier,
        NamedXContentRegistry xContentRegistry,
        long primaryTerm,
        ProjectResolver projectResolver
    ) throws IOException {
        this(environmentSupplier, nodeEnvironmentSupplier, xContentRegistry, primaryTerm, projectResolver, null);
    }

    @SuppressWarnings("this-escape")
    public FakeStatelessNode(
        Function<Settings, Environment> environmentSupplier,
        CheckedFunction<Settings, NodeEnvironment, IOException> nodeEnvironmentSupplier,
        NamedXContentRegistry xContentRegistry,
        long primaryTerm,
        ProjectResolver projectResolver,
        RecordingMeterRegistry meterRegistry
    ) throws IOException {
        this.primaryTerm = primaryTerm;
        DiscoveryNodeUtils.create(
            "node",
            ESTestCase.buildNewFakeTransportAddress(),
            Map.of(),
            Set.copyOf(ESTestCase.randomSubsetOf(DiscoveryNodeRole.roles()))
        );
        node = DiscoveryNodeUtils.create("node", ESTestCase.buildNewFakeTransportAddress(), Version.CURRENT);
        repoPath = LuceneTestCase.createTempDir();
        pathHome = LuceneTestCase.createTempDir().toAbsolutePath();
        nodeSettings = nodeSettings();
        clusterSettings = createClusterSettings(nodeSettings);
        environment = environmentSupplier.apply(nodeSettings);
        telemetryProvider = TelemetryProvider.NOOP;

        indexMetadata = IndexMetadata.builder("index")
            .settings(
                Settings.builder()
                    .put(IndexMetadata.INDEX_NUMBER_OF_SHARDS_SETTING.getKey(), 1)
                    .put(IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING.getKey(), 1)
                    .put(IndexMetadata.SETTING_INDEX_VERSION_CREATED.getKey(), Version.CURRENT)
            )
            .build();
        shardId = new ShardId(indexMetadata.getIndex(), 0);
        indexSettings = new IndexSettings(indexMetadata, nodeSettings);
        Path dataPath = Objects.requireNonNull(environment.dataDirs()[0]);
        indexingShardPath = new ShardPath(
            false,
            dataPath.resolve(shardId.getIndex().getUUID()).resolve("0"),
            dataPath.resolve(shardId.getIndex().getUUID()).resolve("0"),
            shardId
        );
        searchShardPath = new ShardPath(
            false,
            LuceneTestCase.createTempDir().resolve(shardId.getIndex().getUUID()).resolve("0"),
            LuceneTestCase.createTempDir().resolve(shardId.getIndex().getUUID()).resolve("0"),
            shardId
        );

        try (var localCloseables = new TransferableCloseables()) {
            threadPool = createThreadPool(nodeSettings);
            localCloseables.add(() -> TestThreadPool.terminate(threadPool, 10, TimeUnit.SECONDS));
            transport = localCloseables.add(new MockTransport());
            clusterService = localCloseables.add(createClusterService());
            featureService = new FeatureService(List.of(new StatelessFeatures()));
            ClusterServiceUtils.setState(
                clusterService,
                ClusterState.builder(clusterService.state())
                    .putProjectMetadata(ProjectMetadata.builder(ProjectId.DEFAULT).put(indexMetadata, false))
                    .nodeFeatures(Map.of(clusterService.localNode().getId(), featureService.getNodeFeatures().keySet()))
                    .build()
            );
            client = createClient(nodeSettings, threadPool);
            nodeEnvironment = nodeEnvironmentSupplier.apply(nodeSettings);
            localCloseables.add(nodeEnvironment);
            indexShard = mock(IndexShard.class);
            when(indexShard.shardId()).thenReturn(shardId);
            indicesService = createIndicesService();
            sharedCacheService = createCacheService(nodeEnvironment, nodeSettings, threadPool, meterRegistry);
            this.meterRegistry = meterRegistry;
            localCloseables.add(sharedCacheService);
            cacheBlobReaderService = createCacheBlobReaderService(sharedCacheService);

            transportService = transport.createTransportService(
                nodeSettings,
                threadPool,
                TransportService.NOOP_TRANSPORT_INTERCEPTOR,
                ignored -> node,
                null,
                Set.of()
            );

            repoService = createRepositoryService(xContentRegistry);

            transportService.start();
            transportService.acceptIncomingRequests();
            localCloseables.add(transportService::stop);

            objectStoreService = new ObjectStoreService(
                nodeSettings,
                repoService,
                threadPool,
                clusterService,
                projectResolver,
                meterRegistry != null ? meterRegistry : MeterRegistry.NOOP
            );
            if (projectResolver.supportsMultipleProjects()) {
                clusterService.addStateApplier(objectStoreService);
            }
            objectStoreService.start();
            localCloseables.add(objectStoreService);
            electionStrategy = new StatelessElectionStrategy(objectStoreService::getClusterStateBlobContainer, threadPool);
            var consistencyService = new StatelessClusterConsistencyService(clusterService, electionStrategy, threadPool, nodeSettings);
            commitCleaner = createCommitCleaner(consistencyService, threadPool, objectStoreService);
            localCloseables.add(commitCleaner);
            WarmingRatioProvider warmingRatioProvider = new DefaultWarmingRatioProviderFactory(() -> clusterSettings).create(shardId);
            warmingService = createSharedBlobCacheWarmingService(
                sharedCacheService,
                threadPool,
                telemetryProvider,
                clusterSettings,
                warmingRatioProvider,
                new SearchRecoveryTimeoutCalculationService(
                    sharedCacheService,
                    threadPool,
                    clusterSettings,
                    nodeSettings,
                    ByteSizeValue.ZERO,
                    TelemetryProvider.NOOP
                )
            );
            onlinePrewarmingService = new StatelessOnlinePrewarmingService(
                nodeSettings,
                threadPool,
                sharedCacheService,
                telemetryProvider.getMeterRegistry()
            );
            commitService = createCommitService();
            commitService.start();
            commitService.register(
                shardId,
                getPrimaryTerm(),
                () -> false,
                () -> MappingLookup.EMPTY,
                (checkpoint, gcpListener, timeout) -> {
                    gcpListener.accept(Long.MAX_VALUE, null);
                },
                () -> {}
            );
            localCloseables.add(commitService);
            snapshotsCommitService = createSnapshotsCommitService();
            clusterService.addListener(snapshotsCommitService);
            indexingDirectory = localCloseables.add(
                new IndexDirectory(
                    new FsDirectoryFactory().newDirectory(indexSettings, indexingShardPath),
                    new IndexBlobStoreCacheDirectory(sharedCacheService, shardId),
                    commitService::onGenerationalFileDeletion,
                    true
                )
            );
            indexingStore = localCloseables.add(new Store(shardId, indexSettings, indexingDirectory, new DummyShardLock(shardId)));
            indexingDirectory.getBlobStoreCacheDirectory().setBlobContainer(term -> getBlobContainer(objectStoreService, shardId, term));
            searchDirectory = localCloseables.add(
                createSearchDirectory(sharedCacheService, shardId, cacheBlobReaderService, new AtomicMutableObjectStoreUploadTracker())
            );
            searchDirectory.setBlobContainer(term -> getBlobContainer(objectStoreService, shardId, term));
            searchStore = localCloseables.add(new Store(shardId, indexSettings, searchDirectory, new DummyShardLock(shardId)));

            closeables = localCloseables.transfer();
        }
    }

    protected ThreadPool createThreadPool(Settings nodeSettings) {
        return new TestThreadPool("test", nodeSettings, StatelessPlugin.statelessExecutorBuilders(nodeSettings, true));
    }

    protected ClusterSettings createClusterSettings(Settings settings) {
        return new ClusterSettings(
            settings,
            Set.copyOf(Stream.concat(BUILT_IN_CLUSTER_SETTINGS.stream(), additionalClusterSettings().stream()).toList())
        );
    }

    protected List<Setting<?>> additionalClusterSettings() {
        return List.of(
            StatelessCommitService.STATELESS_GENERATIONAL_FILES_COMPACTION_RATIO,
            SharedBlobCacheWarmingService.PREWARMING_RANGE_MINIMIZATION_STEP,
            SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_PREFETCH_COMMITS_ENABLED_SETTING,
            SharedBlobCacheWarmingService.SEARCH_OFFLINE_WARMING_ENABLED_SETTING,
            SharedBlobCacheWarmingService.UPLOAD_PREWARM_MAX_SIZE_SETTING,
            SharedBlobCacheWarmingService.WARM_BYTE_RANGE_THROTTLE_RATIO_SETTING,
            SharedBlobCacheWarmingService.WARM_BYTE_RANGE_PER_FILE_CONCURRENCY_SETTING,
            SharedBlobCacheWarmingService.PREWARM_INDEX_SHARD_FOR_ID_LOOKUPS_SETTING,
            SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_WITH_SHUTDOWN_SETTING,
            SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RELOCATION_SETTING,
            SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_NON_RELOCATION_SETTING,
            SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_TIMEOUT_RESHARD_TARGET_SETTING,
            SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_GRACE_PERIOD_CAP_SETTING,
            SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_SOURCE_SHUTDOWN_SHARE_FACTOR_SETTING,
            SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_CACHE_RATIO_SETTING,
            SharedBlobCacheWarmingService.SEARCH_RECOVERY_WARMING_FILTER_SOURCE_SHARDS_BY_TARGET_SETTING,
            SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ENABLED_SETTING,
            SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TIMEOUT_REEVALUATION_ABORT_THRESHOLD_SETTING,
            SearchRecoveryTimeoutCalculationService.OFFLINE_WARMING_TOTAL_TIMEOUT_CAP_SETTING,
            DefaultWarmingRatioProviderFactory.SEARCH_RECOVERY_WARMING_RATIO_SETTING,
            ObjectStoreService.OBJECT_STORE_SLOW_TRANSLOG_UPLOAD_LOG_THRESHOLD_SETTING,
            StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_OBSOLETE_REGIONS_ENABLED_SETTING,
            StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_OBSOLETE_REGIONS_INDEXING_ENABLED_SETTING,
            StatelessSharedBlobCacheService.STATELESS_CACHE_DEMOTE_CLOSED_SHARD_REGIONS_ENABLED_SETTING,
            StatelessSharedBlobCacheService.STATELESS_CACHE_EVICT_DELETED_INDEX_REGIONS_ENABLED_SETTING
        );
    }

    protected SharedBlobCacheWarmingService createSharedBlobCacheWarmingService(
        StatelessSharedBlobCacheService cacheService,
        ThreadPool threadPool,
        TelemetryProvider telemetryProvider,
        ClusterSettings clusterSettings,
        WarmingRatioProvider warmingRatioProvider,
        SearchRecoveryTimeoutCalculationService searchRecoveryTimeoutCalculationService
    ) {
        return new SharedBlobCacheWarmingService(
            cacheService,
            threadPool,
            telemetryProvider,
            clusterSettings,
            searchRecoveryTimeoutCalculationService
        );
    }

    protected RepositoriesService createRepositoryService(NamedXContentRegistry xContentRegistry) {
        return new RepositoriesService(
            nodeSettings,
            clusterService,
            Map.of(FsRepository.TYPE, (projectId, metadata) -> createFsRepository(xContentRegistry, projectId, metadata)),
            Map.of(),
            threadPool,
            client,
            List.of()
        );
    }

    protected FsRepository createFsRepository(NamedXContentRegistry xContentRegistry, ProjectId projectId, RepositoryMetadata metadata) {
        return new FsRepository(
            projectId,
            metadata,
            environment,
            xContentRegistry,
            clusterService,
            BigArrays.NON_RECYCLING_INSTANCE,
            new RecoverySettings(nodeSettings, clusterSettings)
        ) {
            @Override
            protected BlobStore createBlobStore() throws Exception {
                final String location = REPOSITORIES_LOCATION_SETTING.get(getMetadata().settings());
                final Path locationFile = environment.resolveRepoDir(location);
                return new FsBlobStore(bufferSize, locationFile, isReadOnly()) {
                    @Override
                    public BlobContainer blobContainer(BlobPath path) {
                        return wrapBlobContainer(path, super.blobContainer(path));
                    }
                };
            }
        };
    }

    protected BlobContainer getBlobContainer(ObjectStoreService objectStoreService, ShardId shardId, long term) {
        return objectStoreService.getProjectBlobContainer(shardId, term);
    }

    public StatelessCommitCleaner getCommitCleaner() {
        return commitCleaner;
    }

    protected SearchDirectory createSearchDirectory(
        StatelessSharedBlobCacheService sharedCacheService,
        ShardId shardId,
        CacheBlobReaderService cacheBlobReaderService,
        MutableObjectStoreUploadTracker objectStoreUploadTracker
    ) {
        return new SearchDirectory(
            sharedCacheService,
            cacheBlobReaderService,
            objectStoreUploadTracker,
            shardId,
            randomBoolean(),
            indexSettings.getIndexVersionCreated()
        );
    }

    protected StatelessSharedBlobCacheService createCacheService(
        NodeEnvironment nodeEnvironment,
        Settings settings,
        ThreadPool threadPool,
        MeterRegistry meterRegistry
    ) {
        return TestUtils.newCacheService(nodeEnvironment, settings, threadPool, meterRegistry, clusterService);
    }

    protected CacheBlobReaderService createCacheBlobReaderService(StatelessSharedBlobCacheService cacheService) {
        return new CacheBlobReaderService(
            nodeSettings,
            cacheService,
            client,
            threadPool,
            TestUtils.unmeteredFillCacheMemoryPressure(nodeSettings, threadPool)
        );
    }

    public List<StatelessCommitRef> generateIndexCommits(int commitsNumber) throws IOException {
        return generateIndexCommits(commitsNumber, false, true, generation -> {});
    }

    public List<StatelessCommitRef> generateIndexCommitsWithoutMergeOrDeletion(int commitsNumber) throws IOException {
        return generateIndexCommits(commitsNumber, false, false, generation -> {});
    }

    public List<StatelessCommitRef> generateIndexCommits(int commitsNumber, boolean merge) throws IOException {
        return generateIndexCommits(commitsNumber, merge, true, generation -> {});
    }

    /**
     * Generates {@code commitsNumber} commits where each commit is composed of 1 or more segments whose cumulative files sizes is larger
     * than {@code minSize}.
     */
    public List<StatelessCommitRef> generateIndexCommitsWithMinSegmentSize(int commitsNumber, long minSize) throws IOException {
        List<StatelessCommitRef> commits = new ArrayList<>(commitsNumber);
        Set<String> previousCommit;
        final var indexWriterConfig = new IndexWriterConfig(new KeywordAnalyzer());
        indexWriterConfig.setIndexDeletionPolicy(NoDeletionPolicy.INSTANCE);
        indexWriterConfig.setMergePolicy(NoMergePolicy.INSTANCE);
        indexWriterConfig.setRAMBufferSizeMB(1.0);
        var indexDirectory = IndexDirectory.unwrapDirectory(indexingStore.directory());
        try (var indexWriter = new IndexWriter(indexDirectory, indexWriterConfig)) {
            try (var indexReader = DirectoryReader.open(indexingStore.directory())) {
                previousCommit = new HashSet<>(indexReader.getIndexCommit().getFileNames());
            }
            for (int i = 0; i < commitsNumber; i++) {
                final long initialSizeInBytes = indexDirectory.estimateSizeInBytes();

                while (indexDirectory.estimateSizeInBytes() - initialSizeInBytes < minSize) {
                    // generate a segment with files ~4KiB
                    for (int doc = 0; doc < 1024; doc++) {
                        LuceneDocument document = new LuceneDocument();
                        document.add(new StringField("bytes", new BytesRef(ESTestCase.randomByteArrayOfLength(1)), Field.Store.NO));
                        indexWriter.addDocument(document.getFields());
                    }
                    indexWriter.flush();
                }
                indexWriter.setLiveCommitData(Map.of(SequenceNumbers.MAX_SEQ_NO, Integer.toString(i)).entrySet());
                indexWriter.commit();
                try (var indexReader = DirectoryReader.open(indexingStore.directory())) {
                    IndexCommit indexCommit = indexReader.getIndexCommit();
                    Set<String> commitFiles = new HashSet<>(indexCommit.getFileNames());
                    Set<String> additionalFiles = Sets.difference(commitFiles, previousCommit);
                    previousCommit = commitFiles;

                    StatelessCommitRef statelessCommitRef = new StatelessCommitRef(
                        shardId,
                        new Engine.IndexCommitRef(indexCommit, () -> {}),
                        additionalFiles,
                        primaryTerm,
                        0,
                        0
                    );
                    commits.add(statelessCommitRef);
                }
            }
        }
        return commits;
    }

    public List<StatelessCommitRef> generateIndexCommitsWithoutCompoundFiles(int commitsNumber) throws IOException {
        return generateIndexCommits(commitsNumber, false, DEFAULT_ID_GENERATOR_FOR_DELETES, generation -> {}, false);
    }

    public List<StatelessCommitRef> generateCommitsWithGenerationalFiles(int count) throws IOException {
        var indexWriterConfig = new IndexWriterConfig(new KeywordAnalyzer());
        indexWriterConfig.setIndexDeletionPolicy(NoDeletionPolicy.INSTANCE);
        indexWriterConfig.setUseCompoundFile(false);

        var committedDocumentIds = new ArrayList<String>();

        return generateIndexCommits(count, false, commitIndex -> {
            // We need commited segments to produce generational files.
            if (commitIndex == 0) {
                return null;
            }

            if (committedDocumentIds.isEmpty()) {
                return null;
            }

            int idToDelete = ESTestCase.randomIntBetween(0, committedDocumentIds.size() - 1);
            return committedDocumentIds.remove(idToDelete);
        }, generation -> {}, commitIndex -> {
            String id = ESTestCase.randomAlphaOfLength(10);
            committedDocumentIds.add(id);

            LuceneDocument document = new LuceneDocument();
            document.add(new KeywordField("field0", "term", Field.Store.YES));
            document.add(new StringField(IdFieldMapper.NAME, Uid.encodeId(id), Field.Store.NO));
            return List.of(document);
        }, indexWriterConfig);
    }

    public List<StatelessCommitRef> generateIndexCommits(
        int commitsNumber,
        boolean merge,
        boolean includeDeletions,
        LongConsumer onCommitClosed
    ) throws IOException {
        return generateIndexCommits(commitsNumber, merge, includeDeletions ? DEFAULT_ID_GENERATOR_FOR_DELETES : null, onCommitClosed, true);
    }

    private List<StatelessCommitRef> generateIndexCommits(
        int commitsNumber,
        boolean merge,
        Function<Integer, String> idGeneratorForDeletes,
        LongConsumer onCommitClosed,
        boolean useCompoundFile
    ) throws IOException {
        var indexWriterConfig = new IndexWriterConfig(new KeywordAnalyzer());
        indexWriterConfig.setIndexDeletionPolicy(NoDeletionPolicy.INSTANCE);
        indexWriterConfig.setMergePolicy(new TieredMergePolicy().setSegmentsPerTier(10)); // lucene 10.3 changed default to 8
        indexWriterConfig.setUseCompoundFile(useCompoundFile);
        return generateIndexCommits(commitsNumber, merge, idGeneratorForDeletes, onCommitClosed, (commitNumber) -> {
            LuceneDocument document = new LuceneDocument();
            document.add(new KeywordField("field0", "term", Field.Store.YES));
            return List.of(document);
        }, indexWriterConfig);
    }

    // Returns a randomly generated id.
    // This results in correct tombstone document being created but doesn't actually modify any of the existing documents.
    private static final Function<Integer, String> DEFAULT_ID_GENERATOR_FOR_DELETES = ignored -> ESTestCase.randomAlphaOfLength(10);

    /// Generates a `commitsNumber` commits using provided `indexWriterConfig`.
    /// @param idGeneratorForDeletes function that returns an id of the document that should be deleted based on the commit number.
    ///                              Can return `null` to not apply any deletes and can be `null` itself with the same effect.
    /// @param newDocForCommitFunction function that generates documents to be added to the commit based on the commit number.
    public List<StatelessCommitRef> generateIndexCommits(
        int commitsNumber,
        boolean merge,
        Function<Integer, String> idGeneratorForDeletes,
        LongConsumer onCommitClosed,
        Function<Integer, Iterable<LuceneDocument>> newDocForCommitFunction,
        IndexWriterConfig indexWriterConfig
    ) throws IOException {
        return generateIndexCommits(commitsNumber, (indexWriter, i) -> {
            for (LuceneDocument document : newDocForCommitFunction.apply(i)) {
                indexWriter.addDocument(document.getFields());
            }
            if (idGeneratorForDeletes != null && ESTestCase.randomBoolean()) {
                String deleteId = idGeneratorForDeletes.apply(i);
                if (deleteId != null) {
                    final ParsedDocument tombstone = ParsedDocument.deleteTombstone(indexSettings.seqNoIndexOptions(), deleteId);
                    LuceneDocument delete = tombstone.docs().get(0);
                    NumericDocValuesField field = Lucene.newSoftDeletesField();
                    delete.add(field);
                    indexWriter.softUpdateDocument(
                        new Term(IdFieldMapper.NAME, Uid.encodeId(deleteId)),
                        delete.getFields(),
                        Lucene.newSoftDeletesField()
                    );
                }
            }
            if (merge) {
                indexWriter.forceMerge(1, true);
            }
        }, onCommitClosed, indexWriterConfig);
    }

    /// Generates `count` commits that alternate between adding two documents in a new segment and hard-deleting one of the documents
    /// added by the previous commit. Segments are never merged. A deleting commit therefore adds a live docs generational file of the
    /// previous segment and nothing else, and every later commit references that file without adding it.
    public List<StatelessCommitRef> generateCommitsAlternatingAddsAndDeletes(int count) throws IOException {
        var indexWriterConfig = new IndexWriterConfig(new KeywordAnalyzer());
        indexWriterConfig.setIndexDeletionPolicy(NoDeletionPolicy.INSTANCE);
        indexWriterConfig.setMergePolicy(NoMergePolicy.INSTANCE);
        indexWriterConfig.setUseCompoundFile(false);
        return generateIndexCommits(count, (indexWriter, i) -> {
            if (i % 2 == 0) {
                for (String id : List.of("doc-" + i + "-a", "doc-" + i + "-b")) {
                    LuceneDocument document = new LuceneDocument();
                    document.add(new KeywordField("field0", "term", Field.Store.YES));
                    document.add(new StringField(IdFieldMapper.NAME, Uid.encodeId(id), Field.Store.NO));
                    indexWriter.addDocument(document.getFields());
                }
            } else {
                indexWriter.deleteDocuments(new Term(IdFieldMapper.NAME, Uid.encodeId("doc-" + (i - 1) + "-a")));
            }
        }, generation -> {}, indexWriterConfig);
    }

    /// Generates `commitsNumber` commits using the provided `indexWriterConfig`, applying `prepareCommit` to the index writer before
    /// each commit with the number of the commit.
    private List<StatelessCommitRef> generateIndexCommits(
        int commitsNumber,
        CheckedBiConsumer<IndexWriter, Integer, IOException> prepareCommit,
        LongConsumer onCommitClosed,
        IndexWriterConfig indexWriterConfig
    ) throws IOException {
        List<StatelessCommitRef> commits = new ArrayList<>(commitsNumber);
        IndexCommit previousCommit;
        try (var indexWriter = new IndexWriter(indexingStore.directory(), indexWriterConfig)) {
            try (var indexReader = DirectoryReader.open(indexingStore.directory())) {
                previousCommit = indexReader.getIndexCommit();
            }
            for (int i = 0; i < commitsNumber; i++) {
                prepareCommit.accept(indexWriter, i);
                indexWriter.setLiveCommitData(Map.of(SequenceNumbers.MAX_SEQ_NO, Integer.toString(i)).entrySet());
                indexWriter.commit();
                try (var indexReader = DirectoryReader.open(indexingStore.directory())) {
                    IndexCommit indexCommit = indexReader.getIndexCommit();
                    final Set<String> additionalFiles = Lucene.additionalFileNames(previousCommit, indexCommit);
                    previousCommit = indexCommit;

                    StatelessCommitRef statelessCommitRef = new StatelessCommitRef(
                        shardId,
                        new Engine.IndexCommitRef(indexCommit, () -> onCommitClosed.accept(indexCommit.getGeneration())),
                        additionalFiles,
                        primaryTerm,
                        0,
                        0
                    );
                    commits.add(statelessCommitRef);
                }
            }
        }

        return commits;
    }

    protected Settings nodeSettings() {
        return Settings.builder()
            .put(Environment.PATH_HOME_SETTING.getKey(), pathHome)
            .put(PATH_REPO_SETTING.getKey(), repoPath)
            .put(BUCKET_SETTING.getKey(), repoPath)
            .build();
    }

    /**
     * Lazily yields {@code length} synthetic bytes. The byte values are irrelevant: callers only read to trigger a cache fill, never
     * to assert content.
     */
    public static InputStream syntheticBytes(long length) {
        return new InputStream() {
            private long remaining = length;

            @Override
            public int read() {
                if (remaining == 0) {
                    return -1;
                }
                remaining -= 1;
                return 1;
            }
        };
    }

    /**
     * Wraps {@code inner} in a {@link FilterBlobContainer} that serves {@link #syntheticBytes synthetic bytes} for any ranged
     * {@code readBlob}, so a cache read populates a region without needing real object-store content. Children are not re-wrapped.
     */
    public static FilterBlobContainer syntheticBytesContainer(BlobContainer inner) {
        return new FilterBlobContainer(inner) {
            @Override
            protected BlobContainer wrapChild(BlobContainer child) {
                return child;
            }

            @Override
            public InputStream readBlob(OperationPurpose purpose, String blobName, long position, long length) {
                return syntheticBytes(length);
            }
        };
    }

    protected StatelessCommitCleaner createCommitCleaner(
        StatelessClusterConsistencyService consistencyService,
        ThreadPool threadPool,
        ObjectStoreService objectStoreService
    ) {
        return new StatelessCommitCleaner(consistencyService, threadPool, objectStoreService);
    }

    protected SnapshotsCommitService createSnapshotsCommitService() {
        return new SnapshotsCommitService(
            clusterService,
            indicesService,
            commitService,
            threadPool,
            meterRegistry != null ? meterRegistry : telemetryProvider.getMeterRegistry()
        );
    }

    /// Stubs [IndicesService#indexService]. The mock reports `0` active operations, as an idle shard would. Tests that
    /// want a different behavior should stub [indexShard].
    protected IndicesService createIndicesService() {
        final IndicesService indicesService = TestUtils.mockIndicesService(clusterService);
        final IndexService mockIndexService = mock(IndexService.class);
        when(mockIndexService.getShardOrNull(shardId.id())).thenReturn(indexShard);
        when(mockIndexService.getShard(shardId.id())).thenReturn(indexShard);
        when(indicesService.indexService(indexMetadata.getIndex())).thenReturn(mockIndexService);
        return indicesService;
    }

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
        );
    }

    protected Optional<IndexShardRoutingTable> getShardRoutingTable(ShardId shardId) {
        IndexShardRoutingTable routingTable = mock(IndexShardRoutingTable.class);
        when(routingTable.shardId()).thenReturn(shardId);
        return Optional.of(routingTable);
    }

    protected ClusterService createClusterService() {
        // TODO: stateless enabled should be part of nodeSettings
        final Settings settings = Settings.builder().put(nodeSettings).put(StatelessPlugin.STATELESS_ENABLED.getKey(), true).build();
        return ClusterServiceUtils.createClusterService(threadPool, DiscoveryNodeUtils.create("node", "node"), settings, clusterSettings);
    }

    protected NodeClient createClient(Settings nodeSettings, ThreadPool threadPool) {
        return new NoOpNodeClient(threadPool) {
            @SuppressWarnings("unchecked")
            public <Request extends ActionRequest, Response extends ActionResponse> void doExecute(
                ActionType<Response> action,
                Request request,
                ActionListener<Response> listener
            ) {
                assert action == TransportNewCommitNotificationAction.TYPE || action == TransportFetchShardCommitsInUseAction.TYPE;
                if (action == TransportNewCommitNotificationAction.TYPE) {
                    ((ActionListener<NewCommitNotificationResponse>) listener).onResponse(new NewCommitNotificationResponse(Set.of()));
                } else if (action == TransportFetchShardCommitsInUseAction.TYPE) {
                    ((ActionListener<FetchShardCommitsInUseAction.Response>) listener).onResponse(
                        new FetchShardCommitsInUseAction.Response(new ClusterName("fake-cluster-name"), List.of(), List.of())
                    );
                } else {
                    assert false : "Unexpected request type: " + action;
                }
            }
        };
    }

    protected long getPrimaryTerm() {
        return primaryTerm;
    }

    public BlobContainer wrapBlobContainer(BlobPath path, BlobContainer innerContainer) {
        return innerContainer;
    }

    public BlobContainer getShardContainer() {
        return objectStoreService.getProjectBlobContainer(shardId, primaryTerm);
    }

    @Override
    public void close() throws IOException {
        IOUtils.close(closeables);
    }
}
