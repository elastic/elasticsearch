/*
 * Copyright Elasticsearch B.V. and/or licensed to Elasticsearch B.V. under one
 * or more contributor license agreements. Licensed under the Elastic License
 * 2.0; you may not use this file except in compliance with the Elastic License
 * 2.0.
 */

package org.elasticsearch.xpack.stateless.objectstore;

import org.apache.lucene.index.IndexFileNames;
import org.apache.lucene.store.Directory;
import org.apache.lucene.store.IOContext;
import org.elasticsearch.action.ActionListener;
import org.elasticsearch.action.ActionRunnable;
import org.elasticsearch.action.support.RefCountingListener;
import org.elasticsearch.action.support.SubscribableListener;
import org.elasticsearch.blobcache.BlobCacheUtils;
import org.elasticsearch.cluster.ClusterChangedEvent;
import org.elasticsearch.cluster.ClusterStateApplier;
import org.elasticsearch.cluster.metadata.ProjectId;
import org.elasticsearch.cluster.metadata.ProjectMetadata;
import org.elasticsearch.cluster.metadata.RepositoryMetadata;
import org.elasticsearch.cluster.node.DiscoveryNode;
import org.elasticsearch.cluster.project.ProjectResolver;
import org.elasticsearch.cluster.project.ProjectStateRegistry;
import org.elasticsearch.cluster.service.ClusterService;
import org.elasticsearch.common.blobstore.BlobContainer;
import org.elasticsearch.common.blobstore.BlobPath;
import org.elasticsearch.common.blobstore.BlobStore;
import org.elasticsearch.common.blobstore.ConcurrentMultipartHelper;
import org.elasticsearch.common.blobstore.OperationPurpose;
import org.elasticsearch.common.blobstore.support.BlobMetadata;
import org.elasticsearch.common.bytes.BytesReference;
import org.elasticsearch.common.component.AbstractLifecycleComponent;
import org.elasticsearch.common.component.Lifecycle;
import org.elasticsearch.common.io.stream.InputStreamStreamInput;
import org.elasticsearch.common.lucene.store.InputStreamIndexInput;
import org.elasticsearch.common.settings.Setting;
import org.elasticsearch.common.settings.Settings;
import org.elasticsearch.common.unit.ByteSizeUnit;
import org.elasticsearch.common.unit.ByteSizeValue;
import org.elasticsearch.common.util.concurrent.AbstractRunnable;
import org.elasticsearch.common.util.concurrent.ConcurrentCollections;
import org.elasticsearch.common.util.concurrent.EsRejectedExecutionException;
import org.elasticsearch.common.util.concurrent.InstrumentedThrottledTaskRunner;
import org.elasticsearch.common.util.concurrent.ThrottledTaskRunner;
import org.elasticsearch.common.util.set.Sets;
import org.elasticsearch.core.Assertions;
import org.elasticsearch.core.FixForMultiProject;
import org.elasticsearch.core.IOUtils;
import org.elasticsearch.core.Nullable;
import org.elasticsearch.core.PathUtils;
import org.elasticsearch.core.Releasable;
import org.elasticsearch.core.Releasables;
import org.elasticsearch.core.SuppressForbidden;
import org.elasticsearch.core.TimeValue;
import org.elasticsearch.core.Tuple;
import org.elasticsearch.index.Index;
import org.elasticsearch.index.shard.ShardId;
import org.elasticsearch.index.store.LuceneFilesExtensions;
import org.elasticsearch.logging.Level;
import org.elasticsearch.logging.LogManager;
import org.elasticsearch.logging.Logger;
import org.elasticsearch.repositories.RepositoriesService;
import org.elasticsearch.repositories.Repository;
import org.elasticsearch.repositories.RepositoryException;
import org.elasticsearch.repositories.RepositoryStats;
import org.elasticsearch.repositories.blobstore.BlobStoreRepository;
import org.elasticsearch.tasks.CancellableTask;
import org.elasticsearch.telemetry.metric.LongHistogram;
import org.elasticsearch.telemetry.metric.MeterRegistry;
import org.elasticsearch.threadpool.ThreadPool;
import org.elasticsearch.xpack.stateless.StatelessPlugin;
import org.elasticsearch.xpack.stateless.StatelessThreadPools;
import org.elasticsearch.xpack.stateless.commits.BatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.BccBlob;
import org.elasticsearch.xpack.stateless.commits.BccUploadMetrics;
import org.elasticsearch.xpack.stateless.commits.BlobFileRanges;
import org.elasticsearch.xpack.stateless.commits.BlobLocation;
import org.elasticsearch.xpack.stateless.commits.BlobUploadSource;
import org.elasticsearch.xpack.stateless.commits.MergeBlob;
import org.elasticsearch.xpack.stateless.commits.StaleCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.StatelessCommitService;
import org.elasticsearch.xpack.stateless.commits.StatelessCompoundCommit;
import org.elasticsearch.xpack.stateless.commits.VirtualBatchedCompoundCommit;
import org.elasticsearch.xpack.stateless.engine.PrimaryTermAndGeneration;
import org.elasticsearch.xpack.stateless.lucene.BlobStoreCacheDirectory;
import org.elasticsearch.xpack.stateless.lucene.SearchDirectory;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.file.NoSuchFileException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.NavigableMap;
import java.util.Objects;
import java.util.Set;
import java.util.TreeMap;
import java.util.WeakHashMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ConcurrentSkipListMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.ObjLongConsumer;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.elasticsearch.core.Strings.format;
import static org.elasticsearch.xpack.stateless.commits.BccBlob.parseGenerationFromBlobName;
import static org.elasticsearch.xpack.stateless.commits.BccBlob.startsWithBlobPrefix;
import static org.elasticsearch.xpack.stateless.commits.BlobFileRanges.computeBlobFileRanges;

public class ObjectStoreService extends AbstractLifecycleComponent implements ClusterStateApplier {

    private static final Logger logger = LogManager.getLogger(ObjectStoreService.class);
    private static final Logger SHARD_FILES_DELETES_LOGGER = LogManager.getLogger(
        ObjectStoreService.class.getCanonicalName() + ".shard_files_deletes"
    );

    /**
     * This setting refers to the destination of the blobs in the object store.
     * Depending on the underlying object store type, it may be a bucket (for S3 or GCP), a location (for FS), or a container (for Azure).
     */
    public static final Setting<String> BUCKET_SETTING = Setting.simpleString(
        "stateless.object_store.bucket",
        Setting.Property.NodeScope,
        Setting.Property.ProjectScope
    );

    public static final Setting<String> CLIENT_SETTING = Setting.simpleString(
        "stateless.object_store.client",
        Setting.Property.NodeScope,
        Setting.Property.ProjectScope
    );

    public static final Setting<String> BASE_PATH_SETTING = Setting.simpleString(
        "stateless.object_store.base_path",
        Setting.Property.NodeScope,
        Setting.Property.ProjectScope
    );
    public static final int DELETE_BATCH_SIZE = 100;

    public enum ObjectStoreType {
        FS("location") {
            @Override
            @SuppressForbidden(reason = "creates path to external blobstore")
            public Settings createRepositorySettings(
                String bucket,
                String client,
                String basePath,
                @Nullable ByteSizeValue multiPartThreshold
            ) {
                return Settings.builder().put("location", basePath != null ? PathUtils.get(bucket, basePath).toString() : bucket).build();
            }
        },
        MOCK("location") {
            @Override
            public Settings createRepositorySettings(
                String bucket,
                String client,
                String basePath,
                @Nullable ByteSizeValue multiPartThreshold
            ) {
                return FS.createRepositorySettings(bucket, client, basePath, multiPartThreshold);
            }
        },
        S3("bucket") {
            @Override
            public Settings createRepositorySettings(
                String bucket,
                String client,
                String basePath,
                @Nullable ByteSizeValue multiPartThreshold
            ) {
                Settings.Builder builder = Settings.builder()
                    .put(super.createRepositorySettings(bucket, client, basePath, multiPartThreshold))
                    .put("add_purpose_custom_query_parameter", "true");
                if (multiPartThreshold != null) {
                    builder.put(S3_MULTIPART_THRESHOLD_SETTING_KEY, multiPartThreshold.getStringRep());
                }
                return builder.build();
            }
        },
        GCS("bucket") {
            @Override
            public Settings createRepositorySettings(
                String bucket,
                String client,
                String basePath,
                @Nullable ByteSizeValue multiPartThreshold
            ) {
                Settings.Builder builder = Settings.builder()
                    .put(super.createRepositorySettings(bucket, client, basePath, multiPartThreshold));
                if (multiPartThreshold != null) {
                    builder.put(GCS_MULTIPART_THRESHOLD_SETTING_KEY, multiPartThreshold.getStringRep());
                }
                return builder.build();
            }
        },
        AZURE("container") {
            @Override
            public Settings createRepositorySettings(
                String bucket,
                String client,
                String basePath,
                @Nullable ByteSizeValue multiPartThreshold
            ) {
                Settings.Builder builder = Settings.builder()
                    .put(super.createRepositorySettings(bucket, client, basePath, multiPartThreshold));
                if (multiPartThreshold != null) {
                    // Azure has both the part size and threshold settings so we update both of them.
                    // This has the same effect as other repositories.
                    builder.put(AZURE_MULTIPART_THRESHOLD_SETTING_KEY, multiPartThreshold);
                    // Azure part size has a maximum value of 100 MB which is substantially different
                    // from other cloud providers.
                    // We don't want to hard fail and prevent nodes from starting if it is set to > 100 MB.
                    // Instead, we will clamp it to 100 MB.
                    if (multiPartThreshold.getMb() > 100) {
                        logger.warn("Clamping Azure multipart upload part size to 100 MB instead of requested " + multiPartThreshold);
                        builder.put(AZURE_MULTIPART_PART_SIZE_SETTING_KEY, ByteSizeValue.ofMb(100));
                    } else {
                        builder.put(AZURE_MULTIPART_PART_SIZE_SETTING_KEY, multiPartThreshold);
                    }
                }
                return builder.build();
            }
        };

        private final String bucketSettingName;

        ObjectStoreType(String bucketSettingName) {
            this.bucketSettingName = bucketSettingName;
        }

        public Settings createRepositorySettings(
            String bucket,
            String client,
            String basePath,
            @Nullable ByteSizeValue multiPartThreshold
        ) {
            Settings.Builder builder = Settings.builder();
            builder.put(bucketSettingName, bucket);
            builder.put("client", client);
            if (basePath != null) {
                builder.put("base_path", basePath);
            }
            return builder.build();
        }

        public boolean needsClient() {
            return this != FS && this != MOCK;
        }

        @Override
        public String toString() {
            return name().toLowerCase(Locale.ROOT);
        }
    }

    public record IndexingShardState(
        BatchedCompoundCommit latestCommit,
        Set<BccBlob> otherBlobs,
        Map<String, BlobFileRanges> blobFileRanges
    ) {
        public static IndexingShardState EMPTY = new IndexingShardState(null, Set.of(), Map.of());

        /** Reconstructs a hollow commit's file locations from its metadata, without reading referenced blobs. */
        public static IndexingShardState forHollowCommit(BatchedCompoundCommit latestBcc, Set<BccBlob> otherBlobs) {
            // We re-calculate the blob locations of all commit's files, by replacing the referenced blob location for
            // replicated .si files in the CC's extra content with their extra content blob location instead.
            // We do not calculate blob file ranges for internal files using replicated headers/footers, since we do not
            // expect replicated content to exist (all hollow files should be in first region typically), and we do not
            // expect reading of any other files than .si files.
            final var hollowCC = latestBcc.lastCompoundCommit();
            assert hollowCC.hollow();
            assert hollowCC.extraContent()
                .keySet()
                .stream()
                .allMatch(filename -> Objects.equals(IndexFileNames.getExtension(filename), LuceneFilesExtensions.SI.getExtension()))
                : "currently only segment info ."
                    + LuceneFilesExtensions.SI.getExtension()
                    + " files are expected to be in extra content files, and found "
                    + hollowCC.extraContent().keySet();
            // When combining the replicated files with the commit files, the replicated .si files should override the
            // referenced .si files in commit files, so that only the replicated .si files' locations stay.
            final Map<String, BlobFileRanges> hollowCommitBlobFileRanges = Stream.concat(
                hollowCC.commitFiles().entrySet().stream(),
                hollowCC.extraContent().entrySet().stream()
            ).collect(Collectors.toUnmodifiableMap(Map.Entry::getKey, e -> new BlobFileRanges(e.getValue()), (v1, v2) -> v2));
            return new IndexingShardState(latestBcc, otherBlobs, hollowCommitBlobFileRanges);
        }
    }

    public static final Setting<ObjectStoreType> TYPE_SETTING = Setting.enumSetting(
        ObjectStoreType.class,
        "stateless.object_store.type",
        ObjectStoreType.FS,
        new Setting.Validator<>() {
            @Override
            public void validate(ObjectStoreType value) {}

            @Override
            public void validate(final ObjectStoreType value, final Map<Setting<?>, Object> settings, boolean isPresent) {
                final String bucket = (String) settings.get(BUCKET_SETTING);
                final String client = (String) settings.get(CLIENT_SETTING);
                if (bucket.isEmpty()) {
                    throw new IllegalArgumentException(
                        "setting " + BUCKET_SETTING.getKey() + " must be set for an object store of type " + value
                    );
                }
                if (value.needsClient() && client.isEmpty()) {
                    throw new IllegalArgumentException(
                        "setting " + CLIENT_SETTING.getKey() + " must be set for an object store of type " + value
                    );
                }
            }

            @Override
            public Iterator<Setting<?>> settings() {
                return List.<Setting<?>>of(BUCKET_SETTING, CLIENT_SETTING).iterator();
            }
        },
        Setting.Property.NodeScope,
        Setting.Property.ProjectScope
    );

    public static final Setting<TimeValue> OBJECT_STORE_FILE_DELETION_DELAY = Setting.timeSetting(
        "stateless.object_store.file_deletion_delay",
        TimeValue.ZERO,
        TimeValue.ZERO,
        Setting.Property.NodeScope
    );

    public static final Setting<TimeValue> OBJECT_STORE_SHUTDOWN_TIMEOUT = Setting.timeSetting(
        "stateless.object_store.shutdown_timeout",
        TimeValue.timeValueSeconds(10L),
        TimeValue.ZERO,
        Setting.Property.NodeScope
    );

    /**
     * Allow to use concurrent multipart uploads when uploading large batched compound commits, if the object store supports it.
     */
    public static final Setting<Boolean> OBJECT_STORE_CONCURRENT_MULTIPART_UPLOADS = Setting.boolSetting(
        "stateless.object_store.concurrent_multipart_uploads",
        true,
        Setting.Property.NodeScope
    );
    public static final Setting<Boolean> CACHE_SEARCH_RECOVERY_BCC_ENABLED_SETTING = Setting.boolSetting(
        "stateless.search.cache_recovery_bcc.enabled",
        true,
        Setting.Property.NodeScope
    );

    /**
     * Translog uploads that exceed this threshold are logged at WARN instead of DEBUG level.
     */
    public static final Setting<TimeValue> OBJECT_STORE_SLOW_TRANSLOG_UPLOAD_LOG_THRESHOLD_SETTING = Setting.timeSetting(
        "stateless.object_store.slow_translog_upload_log_threshold",
        TimeValue.timeValueMillis(20_000),
        TimeValue.ZERO,
        Setting.Property.NodeScope
    );

    public static final String TRANSLOG_UPLOAD_DURATION_HISTOGRAM = "es.stateless.translog.upload.duration.histogram";
    public static final String BCC_MULTIPART_UPLOAD_PART_START_LATENCY_HISTOGRAM =
        "es.stateless.bcc_multipart_upload.part_start.latency.histogram";
    public static final String BCC_UPLOAD_PART_DURATION_HISTOGRAM = "es.stateless.bcc_upload.part_duration.histogram";
    public static final String TRANSLOG_UPLOAD_SIZE_HISTOGRAM = "es.stateless.translog.upload.size.histogram";

    /**
     * Multipart upload threshold for the stateless object store. When set, this value is injected into the native multipart threshold
     * setting for the configured backend ({@code buffer_size} for S3, {@code multipart_upload_chunk_size} for GCS,
     * {@code max_single_part_upload_size} for Azure). Blobs smaller than this threshold use a single-part PUT; larger blobs use
     * multipart. The minimum is 5 MB, matching the smallest valid part size across all supported object store backends.
     * When unset, each backend uses its own default.
     */
    public static final Setting<ByteSizeValue> OBJECT_STORE_MULTIPART_THRESHOLD = Setting.byteSizeSetting(
        "stateless.object_store.multipart_threshold",
        ByteSizeValue.of(5, ByteSizeUnit.MB),
        ByteSizeValue.of(5, ByteSizeUnit.MB),
        ByteSizeValue.of(5, ByteSizeUnit.GB),
        Setting.Property.NodeScope
    );

    // Repository modules are testImplementation-only dependencies; these duplicate the per-backend setting keys
    // so ObjectStoreType can inject the threshold without a compile-time dependency on those modules.
    static final String S3_MULTIPART_THRESHOLD_SETTING_KEY = "buffer_size";
    static final String GCS_MULTIPART_THRESHOLD_SETTING_KEY = "multipart_upload_chunk_size";
    static final String AZURE_MULTIPART_THRESHOLD_SETTING_KEY = "max_single_part_upload_size";
    static final String AZURE_MULTIPART_PART_SIZE_SETTING_KEY = "multipart_upload_part_size";
    static final String AZURE_CLIENT_SETTING_PREFIX = "azure.client";
    static final String S3_CLIENT_SETTING_PREFIX = "s3.client";
    static final String MAX_CONNECTIONS_SETTING_KEY = "max_connections";

    private static final int UPLOAD_PERMITS = Integer.MAX_VALUE;

    private final Settings settings;
    private final RepositoriesService repositoriesService;
    private final ThreadPool threadPool;
    private final ThrottledTaskRunner uploadTranslogTaskRunner;
    private final InstrumentedThrottledTaskRunner<ActionListener<Releasable>> uploadTaskRunner;
    private final Map<Directory, PrimaryTermAndGeneration> lastEnqueuedCommitUploads = Assertions.ENABLED
        ? Collections.synchronizedMap(new WeakHashMap<>())
        : null;
    private final ConcurrentLinkedQueue<String> translogBlobsToDelete = new ConcurrentLinkedQueue<>();
    private final ConcurrentLinkedQueue<StaleCompoundCommit> commitBlobsToDelete = new ConcurrentLinkedQueue<>();
    private final Map<ShardId, Set<StaleCompoundCommit>> commitBlobsDeletionsInProgress = ConcurrentCollections.newConcurrentMap();
    private final Semaphore translogDeleteSchedulePermit = new Semaphore(1);
    private final Semaphore shardFileDeleteSchedulePermit = new Semaphore(1);
    private final Semaphore permits;

    private BlobStoreRepository objectStore;
    private Map<ProjectId, BlobStoreRepository> projectObjectStores;
    @Nullable // if multi-project is disabled
    private final Map<ProjectId, RepositoryException> projectObjectStoreExceptions;

    private final ClusterService clusterService;
    private final ProjectResolver projectResolver;

    private final boolean concurrentMultipartUploads;
    private final boolean cacheSearchRecoveryBcc;

    private final long slowTranslogUploadLogThresholdMillis;

    private final LongHistogram translogUploadDurationHistogram;
    private final LongHistogram translogUploadSizeHistogram;
    private final LongHistogram bccMultipartUploadPartStartLatencyHistogram;
    private final LongHistogram bccMultipartUploadPartDurationHistogram;
    private final LongHistogram bccObjectStoreUploadDurationHistogram;

    public ObjectStoreService(
        Settings settings,
        RepositoriesService repositoriesService,
        ThreadPool threadPool,
        ClusterService clusterService,
        ProjectResolver projectResolver,
        MeterRegistry meterRegistry
    ) {
        this.settings = settings;
        this.repositoriesService = repositoriesService;
        this.threadPool = threadPool;
        this.clusterService = clusterService;
        this.uploadTranslogTaskRunner = new ThrottledTaskRunner(
            getClass().getSimpleName() + "#upload-translog-file-task-runner",
            threadPool.info(StatelessThreadPools.TRANSLOG_THREAD_POOL).getMax(),
            threadPool.executor(StatelessThreadPools.TRANSLOG_THREAD_POOL)
        );
        this.uploadTaskRunner = new InstrumentedThrottledTaskRunner<>(
            "upload_task_runner",
            threadPool.info(StatelessThreadPools.SHARD_WRITE_THREAD_POOL).getMax(),
            threadPool.executor(StatelessThreadPools.SHARD_WRITE_THREAD_POOL),
            meterRegistry,
            threadPool::relativeTimeInNanos
        );
        this.projectResolver = projectResolver;
        if (projectResolver.supportsMultipleProjects()) {
            projectObjectStoreExceptions = new ConcurrentHashMap<>();
        } else {
            projectObjectStoreExceptions = null;
        }
        this.permits = new Semaphore(0);
        this.concurrentMultipartUploads = OBJECT_STORE_CONCURRENT_MULTIPART_UPLOADS.get(settings);
        this.cacheSearchRecoveryBcc = CACHE_SEARCH_RECOVERY_BCC_ENABLED_SETTING.get(settings);
        this.slowTranslogUploadLogThresholdMillis = OBJECT_STORE_SLOW_TRANSLOG_UPLOAD_LOG_THRESHOLD_SETTING.get(settings).getMillis();

        // see `TranslogReplicator.TRANSLOG_UPLOAD_TOTAL_DURATION_HISTOGRAM` metric that captures the total duration including
        // potential translog-upload retries
        this.translogUploadDurationHistogram = meterRegistry.registerLongHistogram(
            TRANSLOG_UPLOAD_DURATION_HISTOGRAM,
            "time for the translog file to be uploaded (only for a successful upload)",
            "milliseconds",
            UploadDurationBuckets.BOUNDARIES_IN_MILLIS
        );
        this.translogUploadSizeHistogram = meterRegistry.registerLongHistogram(
            TRANSLOG_UPLOAD_SIZE_HISTOGRAM,
            // in kilobytes so that the default bucket boundaries can go up to ~128 MB (see HistogramBuckets.APM_DEFAULT_LONGS)
            "size in kilobytes of a the translog uploaded to the object store",
            "kilobytes"
        );
        this.bccMultipartUploadPartStartLatencyHistogram = meterRegistry.registerLongHistogram(
            BCC_MULTIPART_UPLOAD_PART_START_LATENCY_HISTOGRAM,
            "time from the start of a concurrent multipart upload of a BCC until the repository client requests the data of each part",
            "milliseconds"
        );
        this.bccMultipartUploadPartDurationHistogram = meterRegistry.registerLongHistogram(
            BCC_UPLOAD_PART_DURATION_HISTOGRAM,
            "time from when the repository client requests the data of a part of a BCC upload until it closes the stream of that "
                + "part (an upload done in a single request counts as one part), recorded once per stream opened",
            "milliseconds",
            UploadDurationBuckets.BOUNDARIES_IN_MILLIS
        );
        this.bccObjectStoreUploadDurationHistogram = meterRegistry.registerLongHistogram(
            BccUploadMetrics.BCC_OBJECT_STORE_UPLOAD_DURATION_HISTOGRAM_METRIC,
            "time spent writing a batched compound commit to the object store in one upload attempt, broken down by the ["
                + BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY
                + "] size bucket and by whether the attempt succeeded",
            "milliseconds",
            UploadDurationBuckets.BOUNDARIES_IN_MILLIS
        );
    }

    /// Returns a set of settings that are needed to configure connection pools of object store client used.
    /// Note this assumes that `stateless.object_store.type` and `stateless.object_store.client` is available.
    public static Settings connectionPoolSettings(Settings settings, StatelessThreadPools.ThreadPoolConfig threadPoolConfig) {
        ObjectStoreType type = TYPE_SETTING.get(settings);
        if (type != ObjectStoreType.S3 && type != ObjectStoreType.AZURE) {
            return Settings.EMPTY;
        }

        String client = CLIENT_SETTING.get(settings);

        // Add a 10% buffer to account for possible miscalculations.
        // This is translated into the maximum size of a connection pool, and we will only use as much as we need.
        // We only bump the ceiling.
        int objectStoreAccessConcurrency = threadPoolConfig.expectedBlobStoreConcurrency() + threadPoolConfig.expectedBlobStoreConcurrency()
            / 10;
        assert objectStoreAccessConcurrency > 0 : "Object store access concurrency can't be negative";

        logger.info("Setting max_connections for blob store client based on calculated concurrency of " + objectStoreAccessConcurrency);

        if (type == ObjectStoreType.S3) {
            return Settings.builder()
                .put(S3_CLIENT_SETTING_PREFIX + "." + client + "." + MAX_CONNECTIONS_SETTING_KEY, objectStoreAccessConcurrency)
                .build();
        } else {
            return Settings.builder()
                .put(AZURE_CLIENT_SETTING_PREFIX + "." + client + "." + MAX_CONNECTIONS_SETTING_KEY, objectStoreAccessConcurrency)
                .build();
        }
    }

    @Override
    public void applyClusterState(ClusterChangedEvent event) {
        assert projectResolver.supportsMultipleProjects();
        assert projectObjectStoreExceptions != null;
        for (var projectId : event.projectDelta().added()) {
            final var projectSettings = ProjectStateRegistry.getProjectSettings(projectId, event.state());
            try {
                final RepositoryMetadata repositoryMetadata = getRepositoryMetadata(projectSettings);
                final var repository = repositoriesService.createRepository(projectId, repositoryMetadata);
                assert repository instanceof BlobStoreRepository;
                final var projectObjectStore = (BlobStoreRepository) repository;
                final var previous = projectObjectStores.put(projectId, projectObjectStore);
                assert previous == null : "project [" + projectId + "] already has an object store";
                projectObjectStore.start();
                logger.info(
                    "object store started for project [" + projectId + "], type [{}], bucket [{}], base path [{}], client [{}]",
                    TYPE_SETTING.get(projectSettings),
                    BUCKET_SETTING.get(projectSettings),
                    projectObjectStore.basePath().buildAsString(),
                    CLIENT_SETTING.get(projectSettings)
                );
            } catch (Exception e) {
                final String message = "failed to create object store for project [" + projectId + "]";
                logger.warn(message, e);
                if (e instanceof RepositoryException repositoryException) {
                    projectObjectStoreExceptions.put(projectId, repositoryException);
                } else {
                    projectObjectStoreExceptions.put(projectId, new RepositoryException(StatelessPlugin.NAME, message, e));
                }
            }
        }

        for (var projectId : event.projectDelta().removed()) {
            final var projectObjectStore = projectObjectStores.remove(projectId);
            if (projectObjectStore == null) {
                final var repositoryException = projectObjectStoreExceptions.remove(projectId);
                assert repositoryException != null
                    : "attempt to remove the object store for project [" + projectId + "] that is never created";
                logger.info("object store exception removed for project [{}]", projectId);
            } else {
                projectObjectStore.close();
                logger.info("object store closed for project [{}]", projectId);
            }
        }

        // TODO: For the time being, deliberately ignore updated projects since object store settings are static and not updatable
    }

    // package private for tests
    /**
     * Get the cluster level object store
     */
    BlobStoreRepository getClusterObjectStore() {
        if (objectStore == null) {
            throw new IllegalStateException("Blob store is null");
        }
        if (objectStore.lifecycleState() != Lifecycle.State.STARTED) {
            throw new IllegalStateException("Blob store is not started");
        }
        return objectStore;
    }

    // package private for tests
    BlobStoreRepository getProjectObjectStore(ProjectId projectId) {
        if (projectObjectStores == null) {
            throw new RepositoryException(StatelessPlugin.NAME, "project object stores not initialized");
        }
        final var projectObjectStore = projectObjectStores.get(projectId);
        if (projectObjectStore != null) {
            if (projectObjectStore.lifecycleState() != Lifecycle.State.STARTED) {
                throw new RepositoryException(StatelessPlugin.NAME, "project [{}] object store not started", projectId);
            }
            return projectObjectStore;
        }
        assert projectResolver.supportsMultipleProjects();
        assert projectObjectStoreExceptions != null;
        final var repoException = projectObjectStoreExceptions.get(projectId);
        if (repoException != null) {
            throw repoException;
        } else {
            throw new RepositoryException(StatelessPlugin.NAME, "project [{}] object store not found", projectId);
        }
    }

    private BlobStoreRepository getProjectObjectStore(ShardId shardId) {
        return getProjectObjectStore(resolveProjectId(shardId.getIndex()));
    }

    // package private for tests
    Map<ProjectId, BlobStoreRepository> getProjectObjectStores() {
        return projectObjectStores;
    }

    // package private for tests
    @Nullable
    Map<ProjectId, RepositoryException> getProjectObjectStoreExceptions() {
        return projectObjectStoreExceptions;
    }

    public BlobContainer getProjectRootContainer(ProjectId projectId) {
        final var projectObjectStore = getProjectObjectStore(projectId);
        return projectObjectStore.blobStore().blobContainer(projectObjectStore.basePath());
    }

    public BlobPath shardBasePath(ShardId shardId) {
        return shardBasePath(getProjectObjectStore(shardId), shardId);
    }

    public BlobPath shardBasePath(ProjectId projectId, ShardId shardId) {
        assert assertProjectIdAndShardIdConsistency(projectId, shardId);
        return shardBasePath(getProjectObjectStore(projectId), shardId);
    }

    private BlobPath shardBasePath(BlobStoreRepository objectStore, ShardId shardId) {
        return objectStore.basePath().add("indices").add(shardId.getIndex().getUUID()).add(String.valueOf(shardId.id()));
    }

    // Reverse project lookup by the shardId should result into either the same projectId
    // or null when the cluster state containing the index is not yet visible
    public boolean assertProjectIdAndShardIdConsistency(ProjectId projectId, ShardId shardId) {
        final ProjectId resolvedProjectId = resolveProjectIdOrNull(shardId.getIndex());
        assert resolvedProjectId == null || resolvedProjectId.equals(projectId) : resolvedProjectId + "!=" + projectId;
        return true;
    }

    /**
     * Get the project level object store for the specified {@code ShardId}
     * @param shardId Use for reverse lookup for the {@link ProjectId}
     */
    public BlobStore getProjectBlobStore(ShardId shardId) {
        return getProjectObjectStore(shardId).blobStore();
    }

    /**
     * Get the project level object store for the specified {@code ProjectId}
     */
    public BlobStore getProjectBlobStore(ProjectId projectId) {
        return getProjectObjectStore(projectId).blobStore();
    }

    // public for testing
    public BlobContainer getProjectBlobContainer(ShardId shardId, long primaryTerm) {
        final BlobStoreRepository objectStore = getProjectObjectStore(shardId);
        return objectStore.blobStore()
            .blobContainer(
                objectStore.basePath()
                    .add("indices")
                    .add(shardId.getIndex().getUUID())
                    .add(String.valueOf(shardId.id()))
                    .add(String.valueOf(primaryTerm))
            );
    }

    public BlobContainer getProjectBlobContainer(ShardId shardId) {
        final BlobStoreRepository objectStore = getProjectObjectStore(shardId);
        return objectStore.blobStore()
            .blobContainer(objectStore.basePath().add("indices").add(shardId.getIndex().getUUID()).add(String.valueOf(shardId.id())));
    }

    public BlobContainer getIndicesBlobContainer(ProjectId projectId) {
        final BlobStoreRepository objectStore = getProjectObjectStore(projectId);
        return objectStore.blobStore().blobContainer(objectStore.basePath().add("indices"));
    }

    public BlobContainer getIndexBlobContainer(ProjectId projectId, String indexUUID) {
        final BlobStoreRepository objectStore = getProjectObjectStore(projectId);
        return objectStore.blobStore().blobContainer(objectStore.basePath().add("indices").add(indexUUID));
    }

    public BlobContainer getClusterRootContainer() {
        final BlobStoreRepository objectStore = getClusterObjectStore();
        return objectStore.blobStore().blobContainer(objectStore.basePath());
    }

    public BlobContainer getClusterStateBlobContainer() {
        final BlobStoreRepository objectStore = getClusterObjectStore();
        return objectStore.blobStore().blobContainer(objectStore.basePath().add("cluster_state"));
    }

    public BlobContainer getClusterStateBlobContainerForTerm(long term) {
        final BlobStoreRepository objectStore = getClusterObjectStore();
        return objectStore.blobStore().blobContainer(objectStore.basePath().add("cluster_state").add(String.valueOf(term)));
    }

    public BlobContainer getClusterStateHeartbeatContainer() {
        final BlobStoreRepository objectStore = getClusterObjectStore();
        return objectStore.blobStore().blobContainer(objectStore.basePath().add("cluster_state").add("heartbeat"));
    }

    /**
     * Gets the translog blob container of the local node
     */
    public BlobContainer getTranslogBlobContainer() {
        final DiscoveryNode discoveryNode = clusterService.localNode();
        return getTranslogBlobContainer(discoveryNode.getEphemeralId());
    }

    /**
     * Gets the translog blob container of a node
     */
    public BlobContainer getTranslogBlobContainer(String nodeEphemeralId) {
        return getClusterObjectStore().blobStore().blobContainer(objectStore.basePath().add("nodes").add(nodeEphemeralId).add("translog"));
    }

    /**
     * Gets the set of node ephemeral IDs that have translog blob containers
     */
    public Set<String> getNodesWithTranslogBlobContainers() throws IOException {
        return getClusterObjectStore().blobStore()
            .blobContainer(objectStore.basePath().add("nodes"))
            .children(OperationPurpose.TRANSLOG)
            .keySet();
    }

    @FixForMultiProject(description = "ES-10099")
    public RepositoryStats stats() {
        return objectStore.stats();
    }

    protected Settings getRepositorySettings(ObjectStoreType type, Settings settings) {
        ByteSizeValue multiPartThreshold = settings.hasValue(OBJECT_STORE_MULTIPART_THRESHOLD.getKey())
            ? OBJECT_STORE_MULTIPART_THRESHOLD.get(settings)
            : null;
        return type.createRepositorySettings(
            BUCKET_SETTING.get(settings),
            CLIENT_SETTING.get(settings),
            BASE_PATH_SETTING.get(settings),
            multiPartThreshold
        );
    }

    private RepositoryMetadata getRepositoryMetadata(Settings settings) {
        ObjectStoreType type = TYPE_SETTING.get(settings);
        return new RepositoryMetadata(StatelessPlugin.NAME, type.toString(), getRepositorySettings(type, settings));
    }

    public Set<StaleCompoundCommit> getCommitBlobsDeletionsInProgress(ShardId shardId) {
        return Collections.unmodifiableSet(commitBlobsDeletionsInProgress.getOrDefault(shardId, Collections.emptySet()));
    }

    private void addToCommitBlobsDeletionsInProgress(StaleCompoundCommit staleCompoundCommit) {
        commitBlobsDeletionsInProgress.compute(staleCompoundCommit.shardId(), (key, currentSet) -> {
            if (currentSet == null) {
                currentSet = ConcurrentCollections.newConcurrentSet();
            }
            currentSet.add(staleCompoundCommit);
            return currentSet;
        });
    }

    private void removeFromCommitBlobsDeletionsInProgress(StaleCompoundCommit staleCompoundCommit) {
        commitBlobsDeletionsInProgress.compute(staleCompoundCommit.shardId(), (key, currentSet) -> {
            if (currentSet != null) {
                currentSet.remove(staleCompoundCommit);
                if (currentSet.isEmpty()) {
                    return null;
                }
            }
            return currentSet;
        });
    }

    @Override
    protected void doStart() {
        if (repositoriesService == null) {
            throw new IllegalStateException("Repositories service is not initialized");
        }
        assert objectStore == null;
        assert projectObjectStores == null;
        Repository repository = repositoriesService.createNonProjectRepository(getRepositoryMetadata(settings));
        assert repository instanceof BlobStoreRepository;
        this.objectStore = (BlobStoreRepository) repository;
        if (projectResolver.supportsMultipleProjects()) {
            projectObjectStores = new ConcurrentHashMap<>();
            projectObjectStores.put(ProjectId.DEFAULT, objectStore);
        } else {
            projectObjectStores = Map.of(ProjectId.DEFAULT, objectStore);
        }
        this.objectStore.start();
        this.permits.release(UPLOAD_PERMITS);
        logger.info(
            "using object store type [{}], bucket [{}], base path [{}], client [{}]",
            TYPE_SETTING.get(settings),
            BUCKET_SETTING.get(settings),
            objectStore.basePath().buildAsString(),
            CLIENT_SETTING.get(settings)
        );
    }

    @Override
    protected void doStop() {}

    @Override
    protected void doClose() {
        logger.debug("object store service closing...");
        try {
            final TimeValue timeout = OBJECT_STORE_SHUTDOWN_TIMEOUT.get(settings);
            acquirePermits(permits, UPLOAD_PERMITS, timeout, "object store");
            acquirePermits(translogDeleteSchedulePermit, 1, timeout, "translog delete");
            acquirePermits(shardFileDeleteSchedulePermit, 1, timeout, "shard file delete");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            logger.warn("interrupted while waiting for the object store service to shut down", e);
        }
        objectStore.close();
        IOUtils.closeWhileHandlingException(projectObjectStores.values().stream().filter(store -> store != objectStore).toList());
        objectStore = null;
        projectObjectStores = null;
        if (projectObjectStoreExceptions != null) {
            projectObjectStoreExceptions.clear();
        }
        logger.info("object store service closed");
    }

    private void acquirePermits(Semaphore permits, int uploadPermits, TimeValue timeout, String task) throws InterruptedException {
        var acquired = permits.tryAcquire(uploadPermits, timeout.duration(), timeout.timeUnit());
        if (acquired == false) {
            logger.warn("failed to wait [{}] for {} tasks to complete", timeout, task);
        }
    }

    private boolean isRunning() {
        final Lifecycle.State state = lifecycleState();
        return state != Lifecycle.State.INITIALIZED && state != Lifecycle.State.CLOSED;
    }

    private void ensureRunning() {
        if (isRunning() == false) {
            throw new IllegalStateException("Object store service is not running [" + lifecycleState() + ']');
        }
    }

    /**
     * Acquires a permit for the lifetime of a copy task so that {@link #doClose()} blocks until all in-flight
     * copies have completed before closing the blob store. The returned releasable must be closed when the copy
     * finishes. Throws {@link IllegalStateException} if the service is not running.
     */
    public Releasable acquireCopyPermit() {
        ensureRunning();
        permits.acquireUninterruptibly();
        return Releasables.releaseOnce(permits::release);
    }

    /**
     * Lookup the {@link ProjectId} in the cluster state for the given {@link Index}. Throws if the project is not found.
     */
    private ProjectId resolveProjectId(Index index) {
        return projectResolver.supportsMultipleProjects() ? clusterService.state().metadata().projectFor(index).id() : ProjectId.DEFAULT;
    }

    /**
     * Similar to {@link #resolveProjectId(Index)}, but returns {@code null} if the project is not found.
     */
    private ProjectId resolveProjectIdOrNull(Index index) {
        if (projectResolver.supportsMultipleProjects()) {
            return clusterService.state().metadata().lookupProject(index).map(ProjectMetadata::id).orElse(null);
        }
        return ProjectId.DEFAULT;
    }

    /**
     * Uploads a translog file to the object store. Since the upload is first queued in the {@code uploadTranslogTaskRunner} before
     * executing on its thread pool, {@code onBeforeUpload} is called right before the upload actually starts (i.e., after the queueing).
     * At that same point {@code isAlreadyUploaded} is checked first: if the file was already uploaded by a parallel upload while this
     * one was queued, then the upload is skipped.
     */
    public void uploadTranslogFile(
        String fileName,
        BytesReference reference,
        BooleanSupplier isAlreadyUploaded,
        Runnable onBeforeUpload,
        ActionListener<Void> listener
    ) {
        enqueueTask(
            listener,
            uploadTranslogTaskRunner::enqueueTask,
            l -> new TranslogFileUploadTask(fileName, reference, isAlreadyUploaded, onBeforeUpload, l)
        );
    }

    /**
     * Uploads a batched compound commit to the object store. Queued uploads are dequeued in FIFO order, but the runner executes several
     * uploads concurrently so this does not order uploads across shards, nor the completion of uploads. The caller must enqueue the
     * commits of a shard in generation order and wait for earlier uploads of the shard to complete before the next one can proceed.
     *
     * @param blobContainer the container of the shard for the primary term of the commit
     */
    public void uploadBatchedCompoundCommitFile(
        BlobContainer blobContainer,
        VirtualBatchedCompoundCommit pendingCommit,
        ActionListener<UploadTiming> listener
    ) {
        assert assertEnqueuedInGenerationOrder(pendingCommit);
        uploadBlob(
            blobContainer,
            pendingCommit,
            Map.of(BccUploadMetrics.BCC_SIZE_ATTRIBUTE_KEY, BccUploadMetrics.bccSizeBucket(pendingCommit.getTotalSizeInBytes())),
            listener
        );
    }

    /**
     * Uploads a merge blob to the object store, on the runner that the uploads of the other blobs share.
     *
     * @param blobContainer the container of the shard for the primary term of the blob
     */
    public void uploadMergeBlob(BlobContainer blobContainer, BlobUploadSource source, ActionListener<UploadTiming> listener) {
        uploadBlob(blobContainer, source, Map.of(UPLOAD_KIND_ATTRIBUTE_KEY, MERGE_UPLOAD_KIND), listener);
    }

    /**
     * Tracked per directory, which lives as long as one shard allocation, so that a new allocation of the same shard on this node (e.g. a
     * retried relocation) is not compared with the commits enqueued by an abandoned one, and entries do not outlive the shard.
     */
    private boolean assertEnqueuedInGenerationOrder(VirtualBatchedCompoundCommit commit) {
        final var enqueued = commit.getPrimaryTermAndGeneration();
        final var previous = lastEnqueuedCommitUploads.put(BlobStoreCacheDirectory.unwrapDirectory(commit.getDirectory()), enqueued);
        assert previous == null || previous.primaryTerm() != enqueued.primaryTerm() || previous.generation() <= enqueued.generation()
            : commit.getShardId() + " upload of commit " + enqueued + " enqueued after the upload of " + previous;
        return true;
    }

    // package private for tests
    /**
     * Uploads a blob of any kind. Queued uploads are dequeued in FIFO order, but the runner executes several uploads concurrently, so
     * callers must serialize dependent writes themselves.
     *
     * @param blobContainer  the container the blob is written to, which must be the one of the shard and of the primary term of the blob
     * @param blobAttributes the attributes that describe the blob in the upload duration metric
     */
    void uploadBlob(
        BlobContainer blobContainer,
        BlobUploadSource blob,
        Map<String, Object> blobAttributes,
        ActionListener<UploadTiming> listener
    ) {
        assert assertContainerOfBlob(blobContainer, blob);
        final long enqueuedAtNanos = threadPool.relativeTimeInNanos();
        enqueueTask(
            listener,
            uploadTaskRunner::enqueueTask,
            l -> new BlobUploadTask(enqueuedAtNanos, blobContainer, blob, blobAttributes, l)
        );
    }

    private static boolean assertContainerOfBlob(BlobContainer blobContainer, BlobUploadSource blob) {
        final var parts = blobContainer.path().parts();
        final var shardId = blob.shardId();
        assert parts.size() >= 3
            && parts.get(parts.size() - 3).equals(shardId.getIndex().getUUID())
            && parts.get(parts.size() - 2).equals(String.valueOf(shardId.id()))
            && parts.get(parts.size() - 1).equals(String.valueOf(blob.blob().primaryTerm()))
            : "container " + blobContainer.path() + " is not the one of " + blob.blob() + " of " + shardId;
        return true;
    }

    public void asyncDeleteTranslogFile(String fileToDelete) {
        asyncDeleteFile(() -> {
            translogBlobsToDelete.add(fileToDelete);
            if (translogDeleteSchedulePermit.tryAcquire()) {
                threadPool.executor(StatelessThreadPools.TRANSLOG_THREAD_POOL).execute(new FileDeleteTask(this::getTranslogBlobContainer));
            }
        }, StatelessThreadPools.TRANSLOG_THREAD_POOL);
    }

    public void asyncDeleteShardFile(StaleCompoundCommit staleCompoundCommit) {
        addToCommitBlobsDeletionsInProgress(staleCompoundCommit);
        asyncDeleteFile(() -> {
            commitBlobsToDelete.add(staleCompoundCommit);
            if (shardFileDeleteSchedulePermit.tryAcquire()) {
                threadPool.executor(StatelessThreadPools.SHARD_WRITE_THREAD_POOL).execute(new ShardFilesDeleteTask());
            }
        }, StatelessThreadPools.SHARD_WRITE_THREAD_POOL);
    }

    private void asyncDeleteFile(Runnable deleteFileRunnable, String executor) {
        TimeValue delay = OBJECT_STORE_FILE_DELETION_DELAY.get(settings);
        if (delay.compareTo(TimeValue.ZERO) == 0) {
            deleteFileRunnable.run();
        } else {
            threadPool.schedule(deleteFileRunnable, delay, threadPool.executor(executor));
        }
    }

    private <R> void enqueueTask(
        ActionListener<R> listener,
        Consumer<ActionListener<Releasable>> runner,
        Function<ActionListener<R>, AbstractRunnable> task
    ) {
        try {
            ensureRunning();
            if (permits.tryAcquire() == false) {
                throw new IllegalStateException("Failed to acquire permit to enqueue task");
            }
            final var releasable = Releasables.releaseOnce(permits::release);
            boolean enqueued = false;
            try {
                runner.accept(asRunnerTask(task.apply(ActionListener.releaseAfter(listener, releasable))));
                enqueued = true;
            } finally {
                if (enqueued == false) {
                    Releasables.closeExpectNoException(releasable);
                }
            }
        } catch (Exception e) {
            // Enqueueing can fail once the service is shutting down while uploads are still in flight: notify the listener so callers
            // release the references they hold (e.g. commit refs) rather than leaking them.
            listener.onFailure(e);
        }
    }

    private static ActionListener<Releasable> asRunnerTask(AbstractRunnable task) {
        return new ActionListener<>() {
            @Override
            public void onResponse(Releasable releasable) {
                try (releasable) {
                    task.run();
                }
            }

            @Override
            public void onFailure(Exception e) {
                assert e instanceof EsRejectedExecutionException : e;
                try {
                    task.onRejection(e);
                } finally {
                    task.onAfter();
                }
            }

            @Override
            public String toString() {
                return task.toString();
            }
        };
    }

    /**
     * List all blobs located in a blob container and return a sorted map of blob's term/generation with their {@link BlobMetadata}.
     *
     * @param blobPrimaryTerm   the primary term to associate to blobs (used to build the term/generation key)
     * @param blobContainer     the blob container to list blobs from
     * @return                  a sorted map of blob's {@link PrimaryTermAndGeneration} and their  {@link BlobMetadata}
     * @throws IOException      if an I/O exception occurs while listing blobs
     */
    // package private for testing
    static NavigableMap<PrimaryTermAndGeneration, BlobMetadata> listBlobs(long blobPrimaryTerm, BlobContainer blobContainer)
        throws IOException {
        var blobs = blobContainer.listBlobs(OperationPurpose.INDICES);
        logger.trace(() -> format("listing blobs in [%s]: %s", blobContainer.path().buildAsString(), blobs));
        var map = new TreeMap<PrimaryTermAndGeneration, BlobMetadata>();
        for (var blob : blobs.entrySet()) {
            if (startsWithBlobPrefix(blob.getKey())) {
                map.put(new PrimaryTermAndGeneration(blobPrimaryTerm, parseGenerationFromBlobName(blob.getKey())), blob.getValue());
            } else if (MergeBlob.startsWithPrefix(blob.getKey())) {
                logger.trace(() -> format("ignoring merge blob [%s] in [%s]", blob.getKey(), blobContainer.path().buildAsString()));
            } else {
                logger.warn(
                    () -> format(
                        "found object store file which does not match compound commit file naming pattern [%s] in [%s]",
                        blob.getKey(),
                        blobContainer.path().buildAsString()
                    )
                );
            }
        }
        return Collections.unmodifiableNavigableMap(map);
    }

    /**
     * Read a batched compound commit blob identified by a term/generation from the object store, fetching bytes using a prewarming instance
     * from the provided {@link BlobStoreCacheDirectory} and therefore populating the cache for every region that contains a compound
     * commit header.
     *
     * @param directory         the {@link BlobStoreCacheDirectory} used to read the blob in the object store
     * @param blobTermAndGen    the term/generation of the blob to read
     * @param maxBlobLength     the blob's maximum length to read
     * @return                  a {@link BatchedCompoundCommit}
     * @throws IOException      if an I/O error occurs
     */
    private static BatchedCompoundCommit readBatchedCompoundCommitUsingCache(
        BlobStoreCacheDirectory directory,
        IOContext context,
        PrimaryTermAndGeneration blobTermAndGen,
        long maxBlobLength
    ) throws IOException {
        var blobName = BccBlob.blobNameFromGeneration(blobTermAndGen.generation());
        var blobReader = getBlobReader(directory, context, blobTermAndGen, maxBlobLength);
        return BatchedCompoundCommit.readFromStore(blobName, maxBlobLength, blobReader, true);
    }

    /**
     * Creates an iterator that incrementally reads {@link StatelessCompoundCommit} header from a batched compound commit blob
     * identified by a term/generation from the object store, fetching bytes using a prewarming instance from the provided
     * {@link BlobStoreCacheDirectory} and therefore populating the cache for every region that contains a compound commit header.
     *
     * @param directory         the {@link BlobStoreCacheDirectory} used to read the blob in the object store
     * @param bccBlob          the blob to read
     * @param maxBlobLength     the blob's maximum length to read
     * @return                  an iterator over {@link StatelessCompoundCommit} objects that lazily reads compound commits
     *                          from the blob store with caching support
     */
    private static Iterator<StatelessCompoundCommit> readBatchedCompoundCommitIncrementallyUsingCache(
        BlobStoreCacheDirectory directory,
        IOContext context,
        BccBlob bccBlob,
        long maxBlobLength
    ) {
        var blobReader = getBlobReader(directory, context, bccBlob.termAndGeneration(), maxBlobLength);
        return BatchedCompoundCommit.readFromStoreIncrementally(bccBlob.blobName(), maxBlobLength, blobReader, false);
    }

    private static BatchedCompoundCommit.BlobReader getBlobReader(
        BlobStoreCacheDirectory directory,
        IOContext context,
        PrimaryTermAndGeneration blobTermAndGen,
        long maxBlobLength
    ) {
        assert directory.getBlobContainer(blobTermAndGen.primaryTerm()) != null;
        var blobName = BccBlob.blobNameFromGeneration(blobTermAndGen.generation());
        logger.trace(
            () -> format(
                "%s reading blob [name=%s, length=%d]%s from object store using cache",
                directory.getShardId(),
                blobName,
                maxBlobLength,
                blobTermAndGen
            )
        );
        var dir = directory.createPerBccMetadataReadDirectory(
            Map.of(blobName, new BlobFileRanges(new BlobLocation(new BccBlob(blobName, blobTermAndGen), 0L, maxBlobLength))),
            maxBlobLength
        );

        return (ignored, offset, length) -> {
            assert offset + length <= maxBlobLength : offset + " + " + length + " > " + maxBlobLength;
            var input = dir.openInput(blobName, context);
            try {
                return new InputStreamStreamInput(new InputStreamIndexInput(input.slice(blobName, offset, length), length) {
                    @Override
                    public void close() throws IOException {
                        IOUtils.close(super::close, input);
                    }
                }, length);
            } catch (IOException e) {
                IOUtils.closeWhileHandlingException(input);
                throw e;
            }
        };
    }

    /**
     * Find the latest batched compound commit in the provided map and read it using
     * {@link #readBatchedCompoundCommitUsingCache(BlobStoreCacheDirectory, IOContext, PrimaryTermAndGeneration, long)}
     *
     * @param directory the {@link BlobStoreCacheDirectory} to use for reading the blob
     * @param blobs     a sorted map of batched compound commit blobs
     * @return          a {@link BatchedCompoundCommit}
     * @throws IOException if an I/O exception occurs while reading the blob using the cache
     */
    // package private for testing
    static BatchedCompoundCommit readLatestBccUsingCache(
        BlobStoreCacheDirectory directory,
        IOContext context,
        NavigableMap<PrimaryTermAndGeneration, BlobMetadata> blobs
    ) throws IOException {
        var lastEntry = blobs.lastEntry();
        if (lastEntry != null) {
            return readLatestBccUsingCache(directory, context, lastEntry.getKey(), lastEntry.getValue());
        }
        return null;
    }

    private static BatchedCompoundCommit readLatestBccUsingCache(
        BlobStoreCacheDirectory directory,
        IOContext context,
        PrimaryTermAndGeneration bccBlobTermAndGen,
        BlobMetadata bccBlobMetadata
    ) throws IOException {
        assert startsWithBlobPrefix(bccBlobMetadata.name()) : bccBlobMetadata;
        return readBatchedCompoundCommitUsingCache(directory, context, bccBlobTermAndGen, bccBlobMetadata.length());
    }

    // Package private for testing
    static @Nullable Tuple<Long, BlobMetadata> getLatestBlob(BlobContainer blobContainer) throws IOException {
        Map<String, BlobMetadata> allBlobs = blobContainer.listBlobs(OperationPurpose.INDICES);
        logger.trace(() -> format("listing blobs in [%s]: %s", blobContainer.path().buildAsString(), allBlobs));
        return allBlobs.values()
            .stream()
            .filter(blobMetadata -> startsWithBlobPrefix(blobMetadata.name()))
            .map(blobMetadata -> new Tuple<>(parseGenerationFromBlobName(blobMetadata.name()), blobMetadata))
            .max(Comparator.comparingLong(Tuple::v1))
            .orElse(null);
    }

    static BatchedCompoundCommit readBatchedCompoundCommitFromStore(BlobContainer blobContainer, BlobMetadata blobMetadata)
        throws IOException {
        return BatchedCompoundCommit.readFromStore(
            blobMetadata.name(),
            blobMetadata.length(),
            // The following issues a new call to blobstore for each CC as suggested by the BlobReader interface.
            (name, offset, length) -> new InputStreamStreamInput(blobContainer.readBlob(OperationPurpose.INDICES, name, offset, length)),
            true
        );
    }

    public Iterator<StatelessCompoundCommit> readBatchedCompoundCommitFromStoreIncrementally(
        ShardId shardId,
        PrimaryTermAndGeneration bccPrimaryTermAndGeneration,
        BlobMetadata blobMetadata
    ) {
        final BlobContainer blobContainer = getProjectBlobContainer(shardId, bccPrimaryTermAndGeneration.primaryTerm());
        return BatchedCompoundCommit.readFromStoreIncrementally(
            blobMetadata.name(),
            blobMetadata.length(),
            // The following issues a new call to blobstore for each CC as suggested by the BlobReader interface.
            (name, offset, length) -> new InputStreamStreamInput(blobContainer.readBlob(OperationPurpose.INDICES, name, offset, length)),
            true
        );
    }

    private static List<Tuple<Long, BlobContainer>> getContainersToSearch(BlobContainer shardContainer, long primaryTerm)
        throws IOException {
        return shardContainer.children(OperationPurpose.INDICES).entrySet().stream().filter(e -> {
            try {
                Long.parseLong(e.getKey());
                return true;
            } catch (NumberFormatException ex) {
                return false;
            }
        })
            .map(e -> new Tuple<>(Long.valueOf(e.getKey()), e.getValue()))
            .filter(t -> t.v1() <= primaryTerm)
            .sorted(Comparator.comparingLong((Tuple<Long, BlobContainer> o) -> o.v1()).reversed())
            .toList();
    }

    public @Nullable BatchedCompoundCommit readSearchShardState(
        BlobContainer shardContainer,
        SearchDirectory searchDirectory,
        BlobStoreCacheDirectory metadataReadDirectory,
        long primaryTerm
    ) throws IOException {
        List<Tuple<Long, BlobContainer>> containersToSearch = getContainersToSearch(shardContainer, primaryTerm);
        for (Tuple<Long, BlobContainer> container : containersToSearch) {
            final var blobContainer = container.v2();
            final var term = container.v1();
            var latestBlob = getLatestBlob(blobContainer);
            if (latestBlob == null) {
                continue;
            }
            if (cacheSearchRecoveryBcc) {
                var foundTermAndGen = new PrimaryTermAndGeneration(term, latestBlob.v1());
                searchDirectory.updateLatestUploadedBcc(foundTermAndGen);
                return readBatchedCompoundCommitUsingCache(
                    metadataReadDirectory,
                    IOContext.DEFAULT,
                    foundTermAndGen,
                    latestBlob.v2().length()
                );
            } else {
                return readBatchedCompoundCommitFromStore(blobContainer, latestBlob.v2());
            }
        }
        return null;
    }

    public static void readIndexingShardState(
        BlobStoreCacheDirectory directory,
        IOContext context,
        BlobContainer shardContainer,
        long primaryTerm,
        ThreadPool threadPool,
        boolean useReplicatedRanges,
        Executor bccHeaderReadExecutor,
        boolean readSingleBlobIfHollow,
        @Nullable StatelessCommitService.SourceBlobsInfo blobsInfo,
        ActionListener<IndexingShardState> listener
    ) {
        assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC);

        final ActionListener<Tuple<BatchedCompoundCommit, Set<BccBlob>>> blobsListener = listener.delegateFailureAndWrap(
            (l, bccAndBlobs) -> {
                assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC);

                final BatchedCompoundCommit latestBcc = bccAndBlobs.v1();
                if (latestBcc == null) {
                    logger.trace(() -> format("%s no blob found for recovery", directory.getShardId()));
                    ActionListener.completeWith(l, () -> IndexingShardState.EMPTY);
                    return;
                }
                final Set<BccBlob> otherBlobs = bccAndBlobs.v2();
                logger.trace(
                    () -> format(
                        "%s found non-latest blobs in [%s]: %s",
                        directory.getShardId(),
                        shardContainer.path().buildAsString(),
                        otherBlobs
                    )
                );
                // If the last CC is hollow, we do not need to read any other blobs than the last CC itself.
                if (readSingleBlobIfHollow && latestBcc.lastCompoundCommit().hollow()) {
                    ActionListener.completeWith(l, () -> IndexingShardState.forHollowCommit(latestBcc, otherBlobs));
                } else {
                    Map<String, BlobFileRanges> blobFileRanges = new ConcurrentHashMap<>();

                    readReferencedCompoundCommitsUsingCache(
                        latestBcc.lastCompoundCommit().commitFiles(),
                        latestBcc,
                        directory,
                        context,
                        bccHeaderReadExecutor,
                        referencedCompoundCommit -> {
                            blobFileRanges.putAll(
                                computeBlobFileRanges(
                                    useReplicatedRanges,
                                    referencedCompoundCommit.statelessCompoundCommitReference().compoundCommit(),
                                    referencedCompoundCommit.statelessCompoundCommitReference().headerOffsetInTheBccBlobFile(),
                                    referencedCompoundCommit.referencedInternalFiles()
                                )
                            );
                        },
                        (blobFile, bccSize) -> {},
                        l.map(aVoid -> new IndexingShardState(latestBcc, otherBlobs, blobFileRanges))
                    );
                }
            }
        );

        if (blobsInfo != null) {
            // Short-circuit during relocation to avoid unnecessary LISTing when we get passed the blobs info from source.
            SubscribableListener.<Tuple<BatchedCompoundCommit, Set<BccBlob>>>newForked(l -> ActionListener.completeWith(l, () -> {
                BatchedCompoundCommit latestBcc = ObjectStoreService.readLatestBccUsingCache(
                    directory,
                    context,
                    blobsInfo.latestBccBlob().termAndGeneration(),
                    new BlobMetadata(blobsInfo.latestBccBlob().blobName(), blobsInfo.latestBlobFileLength())
                );
                return new Tuple<>(latestBcc, blobsInfo.otherBlobs());
            })).addListener(blobsListener);
        } else {
            SubscribableListener
                // List the existing blob containers (with their primary terms) in the object store
                .<List<Tuple<Long, BlobContainer>>>newForked(l -> ActionListener.completeWith(l, () -> {
                    var blobContainersWithTerms = getContainersToSearch(shardContainer, primaryTerm);
                    if (logger.isTraceEnabled() && blobContainersWithTerms.isEmpty()) {
                        logger.trace(
                            () -> format(
                                "%s no blob containers found for recovery in [%s]",
                                directory.getShardId(),
                                shardContainer.path().buildAsString()
                            )
                        );
                    }
                    return blobContainersWithTerms;
                }))
                // Build a list of all blobs in the object store that are in a container with term <= primary term
                .<NavigableMap<PrimaryTermAndGeneration, BlobMetadata>>andThen((l, blobContainersWithTerms) -> {
                    if (blobContainersWithTerms.isEmpty()) {
                        ActionListener.completeWith(l, Collections::emptyNavigableMap);
                        return;
                    }
                    var blobs = new ConcurrentSkipListMap<PrimaryTermAndGeneration, BlobMetadata>();
                    try (
                        var listeners = new RefCountingListener(
                            // Fork back to generic thread pool to continue the recovery (or fail the recovery if a listing throws)
                            ActionListener.wrap(
                                ignored -> threadPool.generic().execute(ActionRunnable.supply(l, () -> blobs)),
                                l::onFailure
                            )
                        )
                    ) {
                        for (var blobContainerWithTerm : blobContainersWithTerms) {
                            // use the prewarm thread pool to avoid exceeding the connection pool size with blob listings
                            threadPool.executor(StatelessThreadPools.PREWARM_THREAD_POOL)
                                .execute(
                                    ActionRunnable.run(
                                        listeners.acquire(),
                                        () -> blobs.putAll(listBlobs(blobContainerWithTerm.v1(), blobContainerWithTerm.v2()))
                                    )
                                );
                        }
                    }
                })
                .<Tuple<BatchedCompoundCommit, Set<BccBlob>>>andThen((l, blobs) -> {
                    // Find the most recent batched compound commit and read its headers using cache
                    final BatchedCompoundCommit latestBcc = ObjectStoreService.readLatestBccUsingCache(directory, context, blobs);
                    final Set<BccBlob> otherBlobs;
                    if (latestBcc != null) {
                        // List of non latest blobs found in the object store
                        otherBlobs = blobs.entrySet()
                            .stream()
                            .filter(entry -> Objects.equals(entry.getKey(), latestBcc.primaryTermAndGeneration()) == false)
                            .map(entry -> new BccBlob(entry.getValue().name(), entry.getKey()))
                            .collect(Collectors.toUnmodifiableSet());
                    } else {
                        // No blobs found
                        otherBlobs = Set.of();
                    }
                    l.onResponse(new Tuple<>(latestBcc, otherBlobs));
                })
                .addListener(blobsListener);
        }
    }

    public void copyShard(CancellableTask task, ShardId source, ShardId destination, PrimaryTermAndGeneration latestCommitToCopy)
        throws IOException {
        assert ThreadPool.assertCurrentThreadPool(ThreadPool.Names.GENERIC);
        assert projectResolver.supportsMultipleProjects() == false || assertShardsAreInSameProject(source, destination);

        var sourceShardContainer = getProjectBlobContainer(source);
        var blobContainersWithTerms = getContainersToSearch(sourceShardContainer, latestCommitToCopy.primaryTerm());

        record BlobCopyTask(BlobContainer src, BlobContainer dst, BlobMetadata blob) {}
        final List<BlobCopyTask> tasks = new ArrayList<>();
        for (var blobContainerWithTerm : blobContainersWithTerms) {
            var sourceContainerForTerm = blobContainerWithTerm.v2();
            Map<String, BlobMetadata> blobs = sourceContainerForTerm.listBlobs(OperationPurpose.INDICES);
            var destinationContainerForTerm = getProjectBlobContainer(destination, blobContainerWithTerm.v1());
            for (BlobMetadata blob : blobs.values()) {
                if (startsWithBlobPrefix(blob.name())
                    && new PrimaryTermAndGeneration(blobContainerWithTerm.v1(), parseGenerationFromBlobName(blob.name())).after(
                        latestCommitToCopy
                    )) {
                    logger.debug("CopyShard skipping {} as it was uploaded after {}", blob.name(), latestCommitToCopy);
                    continue;
                }
                tasks.add(new BlobCopyTask(sourceContainerForTerm, destinationContainerForTerm, blob));
            }
        }

        final Executor executor = threadPool.executor(StatelessThreadPools.BLOB_COPY_THREAD_POOL);
        ConcurrentMultipartHelper.runConcurrentTasks(tasks.size(), executor, i -> {
            var t = tasks.get(i);
            task.ensureNotCancelled();
            logger.debug("CopyShard copying {} from {} to {}", t.blob().name(), t.src().path(), t.dst().path());
            try {
                t.dst().copyBlob(OperationPurpose.RESHARDING, t.src(), t.blob().name(), t.blob().name(), t.blob().length(), null);
            } catch (NoSuchFileException e) {
                logger.warn("missing blob during copyShard, assuming benign race [{}]", t.blob().name());
            }
        });
    }

    /**
     * Copy the given commit from the source shard to the destination shard.
     */
    public void copyCommit(VirtualBatchedCompoundCommit virtualBcc, ShardId destination) throws IOException {
        var commit = virtualBcc.getFrozenBatchedCompoundCommit();
        var source = commit.shardId();
        assert projectResolver.supportsMultipleProjects() == false || assertShardsAreInSameProject(source, destination);

        var primaryTerm = commit.primaryTermAndGeneration().primaryTerm();
        Function<BlobContainer, BlobContainer> termContainer = (blobContainer) -> objectStore.blobStore()
            .blobContainer(blobContainer.path().add(String.valueOf(primaryTerm)));
        var sourceContainer = termContainer.apply(getProjectBlobContainer(source));
        var destContainer = termContainer.apply(getProjectBlobContainer(destination));
        var blobName = virtualBcc.getBlobName();
        logger.debug("CopyCommit copying {} from [{}] to [{}]", blobName, sourceContainer.path(), destContainer.path());
        destContainer.copyBlob(
            OperationPurpose.RESHARDING,
            sourceContainer,
            blobName,
            blobName,
            virtualBcc.getTotalSizeInBytes(),
            threadPool.executor(StatelessThreadPools.BLOB_COPY_THREAD_POOL)
        );
    }

    private boolean assertShardsAreInSameProject(ShardId source, ShardId destination) {
        final ProjectId sourceProjectId = resolveProjectId(source.getIndex());
        final ProjectId destinationProjectId = resolveProjectId(destination.getIndex());
        assert sourceProjectId.equals(destinationProjectId)
            : "shards ["
                + source
                + "] and ["
                + destination
                + "] are not in the same project: "
                + sourceProjectId
                + " != "
                + destinationProjectId;
        return true;
    }

    /**
     * Computes a map of blobs ({@link BccBlob}) referenced from the passed-in {@param commitFiles} where the map values
     * contain the set of file names, together with their maximum offset, in the blob file.
     */
    private static Map<BccBlob, ReferencedFilesAndMaxBlobOffset> groupReferencedFilesByBlob(Map<String, BlobLocation> commitFiles) {
        var referencedFilesByBlob = new HashMap<BccBlob, ReferencedFilesAndMaxBlobOffset>();
        for (var commitFile : commitFiles.entrySet()) {
            var blobLocation = commitFile.getValue();
            referencedFilesByBlob.compute(blobLocation.bccBlob(), (ignored, existing) -> {
                long maxBlobOffset = blobLocation.offset();
                if (existing == null) {
                    return new ReferencedFilesAndMaxBlobOffset(maxBlobOffset, Set.of(commitFile.getKey()));
                } else {
                    return new ReferencedFilesAndMaxBlobOffset(
                        // max offset in the blob to read (header is located before that)
                        Math.max(existing.maxBlobOffset(), maxBlobOffset),
                        // set of files contained in the blob
                        Sets.union(existing.files(), Set.of(commitFile.getKey()))
                    );
                }
            });
        }
        return referencedFilesByBlob;
    }

    /**
     * Given a set of {@param commitFiles}, this finds all the referenced BCC blobs, then all the CCs in those
     * BCCs. It then finds all the referenced internal files in these referenced CCs, and executes the provided
     * {@param referencedCCsConsumer} on each one of them.
     * The optional param {@param bcc} is passed-in in order to avoid re-reading it from the blobstore (usually one gets a
     * commit's files from a {@code bcc}).
     * {@param bccBlobSizeConsumer} is called once per BCC blob with the blob file and the BCC blob's size in bytes (without trailing
     * page-alignment padding).
     */
    public static void readReferencedCompoundCommitsUsingCache(
        Map<String, BlobLocation> commitFiles,
        @Nullable BatchedCompoundCommit bcc,
        BlobStoreCacheDirectory metadataReadDirectory,
        IOContext context,
        Executor bccHeaderReadExecutor,
        Consumer<StatelessCompoundCommitReferenceWithInternalFiles> referencedCCsConsumer,
        ObjLongConsumer<BccBlob> bccBlobSizeConsumer,
        ActionListener<Void> listener
    ) {
        readReferencedCompoundCommits(
            commitFiles,
            bccHeaderReadExecutor,
            (referencedBlob, maxBlobOffset) -> bcc != null && referencedBlob.termAndGeneration().equals(bcc.primaryTermAndGeneration())
                ? bcc.compoundCommits().iterator()
                : readBatchedCompoundCommitIncrementallyUsingCache(metadataReadDirectory, context, referencedBlob, maxBlobOffset),
            referencedCCsConsumer,
            bccBlobSizeConsumer,
            listener
        );
    }

    private static void readReferencedCompoundCommits(
        Map<String, BlobLocation> commitFiles,
        Executor bccHeaderReadExecutor,
        BiFunction<BccBlob, Long, Iterator<StatelessCompoundCommit>> getCompoundCommitsIteratorForBlobFile,
        Consumer<StatelessCompoundCommitReferenceWithInternalFiles> referencedCCsConsumer,
        ObjLongConsumer<BccBlob> bccBlobSizeConsumer,
        ActionListener<Void> listener
    ) {
        var referencedFilesByBlob = groupReferencedFilesByBlob(commitFiles);
        try (var listeners = new RefCountingListener(listener)) {
            for (var referencedFilesForBlob : referencedFilesByBlob.entrySet()) {
                var referencedBlob = referencedFilesForBlob.getKey();
                var referencedFiles = referencedFilesForBlob.getValue().files();
                bccHeaderReadExecutor.execute(ActionRunnable.run(listeners.acquire(), () -> {
                    var commitsIterator = getCompoundCommitsIteratorForBlobFile.apply(
                        referencedBlob,
                        referencedFilesForBlob.getValue().maxBlobOffset()
                    );
                    long offsetInBlob = 0L;
                    long lastCCSizeInBytes = 0L;
                    // only used for asserts
                    Set<String> referencedInternalFiles = Assertions.ENABLED ? new HashSet<>(referencedFiles.size()) : null;
                    while (commitsIterator.hasNext()) {
                        // iterator returns all the CCs in the blob, not just the referenced ones, but we filter them later
                        var compoundCommit = commitsIterator.next();
                        assert offsetInBlob == BlobCacheUtils.toPageAlignedSize(offsetInBlob);
                        var commitInternalFiles = Sets.intersection(compoundCommit.internalFiles(), referencedFiles);
                        if (commitInternalFiles.isEmpty() == false) {
                            referencedCCsConsumer.accept(
                                new StatelessCompoundCommitReferenceWithInternalFiles(
                                    new StatelessCompoundCommitReference(compoundCommit, referencedBlob, offsetInBlob),
                                    commitInternalFiles
                                )
                            );
                        }
                        lastCCSizeInBytes = compoundCommit.sizeInBytes();
                        offsetInBlob += BlobCacheUtils.toPageAlignedSize(lastCCSizeInBytes);
                        if (Assertions.ENABLED) {
                            assert Sets.intersection(referencedInternalFiles, commitInternalFiles).isEmpty()
                                : "some commits contain the same internal file names between them";
                            referencedInternalFiles.addAll(commitInternalFiles);
                        }
                    }
                    assert Assertions.ENABLED == false || referencedInternalFiles.equals(referencedFiles)
                        : "could not find some internal file names";
                    if (lastCCSizeInBytes > 0) {
                        // BCC blob size = accumulated page-aligned offsets minus the trailing padding of the last CC
                        bccBlobSizeConsumer.accept(
                            referencedBlob,
                            offsetInBlob - BlobCacheUtils.toPageAlignedSize(lastCCSizeInBytes) + lastCCSizeInBytes
                        );
                    }
                }));
            }
        }
    }

    public record StatelessCompoundCommitReference(
        StatelessCompoundCommit compoundCommit,
        // the blob that contains the stateless compound commit
        BccBlob bccBlob,
        // the offset in the blob where the header for the stateless compound commit sits
        long headerOffsetInTheBccBlobFile
    ) {
        public StatelessCompoundCommitReference {
            assert compoundCommit.primaryTerm() == bccBlob.primaryTerm() : "the CC term is different from the holder BCC's term";
            assert compoundCommit.generation() >= bccBlob.generation() : "the CC generation is smaller than the holder BCC's generation";
        }
    }

    public record StatelessCompoundCommitReferenceWithInternalFiles(
        StatelessCompoundCommitReference statelessCompoundCommitReference,
        // this is a subset of all the internal files contained in the CC that are actually referenced
        Set<String> referencedInternalFiles
    ) {
        public StatelessCompoundCommitReferenceWithInternalFiles {
            assert statelessCompoundCommitReference.compoundCommit.internalFiles().containsAll(referencedInternalFiles)
                : "referenced compound commit does not contain all the referenced internal files";
        }
    }

    private record ReferencedFilesAndMaxBlobOffset(long maxBlobOffset, Set<String> files) {}

    /**
     * {@link TranslogFileUploadTask} uploads the compound translog file to the object store
     */
    private class TranslogFileUploadTask extends AbstractRunnable {

        private final String fileName;
        private final BytesReference reference;
        private final BooleanSupplier isAlreadyUploaded;
        private final Runnable onBeforeUpload;
        private final ActionListener<Void> listener;

        TranslogFileUploadTask(
            String fileName,
            BytesReference reference,
            BooleanSupplier isAlreadyUploaded,
            Runnable onBeforeUpload,
            ActionListener<Void> listener
        ) {
            this.fileName = Objects.requireNonNull(fileName);
            this.reference = Objects.requireNonNull(reference);
            this.isAlreadyUploaded = Objects.requireNonNull(isAlreadyUploaded);
            this.onBeforeUpload = Objects.requireNonNull(onBeforeUpload);
            this.listener = Objects.requireNonNull(listener);
        }

        @Override
        public void onFailure(Exception e) {
            listener.onFailure(e);
        }

        @Override
        protected void doRun() throws Exception {
            final BlobContainer blobContainer = getTranslogBlobContainer();
            if (isAlreadyUploaded.getAsBoolean()) {
                listener.onResponse(null);
                return;
            }
            onBeforeUpload.run();

            var before = threadPool.relativeTimeInMillis();
            blobContainer.writeBlob(OperationPurpose.TRANSLOG, fileName, reference, false);
            var uploadDuration = threadPool.relativeTimeInMillis() - before;
            translogUploadDurationHistogram.record(uploadDuration);
            translogUploadSizeHistogram.record(ByteSizeUnit.BYTES.toKB(reference.length()));

            final Supplier<String> logMessage = () -> format(
                "translog file %s of size [%d] bytes uploaded in [%d] ms",
                blobContainer.path().add(fileName),
                reference.length(),
                uploadDuration
            );

            if (uploadDuration >= slowTranslogUploadLogThresholdMillis) {
                logger.warn(logMessage);
            } else {
                logger.debug(logMessage);
            }

            listener.onResponse(null);
        }
    }

    // The upload task wraps IOExceptions generated by reading the stream of the blob in LocalIOException
    // so that they can be distinguished from IOExceptions produced by the blob store itself when uploading.
    // This way we can retry indefinitely on blob store exceptions but bound retries for local errors.
    public static class LocalIOException extends IOException {
        public LocalIOException(IOException cause) {
            super(cause);
        }
    }

    // A wrapper for an InputStream that wraps any thrown IOExceptions as LocalIOExceptions
    static class LocalIOInputStream extends InputStream {
        InputStream delegate;

        LocalIOInputStream(InputStream delegate) {
            this.delegate = delegate;
        }

        @Override
        public int read() throws LocalIOException {
            try {
                return delegate.read();
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public int read(byte[] b) throws LocalIOException {
            try {
                return delegate.read(b);
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public int read(byte[] b, int off, int len) throws LocalIOException {
            try {
                return delegate.read(b, off, len);
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public byte[] readAllBytes() throws LocalIOException {
            try {
                return delegate.readAllBytes();
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public byte[] readNBytes(int len) throws LocalIOException {
            try {
                return delegate.readNBytes(len);
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public int readNBytes(byte[] b, int off, int len) throws LocalIOException {
            try {
                return delegate.readNBytes(b, off, len);
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public long skip(long n) throws LocalIOException {
            try {
                return delegate.skip(n);
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public void skipNBytes(long n) throws LocalIOException {
            try {
                delegate.skipNBytes(n);
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public int available() throws LocalIOException {
            try {
                return delegate.available();
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public void close() throws LocalIOException {
            try {
                delegate.close();
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public void mark(int readlimit) {
            delegate.mark(readlimit);
        }

        @Override
        public void reset() throws LocalIOException {
            try {
                delegate.reset();
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }

        @Override
        public boolean markSupported() {
            return delegate.markSupported();
        }

        @Override
        public long transferTo(OutputStream out) throws LocalIOException {
            try {
                return delegate.transferTo(out);
            } catch (IOException e) {
                throw new LocalIOException(e);
            }
        }
    }

    /// A [LocalIOInputStream] that runs `onFirstClose` the first time it is closed, before closing the wrapped stream.
    static class OnCloseLocalIOInputStream extends LocalIOInputStream {
        private final AtomicBoolean closed = new AtomicBoolean();
        private final Runnable onFirstClose;

        OnCloseLocalIOInputStream(InputStream delegate, Runnable onFirstClose) {
            super(delegate);
            this.onFirstClose = onFirstClose;
        }

        @Override
        public void close() throws LocalIOException {
            if (closed.compareAndSet(false, true)) {
                try {
                    onFirstClose.run();
                } finally {
                    super.close();
                }
            } else {
                super.close();
            }
        }
    }

    /**
     * Attribute of the upload duration histogram telling whether the attempt succeeded.
     */
    static final String UPLOAD_SUCCESS_ATTRIBUTE_KEY = "es_upload_success";
    /**
     * Attribute of the upload duration histogram telling which kind of blob was uploaded.
     */
    static final String UPLOAD_KIND_ATTRIBUTE_KEY = "es_upload_kind";
    /**
     * Value of {@link #UPLOAD_KIND_ATTRIBUTE_KEY} for the merge blobs.
     */
    static final String MERGE_UPLOAD_KIND = "merge";

    /**
     * Uploads a {@link BlobUploadSource}, whatever its kind. The listener is completed successfully only if the upload did not fail, which
     * is critical since completing the listener successfully for a failed write can lead to erroneously deleted files.
     */
    private class BlobUploadTask extends AbstractRunnable {
        private final long enqueuedAtNanos;
        private final BlobContainer blobContainer;
        private final BlobUploadSource blob;
        private final Map<String, Object> blobAttributes;
        private final ActionListener<UploadTiming> listener;
        private final boolean isDebugEnabled;

        BlobUploadTask(
            long enqueuedAtNanos,
            BlobContainer blobContainer,
            BlobUploadSource blob,
            Map<String, Object> blobAttributes,
            ActionListener<UploadTiming> listener
        ) {
            this.enqueuedAtNanos = enqueuedAtNanos;
            this.blobContainer = Objects.requireNonNull(blobContainer);
            this.blob = Objects.requireNonNull(blob);
            this.blobAttributes = Objects.requireNonNull(blobAttributes);
            this.listener = Objects.requireNonNull(listener);
            this.isDebugEnabled = logger.isDebugEnabled();
        }

        @Override
        public void onFailure(Exception e) {
            listener.onFailure(e);
        }

        @Override
        protected void doRun() {
            boolean success = false;
            final long objectStoreQueueWaitMs = TimeValue.nsecToMSec(threadPool.relativeTimeInNanos() - enqueuedAtNanos);
            final long uploadIoStartMillis = threadPool.relativeTimeInMillis();
            try {
                final String blobName = blob.blob().blobName();
                final long totalSizeInBytes = blob.length();
                blob.mustIncRef();
                try {
                    if (concurrentMultipartUploads == false
                        || blobContainer.supportsConcurrentMultipartUploads() == false
                        || blob.supportsRangedStreams() == false) {
                        try (var inputStream = blob.openStream()) {
                            blobContainer.writeBlobAtomic(
                                OperationPurpose.INDICES,
                                blobName,
                                new LocalIOInputStream(inputStream),
                                totalSizeInBytes,
                                false
                            );
                        }
                    } else {
                        final Set<Long> recordedOffsets = ConcurrentHashMap.newKeySet();
                        final long uploadStartNanos = threadPool.relativeTimeInNanos();
                        blobContainer.writeBlobAtomic(OperationPurpose.INDICES, blobName, totalSizeInBytes, (offset, length) -> {

                            // The repository records the following metric before it starts uploading a part during an upload
                            // attempt. Because Azure underlying retries might call the provider more than once we track the
                            // `recordedOffsets` to avoid recording the metric during retries that would have tainted the metric
                            // if we did (i.e., we could see long latency times but due to Azure retries and not due to queueing).
                            // Note that a high-level retry of the upload will end up recording again for the same part, but this
                            // applies across all CSPs.
                            if (recordedOffsets.add(offset)) {
                                bccMultipartUploadPartStartLatencyHistogram.record(
                                    TimeUnit.NANOSECONDS.toMillis(threadPool.relativeTimeInNanos() - uploadStartNanos),
                                    Map.of("multipart", length < totalSizeInBytes)
                                );
                            }

                            final long partOpenedNanos = threadPool.relativeTimeInNanos();
                            return new OnCloseLocalIOInputStream(
                                blob.openRangedStream(offset, length),
                                () -> bccMultipartUploadPartDurationHistogram.record(
                                    TimeUnit.NANOSECONDS.toMillis(threadPool.relativeTimeInNanos() - partOpenedNanos),
                                    Map.of("multipart", length < totalSizeInBytes)
                                )
                            );
                        },
                            false,
                            // Ensure that one large upload doesn't starve other uploads
                            new ThrottledTaskRunner(
                                "bcc-concurrent-multipart-upload",
                                Math.max(1, threadPool.info(StatelessThreadPools.SHARD_WRITE_THREAD_POOL).getMax() / 2),
                                threadPool.executor(StatelessThreadPools.SHARD_WRITE_THREAD_POOL)
                            ).asExecutor()
                        );
                    }
                } finally {
                    blob.decRef();
                }
                if (isDebugEnabled) {
                    final long uploadIoMs = threadPool.relativeTimeInMillis() - uploadIoStartMillis;
                    logger.debug(
                        () -> format(
                            "%s blob %s of size [%s] bytes uploaded in [%s] ms (object store queue [%s] ms)",
                            blob.shardId(),
                            blobContainer.path().add(blobName),
                            totalSizeInBytes,
                            uploadIoMs,
                            objectStoreQueueWaitMs
                        )
                    );
                }
                // assign this last, since it is used as a flag to successfully complete the listener below.
                // this is critically important, since completing the listener successfully for a failed write can lead to
                // erroneously deleted files.
                success = true;
            } catch (IOException e) {
                // TODO GoogleCloudStorageBlobStore should throw IOException too (https://github.com/elastic/elasticsearch/issues/92357)
                onFailure(e);
            } finally {
                final long uploadIoMs = threadPool.relativeTimeInMillis() - uploadIoStartMillis;
                final Map<String, Object> attributes = new HashMap<>(blobAttributes);
                attributes.put(UPLOAD_SUCCESS_ATTRIBUTE_KEY, success);
                bccObjectStoreUploadDurationHistogram.record(uploadIoMs, attributes);
                if (success) {
                    listener.onResponse(new UploadTiming(objectStoreQueueWaitMs, uploadIoMs));
                }
            }
        }
    }

    private class FileDeleteTask extends AbstractRunnable {

        private final Supplier<BlobContainer> blobContainer;
        private final ArrayList<String> toDeleteInThisTask;

        private FileDeleteTask(Supplier<BlobContainer> blobContainer) {
            this.toDeleteInThisTask = new ArrayList<>();
            this.blobContainer = blobContainer;
            for (int i = 0; i < DELETE_BATCH_SIZE; ++i) {
                String polled = translogBlobsToDelete.poll();
                if (polled != null) {
                    toDeleteInThisTask.add(polled);
                } else {
                    break;
                }
            }
        }

        @Override
        public void onFailure(Exception e) {
            // Might be 100 files only log when debug enabled
            final var level = lifecycle.started() ? Level.WARN : Level.DEBUG;
            if (logger.isDebugEnabled()) {
                logger.log(level, () -> format("exception while attempting to delete blob files [%s]", toDeleteInThisTask), e);
            } else {
                logger.log(level, () -> "exception while attempting to delete blob files", e);
            }
        }

        @Override
        public void onAfter() {
            translogDeleteSchedulePermit.release();
            if (isRunning() && translogBlobsToDelete.isEmpty() == false && translogDeleteSchedulePermit.tryAcquire()) {
                threadPool.executor(StatelessThreadPools.TRANSLOG_THREAD_POOL).execute(new FileDeleteTask(blobContainer));
            }
        }

        @Override
        public void onRejection(Exception e) {
            assert e instanceof EsRejectedExecutionException esre && esre.isExecutorShutdown() : e;
            assert lifecycle.closed() : lifecycle;
            // no need to retry or even log, we're shutting down
        }

        @Override
        protected void doRun() throws Exception {
            boolean success = false;
            try {
                blobContainer.get().deleteBlobsIgnoringIfNotExists(OperationPurpose.TRANSLOG, toDeleteInThisTask.iterator());
                logger.debug(() -> format("deleted translog files %s", toDeleteInThisTask));
                success = true;
            } finally {
                if (success == false) {
                    translogBlobsToDelete.addAll(toDeleteInThisTask);
                }
            }
        }
    }

    private class ShardFilesDeleteTask extends AbstractRunnable {
        private final Map<ProjectId, List<StaleCompoundCommit>> toDeleteInThisTask;

        private ShardFilesDeleteTask() {
            this.toDeleteInThisTask = new HashMap<>();
            for (int i = 0; i < DELETE_BATCH_SIZE; ++i) {
                StaleCompoundCommit polled = commitBlobsToDelete.poll();
                if (polled != null) {
                    final ProjectId projectId = resolveProjectIdOrNull(polled.shardId().getIndex());
                    // Skip the deletion if the project is concurrently deleted. Stale commits will be deleted
                    // if the project is later resurrected.
                    // TODO: See ES-12120 for adding an IT for this case.
                    if (projectId != null) {
                        toDeleteInThisTask.computeIfAbsent(projectId, k -> new ArrayList<>()).add(polled);
                    }
                } else {
                    break;
                }
            }
        }

        @Override
        public void onFailure(Exception e) {
            final var level = lifecycle.started() ? Level.WARN : Level.DEBUG;
            if (logger.isDebugEnabled()) {
                // Might be 100 files, only log when debug enabled
                try {
                    logger.log(level, () -> format("exception while attempting to delete blob files [%s]", blobPathStream().toList()), e);
                } catch (Exception blobException) {
                    e.addSuppressed(blobException);
                    logger.log(level, () -> "exception while attempting to delete blob files (and could not list blob files)", e);
                }
            } else {
                logger.log(level, () -> "exception while attempting to delete blob files", e);
            }
        }

        @Override
        public void onAfter() {
            toDeleteInThisTask.values().forEach(commitBlobsToDelete::addAll);
            shardFileDeleteSchedulePermit.release();
            if (lifecycle.started() && commitBlobsToDelete.isEmpty() == false && shardFileDeleteSchedulePermit.tryAcquire()) {
                threadPool.executor(StatelessThreadPools.SHARD_WRITE_THREAD_POOL).execute(new ShardFilesDeleteTask());
            }
        }

        @Override
        public void onRejection(Exception e) {
            assert e instanceof EsRejectedExecutionException esre && esre.isExecutorShutdown() : e;
            assert lifecycle.closed() : lifecycle;
            // no need to retry or even log, we're shutting down
        }

        @Override
        protected void doRun() throws Exception {
            final var iterator = toDeleteInThisTask.entrySet().iterator();
            while (iterator.hasNext()) {
                final var entry = iterator.next();
                final ProjectId projectId = entry.getKey();
                final BlobStoreRepository projectObjectStore;
                try {
                    projectObjectStore = getProjectObjectStore(projectId);
                } catch (RepositoryException e) {
                    SHARD_FILES_DELETES_LOGGER.info(
                        () -> format("project [%s] not found, skipping deletion of shard files [%s]", projectId, entry.getValue()),
                        e
                    );
                    entry.getValue().forEach(ObjectStoreService.this::removeFromCommitBlobsDeletionsInProgress);
                    iterator.remove();
                    continue;
                }
                projectObjectStore.blobStore()
                    .blobContainer(BlobPath.EMPTY)
                    .deleteBlobsIgnoringIfNotExists(OperationPurpose.INDICES, blobPathStream(entry.getValue()).iterator());
                SHARD_FILES_DELETES_LOGGER.debug(
                    () -> format("project [%s] deleted shard files %s", projectId, blobPathStream(entry.getValue()).toList())
                );
                entry.getValue().forEach(ObjectStoreService.this::removeFromCommitBlobsDeletionsInProgress);
                iterator.remove();
            }
        }

        private Stream<String> blobPathStream(List<StaleCompoundCommit> commits) {
            return commits.stream()
                .map(commit -> commit.absoluteBlobPath(getProjectBlobContainer(commit.shardId(), commit.primaryTerm()).path()));
        }

        private Stream<String> blobPathStream() {
            return toDeleteInThisTask.values().stream().flatMap(this::blobPathStream);
        }
    }

    /**
     * Phase timings measured inside {@link ObjectStoreService} for one blob upload attempt.
     */
    public record UploadTiming(long objectStoreQueueWaitMs, long uploadIoMs) {}
}
